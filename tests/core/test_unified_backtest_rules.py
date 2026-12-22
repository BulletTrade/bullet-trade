"""统一研究框架回测引擎与本地数据适配集成测试。

作者: BruceLee
职责: 验证 LocalBulletDataProvider 新增只读数据能力（5m/tick/集合竞价/ST/估值/PIT财务/行业/权重/宏观）
      及 BacktestEngine 新增可选回测规则（5m循环、五档盘口撮合、单边封板、临停冷却、T+0强平、
      科创板200股、连续竞价窗、挂单涨跌停复检、卖出资金下bar释放、历史税费分界日、分红应收延迟）。
主要输入: 临时离线 bullet-data Parquet 发布数据与策略回调函数。
主要输出: 端到端数据查询与回测成交/账本守恒断言。
上下游关系: DatasetPublisher -> LocalBulletDataProvider -> data.api / BacktestEngine。
关键环境或配置约定: 全程禁止联网；测试前后重置全局数据上下文与设置，避免状态泄漏。
"""

from __future__ import annotations

import datetime as dt_mod
import socket
from types import SimpleNamespace
from typing import Dict, List

import pandas as pd
import pytest
from bullet_data.provider import LocalCoverageError
from bullet_data.publisher import DatasetPublisher, PublishRequest

from bullet_trade.core.api import (
    FixedSlippage,
    LimitOrderStyle,
    OrderCost,
    OrderStatus,
    get_asset_dir,
    get_call_auction,
    get_extras,
    get_fundamentals_pit,
    get_index_weights,
    get_industry_history,
    get_macro_series,
    get_price,
    get_ticks,
    get_valuation,
    order,
    resolve_asset_path,
    run_daily,
    set_option,
    set_order_cost,
    set_slippage,
    subscribe,
)
from bullet_trade.core.engine import BacktestEngine
from bullet_trade.core.exceptions import FutureDataError
from bullet_trade.core.models import Context, Portfolio
from bullet_trade.data.api import (
    reload_data_provider_from_env,
    set_current_context,
    set_data_provider,
)
from bullet_trade.data.providers.local import LocalBulletDataProvider
from bullet_trade.data.tick_replay import TickDayStream


def _publish(
    publisher: DatasetPublisher,
    object_name: str,
    frame: pd.DataFrame,
    run_id: str = None,
    **kwargs,
):
    """把合成表发布到临时本地 bullet-data 工作区。

    Args:
        publisher: DatasetPublisher 实例。
        object_name: canonical 对象名。
        frame: 待发布的 DataFrame。
        run_id: 可选同步批次 ID。
        **kwargs: 透传给 PublishRequest 的可选参数（如 scope）。
    """
    return publisher.publish(
        PublishRequest(
            object_name=object_name,
            source_name="fixture",
            sync_run_id=run_id or f"run_{object_name}",
            **kwargs,
        ),
        frame,
    )


def _sync_corporate_actions(tmp_path, codes: List[str], start: str, end: str, rows: List[Dict]):
    """通过 bullet-data MaintenanceService 写入带区间覆盖证据的 corporate_actions。

    Args:
        tmp_path: 临时工作目录。
        codes: 覆盖证券代码列表。
        start: 覆盖开始日期 'YYYY-MM-DD'。
        end: 覆盖结束日期 'YYYY-MM-DD'。
        rows: 权益记录列表（可为空列表表示区间内无分红）。
    """
    from bullet_data import (
        BulletTradeSyncSource,
        IncrementalSyncRequest,
        MaintenanceService,
        ProviderSyncContract,
    )
    from bullet_data.schema import get_object_spec

    def _fetch(security, *, start_date, end_date):
        return pd.DataFrame.from_records(
            [
                row
                for row in rows
                if row["canonical_code"] == security
                and start_date <= row["action_date"] <= end_date
            ],
            columns=get_object_spec("corporate_actions").columns,
        )

    source = BulletTradeSyncSource(
        SimpleNamespace(get_corporate_actions_detail=_fetch),
        source_name="fixture",
        contract=ProviderSyncContract(corporate_actions_detail=True),
        observed_at=end,
    )
    receipt = MaintenanceService(tmp_path).run_incremental(
        IncrementalSyncRequest("sync-actions", "corporate_actions", "fixture", codes, start, end),
        source,
    )
    assert receipt.state == "SUCCEEDED"
def _build_full_day_1m_rows(code: str, trade_date: str, base_price: float = 10.0) -> List[Dict]:
    """生成单个交易日 240 根标准 1 分钟 K 线记录。

    Args:
        code: 标的代码。
        trade_date: 交易日 'YYYY-MM-DD'。
        base_price: 基准价格。

    Returns:
        List[Dict]: 240 条 1m 行情字典。
    """
    rows: List[Dict] = []
    day_ts = pd.Timestamp(trade_date)
    idx = 0
    for start_h, start_m, minutes in ((9, 31, 120), (13, 1, 120)):
        cursor = day_ts + pd.Timedelta(hours=start_h, minutes=start_m)
        for _ in range(minutes):
            price = round(base_price + idx * 0.001, 4)
            rows.append(
                {
                    "canonical_code": code,
                    "trade_time": cursor.strftime("%Y-%m-%d %H:%M:%S"),
                    "trade_date": trade_date,
                    "open": price,
                    "high": round(price + 0.02, 4),
                    "low": round(price - 0.02, 4),
                    "close": round(price + 0.005, 4),
                    "volume": 1000.0,
                    "money": round(price * 1000.0, 2),
                    "paused": False,
                }
            )
            cursor += pd.Timedelta(minutes=1)
            idx += 1
    return rows


def _build_full_day_5m_rows(code: str, trade_date: str, base_price: float = 10.0) -> List[Dict]:
    """生成单个交易日 48 根标准 5 分钟 K 线记录（09:35..11:30, 13:05..15:00）。

    Args:
        code: 标的代码。
        trade_date: 交易日 'YYYY-MM-DD'。
        base_price: 基准价格。

    Returns:
        List[Dict]: 48 条 5m 行情字典。
    """
    rows: List[Dict] = []
    day_ts = pd.Timestamp(trade_date)
    idx = 0
    for start_h, start_m, bars in ((9, 35, 24), (13, 5, 24)):
        cursor = day_ts + pd.Timedelta(hours=start_h, minutes=start_m)
        for _ in range(bars):
            price = round(base_price + idx * 0.01, 4)
            rows.append(
                {
                    "canonical_code": code,
                    "trade_time": cursor.strftime("%Y-%m-%d %H:%M:%S"),
                    "trade_date": trade_date,
                    "open": price,
                    "high": round(price + 0.05, 4),
                    "low": round(price - 0.05, 4),
                    "close": price,
                    "volume": 5000.0,
                    "money": round(price * 5000.0, 2),
                    "paused": False,
                }
            )
            cursor += pd.Timedelta(minutes=5)
            idx += 1
    return rows


@pytest.fixture(autouse=True)
def _offline_and_clean_env(monkeypatch):
    """全程禁网并在每个用例结束后清理全局数据源与回测上下文。"""

    def _deny(*args, **kwargs):
        raise AssertionError("离线测试禁止网络连接")

    monkeypatch.setattr(socket.socket, "connect", _deny)
    try:
        yield
    finally:
        set_current_context(None)
        reload_data_provider_from_env()


def test_local_provider_5m_native_and_1m_aggregation_and_fail_closed(tmp_path):
    """验证 5m 优先读原生 price_bars_5m，无分区时从完整 1m 聚合，缺行时 fail-closed。"""
    pub = DatasetPublisher(tmp_path)
    day = "2025-01-02"
    code_5m = "000001.XSHE"
    code_1m = "000002.XSHE"
    code_gap = "000003.XSHE"

    _publish(pub, "trade_calendar", pd.DataFrame([{"market": "XSHG", "trade_date": day, "is_open": True}]))
    _publish(
        pub,
        "instrument_master",
        pd.DataFrame(
            [
                {
                    "canonical_code": c,
                    "display_name": c,
                    "name": c,
                    "security_type": "stock",
                    "exchange": "XSHE",
                    "list_date": "2020-01-01",
                    "delist_date": None,
                }
                for c in (code_5m, code_1m, code_gap)
            ]
        ),
    )
    # 1. code_5m 拥有原生 price_bars_5m
    _publish(pub, "price_bars_5m", pd.DataFrame(_build_full_day_5m_rows(code_5m, day, base_price=20.0)))

    # 2. code_1m 仅拥有完整的 1m（09:31..09:35）用于精确聚合成 09:35 5m bar
    bars_1m_full = [
        {
            "canonical_code": code_1m,
            "trade_time": f"{day} 09:3{i}:00",
            "trade_date": day,
            "open": 10.0 + i,
            "high": 12.0 + i,
            "low": 9.0 + i,
            "close": 10.5 + i,
            "volume": 100.0 * i,
            "money": 1000.0 * i,
            "paused": False,
        }
        for i in range(1, 6)
    ]
    # 3. code_gap 缺少 09:33 一根 1m bar，不能聚合出 09:35
    bars_1m_gap = [
        dict(row, canonical_code=code_gap) for row in bars_1m_full if not row["trade_time"].endswith("09:33:00")
    ]
    _publish(pub, "price_bars_1m", pd.DataFrame(bars_1m_full + bars_1m_gap))

    provider = LocalBulletDataProvider({"workspace_root": str(tmp_path)})

    # 原生 5m 全天 48 根
    df_native = provider.get_price(code_5m, start_date=day, end_date=day, frequency="5m", fq=None)
    assert len(df_native) == 48
    assert df_native.index[0] == pd.Timestamp(f"{day} 09:35:00")
    assert df_native.index[-1] == pd.Timestamp(f"{day} 15:00:00")
    assert df_native.iloc[0]["close"] == pytest.approx(20.0)

    # 1m 精确聚合 5m：open=first(11), high=max(17), low=min(10), close=last(15.5), volume=1500, money=15000
    df_agg = provider.get_price(
        code_1m,
        start_date=f"{day} 09:35:00",
        end_date=f"{day} 09:35:00",
        frequency="5m",
        fq=None,
    )
    assert len(df_agg) == 1
    assert df_agg.index[0] == pd.Timestamp(f"{day} 09:35:00")
    assert df_agg.iloc[0]["open"] == pytest.approx(11.0)
    assert df_agg.iloc[0]["high"] == pytest.approx(17.0)
    assert df_agg.iloc[0]["low"] == pytest.approx(10.0)
    assert df_agg.iloc[0]["close"] == pytest.approx(15.5)
    assert df_agg.iloc[0]["volume"] == pytest.approx(1500.0)
    assert df_agg.iloc[0]["money"] == pytest.approx(15000.0)

    # 缺一根 1m 时严格 fail-closed 抛 LocalCoverageError
    with pytest.raises(LocalCoverageError):
        provider.get_price(
            code_gap,
            start_date=f"{day} 09:35:00",
            end_date=f"{day} 09:35:00",
            frequency="5m",
            fq=None,
        )


def test_local_provider_new_canonical_apis_and_pit_guards(tmp_path):
    """验证集合竞价、ST/停牌、估值、PIT财务、历史行业、指数权重、宏观通胀及防未来函数。"""
    pub = DatasetPublisher(tmp_path)
    days = ["2024-04-01", "2024-04-30", "2024-05-06"]
    c1, c2 = "000001.XSHE", "600519.XSHG"

    _publish(
        pub,
        "trade_calendar",
        pd.DataFrame([{"market": "XSHG", "trade_date": d, "is_open": True} for d in days]),
    )
    _publish(
        pub,
        "instrument_master",
        pd.DataFrame(
            [
                {
                    "canonical_code": c1,
                    "display_name": "平安银行",
                    "name": "PAYH",
                    "security_type": "stock",
                    "exchange": "XSHE",
                    "list_date": "2000-01-01",
                    "delist_date": None,
                },
                {
                    "canonical_code": c2,
                    "display_name": "贵州茅台",
                    "name": "GZMT",
                    "security_type": "stock",
                    "exchange": "XSHG",
                    "list_date": "2001-08-27",
                    "delist_date": None,
                },
            ]
        ),
    )
    _publish(
        pub,
        "call_auction",
        pd.DataFrame(
            [
                {
                    "canonical_code": c1,
                    "trade_date": "2024-04-01",
                    "trade_time": "2024-04-01 09:25:00",
                    "current": 10.5,
                    "volume": 25000.0,
                    "money": 262500.0,
                    "a1_p": 10.5,
                    "b1_p": 10.5,
                    "a1_v": 1000.0,
                    "b1_v": 2000.0,
                    "pre_close": 10.0,
                    "high_limit": 11.0,
                    "low_limit": 9.0,
                    "is_st": False,
                },
                {
                    "canonical_code": c1,
                    "trade_date": "2024-05-06",
                    "trade_time": "2024-05-06 09:25:00",
                    "current": 11.2,
                    "volume": 30000.0,
                    "money": 336000.0,
                    "pre_close": 11.0,
                    "high_limit": 12.1,
                    "low_limit": 9.9,
                    "is_st": False,
                },
            ]
        ),
    )
    _publish(
        pub,
        "security_status_history",
        pd.DataFrame(
            [
                {
                    "canonical_code": c1,
                    "trade_date": "2024-04-01",
                    "is_st": False,
                    "display_name": "平安银行",
                    "is_suspended": False,
                },
                {
                    "canonical_code": c1,
                    "trade_date": "2024-04-30",
                    "is_st": True,
                    "display_name": "*ST测试",
                    "is_suspended": True,
                },
                {
                    "canonical_code": c2,
                    "trade_date": "2024-04-01",
                    "is_st": False,
                    "display_name": "贵州茅台",
                    "is_suspended": False,
                },
                {
                    "canonical_code": c2,
                    "trade_date": "2024-04-30",
                    "is_st": False,
                    "display_name": "贵州茅台",
                    "is_suspended": False,
                },
            ]
        ),
    )
    _publish(
        pub,
        "daily_valuation",
        pd.DataFrame(
            [
                {
                    "canonical_code": c1,
                    "trade_date": "2024-04-01",
                    "market_cap": 2000.0,
                    "circulating_market_cap": 1800.0,
                    "turnover_ratio": 1.2,
                    "pe_ratio": 5.5,
                    "pb_ratio": 0.6,
                    "ps_ratio": 1.1,
                    "pcf_ratio": 4.0,
                },
                {
                    "canonical_code": c1,
                    "trade_date": "2024-05-06",
                    "market_cap": 2200.0,
                    "circulating_market_cap": 1950.0,
                    "turnover_ratio": 1.5,
                    "pe_ratio": 6.0,
                    "pb_ratio": 0.7,
                    "ps_ratio": 1.2,
                    "pcf_ratio": 4.3,
                },
            ]
        ),
    )
    _publish(
        pub,
        "financial_pit",
        pd.DataFrame(
            [
                {
                    "canonical_code": c1,
                    "asof_date": "2024-03-20",
                    "pub_date": "2024-03-20",
                    "stat_date": "2023-12-31",
                    "roe": 0.11,
                    "roa": 0.01,
                    "inc_revenue_yoy": 0.05,
                    "inc_net_profit_yoy": 0.06,
                },
                {
                    "canonical_code": c1,
                    "asof_date": "2024-04-28",
                    "pub_date": "2024-04-28",
                    "stat_date": "2024-03-31",
                    "roe": 0.14,
                    "roa": 0.012,
                    "inc_revenue_yoy": 0.09,
                    "inc_net_profit_yoy": 0.12,
                },
            ]
        ),
    )
    _publish(
        pub,
        "industry_classification",
        pd.DataFrame(
            [
                {
                    "canonical_code": c1,
                    "effective_date": "2020-01-01",
                    "scheme": "sw_l1",
                    "level1_code": "801780",
                    "level1_name": "银行",
                    "level2_code": "801781",
                    "level2_name": "全国性股份制银行",
                },
                {
                    "canonical_code": c1,
                    "effective_date": "2024-04-15",
                    "scheme": "sw_l1",
                    "level1_code": "801790",
                    "level1_name": "非银金融",
                    "level2_code": "801791",
                    "level2_name": "多元金融",
                },
            ]
        ),
    )
    _publish(
        pub,
        "index_weights",
        pd.DataFrame(
            [
                {
                    "index_code": "000300.XSHG",
                    "canonical_code": c1,
                    "trade_date": "2024-04-01",
                    "weight": 0.0125,
                },
                {
                    "index_code": "000300.XSHG",
                    "canonical_code": c2,
                    "trade_date": "2024-04-01",
                    "weight": 0.0580,
                },
            ]
        ),
    )
    _publish(
        pub,
        "macro_series",
        pd.DataFrame(
            [
                {
                    "series_id": "CN_CPI_YOY",
                    "period_date": "2024-02-29",
                    "pub_date": "2024-03-09",
                    "value": 0.7,
                    "unit": "pct",
                    "frequency": "M",
                    "region": "CN",
                },
                {
                    "series_id": "CN_CPI_YOY",
                    "period_date": "2024-03-31",
                    "pub_date": "2024-04-11",
                    "value": 0.1,
                    "unit": "pct",
                    "frequency": "M",
                    "region": "CN",
                },
            ]
        ),
    )
    _publish(
        pub,
        "ticks",
        pd.DataFrame(
            [
                {
                    "canonical_code": c1,
                    "trade_time": "2024-04-01 11:29:57",
                    "trade_date": "2024-04-01",
                    "current": 10.50,
                    "high": 10.60,
                    "low": 10.40,
                    "volume": 10000.0,
                    "money": 105000.0,
                    "a1_p": 10.51,
                    "a1_v": 500.0,
                    "a2_p": 10.52,
                    "a2_v": 800.0,
                    "b1_p": 10.50,
                    "b1_v": 600.0,
                    "b2_p": 10.49,
                    "b2_v": 900.0,
                },
                {
                    "canonical_code": c1,
                    "trade_time": "2024-04-01 13:00:03",
                    "trade_date": "2024-04-01",
                    "current": 10.52,
                    "high": 10.60,
                    "low": 10.40,
                    "volume": 12000.0,
                    "money": 126040.0,
                    "a1_p": 10.53,
                    "a1_v": 500.0,
                    "b1_p": 10.52,
                    "b1_v": 600.0,
                },
                {
                    "canonical_code": c1,
                    "trade_time": "2024-04-01 13:05:03",
                    "trade_date": "2024-04-01",
                    "current": 10.55,
                    "high": 10.60,
                    "low": 10.40,
                    "volume": 13000.0,
                    "money": 136590.0,
                    "a1_p": 10.56,
                    "a1_v": 500.0,
                    "b1_p": 10.55,
                    "b1_v": 600.0,
                },
            ]
        ),
    )

    provider = LocalBulletDataProvider({"workspace_root": str(tmp_path)})
    set_data_provider(provider)

    # 模拟回测上下文停在 2024-04-01 10:00:00，自动带 as_of 保护防未来函数
    ctx = Context(portfolio=Portfolio(), current_dt=dt_mod.datetime(2024, 4, 1, 10, 0, 0))
    set_current_context(ctx)
    set_option("avoid_future_data", False)

    # 1. call_auction：在 2024-04-01 上下文中看不到 2024-05-06
    ca = get_call_auction(c1)
    assert len(ca) == 1
    assert ca.iloc[0]["current"] == pytest.approx(10.5)

    # 2. get_extras：支持 is_st / display_name / is_suspended
    st_df = get_extras("is_st", [c1, c2], start_date="2024-04-01", end_date="2024-04-01")
    assert bool(st_df.loc[pd.Timestamp("2024-04-01"), c1]) is False
    set_current_context(Context(portfolio=Portfolio(), current_dt=dt_mod.datetime(2024, 4, 30, 10, 0, 0)))
    st_df2 = get_extras("is_st", [c1, c2], start_date="2024-04-01", end_date="2024-04-30")
    assert bool(st_df2.loc[pd.Timestamp("2024-04-30"), c1]) is True
    susp_df = get_extras("is_suspended", [c1], start_date="2024-04-30", end_date="2024-04-30")
    assert bool(susp_df.loc[pd.Timestamp("2024-04-30"), c1]) is True
    name_df = get_extras("display_name", [c1], start_date="2024-04-30", end_date="2024-04-30")
    assert name_df.loc[pd.Timestamp("2024-04-30"), c1] == "*ST测试"

    # 3. 回到 2024-04-01 检查 PIT 财务、行业、估值、通胀宏观与指数权重
    set_current_context(Context(portfolio=Portfolio(), current_dt=dt_mod.datetime(2024, 4, 1, 10, 0, 0)))
    val = get_valuation([c1], fields=["pe_ratio", "pb_ratio"])
    assert len(val) == 1
    assert val.iloc[0]["pe_ratio"] == pytest.approx(5.5)

    pit_apr01 = get_fundamentals_pit([c1], fields=["roe"])
    assert len(pit_apr01) == 1
    assert pit_apr01.iloc[0]["stat_date"] == "2023-12-31"
    assert pit_apr01.iloc[0]["roe"] == pytest.approx(0.11)

    ind_apr01 = get_industry_history([c1], scheme="sw_l1")
    assert ind_apr01.iloc[0]["level1_name"] == "银行"

    weights = get_index_weights("000300.XSHG")
    assert weights.loc[c1, "weight"] == pytest.approx(0.0125)
    assert weights.loc[c2, "weight"] == pytest.approx(0.0580)

    macro_apr01 = get_macro_series(["CN_CPI_YOY"])
    assert len(macro_apr01) == 1
    assert macro_apr01.iloc[0]["period_date"] == "2024-02-29"
    assert macro_apr01.iloc[0]["value"] == pytest.approx(0.7)

    # 4. 开启 avoid_future_data 后显式传未来日期必须抛 FutureDataError
    set_option("avoid_future_data", True)
    with pytest.raises(FutureDataError):
        get_fundamentals_pit([c1], as_of="2024-04-30")
    with pytest.raises(FutureDataError):
        get_macro_series(["CN_CPI_YOY"], as_of="2024-04-30")

    # 5. 推进到 2024-04-30：能看到新财报、新行业与 3 月 CPI
    set_current_context(Context(portfolio=Portfolio(), current_dt=dt_mod.datetime(2024, 4, 30, 10, 0, 0)))
    pit_apr30 = get_fundamentals_pit([c1], fields=["roe"])
    assert pit_apr30.iloc[0]["stat_date"] == "2024-03-31"
    assert pit_apr30.iloc[0]["roe"] == pytest.approx(0.14)
    ind_apr30 = get_industry_history([c1], scheme="sw_l1")
    assert ind_apr30.iloc[0]["level1_name"] == "非银金融"
    macro_apr30 = get_macro_series(["CN_CPI_YOY"])
    assert len(macro_apr30) == 2

    # 6. get_ticks 与 TickDayStream：五档完整携带，跨午休 11:29:57 -> 13:00:03 gap 为 6s，盘中 13:00:03 -> 13:05:03 gap 为 300s
    set_current_context(None)
    ticks_df = get_ticks(c1, start_dt="2024-04-01 09:30:00", end_dt="2024-04-01 15:00:00", df=True)
    stream = TickDayStream(c1, dt_mod.date(2024, 4, 1), ticks_df)
    s1, s2, s3 = stream.advance(), stream.advance(), stream.advance()
    assert s1.asks == ((10.51, 500.0), (10.52, 800.0))
    assert s1.bids == ((10.50, 600.0), (10.49, 900.0))
    assert s1.gap_seconds == pytest.approx(0.0)
    assert s2.gap_seconds == pytest.approx(6.0)
    assert s3.gap_seconds == pytest.approx(300.0)


def test_engine_5m_backtest_loop_48_bars_and_execution(tmp_path):
    """验证 BacktestEngine 原生 frequency='5m' 每日精确触发 48 根 5m bar 并可正常撮合。"""
    pub = DatasetPublisher(tmp_path)
    day = "2025-01-02"
    code = "510300.XSHG"

    _publish(pub, "trade_calendar", pd.DataFrame([{"market": "XSHG", "trade_date": day, "is_open": True}]))
    _publish(
        pub,
        "instrument_master",
        pd.DataFrame(
            [
                {
                    "canonical_code": code,
                    "display_name": "沪深300ETF",
                    "name": "HS300",
                    "security_type": "fund",
                    "exchange": "XSHG",
                    "list_date": "2012-05-28",
                    "delist_date": None,
                }
            ]
        ),
    )
    _publish(
        pub,
        "price_bars_1d",
        pd.DataFrame(
            [
                {
                    "canonical_code": code,
                    "trade_date": day,
                    "open": 4.0,
                    "high": 4.6,
                    "low": 3.9,
                    "close": 4.47,
                    "volume": 500000.0,
                    "money": 2000000.0,
                    "paused": False,
                    "high_limit": 4.8,
                    "low_limit": 3.6,
                }
            ]
        ),
    )
    _publish(pub, "price_bars_5m", pd.DataFrame(_build_full_day_5m_rows(code, day, base_price=4.0)))
    _publish(
        pub,
        "adjustment_factor",
        pd.DataFrame([{"canonical_code": code, "trade_date": day, "factor": 1.0, "source_name": "fixture"}]),
    )
    set_data_provider(LocalBulletDataProvider({"workspace_root": str(tmp_path)}))

    bar_times: List[dt_mod.datetime] = []

    def initialize(context):
        set_option("use_real_price", True)
        set_slippage(FixedSlippage(0.0))
        set_order_cost(
            OrderCost(open_tax=0, close_tax=0, open_commission=0.0001, close_commission=0.0001, min_commission=1.0),
            type="fund",
        )

    def handle_data(context, data):
        bar_times.append(context.current_dt)
        if len(bar_times) == 1:
            order(code, 1000)

    engine = BacktestEngine(
        start_date=day,
        end_date=day,
        frequency="5m",
        initial_cash=100000.0,
        initialize=initialize,
        handle_data=handle_data,
    )
    engine.run()

    assert len(bar_times) == 48
    assert bar_times[0] == dt_mod.datetime(2025, 1, 2, 9, 35, 0)
    assert bar_times[23] == dt_mod.datetime(2025, 1, 2, 11, 30, 0)
    assert bar_times[24] == dt_mod.datetime(2025, 1, 2, 13, 5, 0)
    assert bar_times[-1] == dt_mod.datetime(2025, 1, 2, 15, 0, 0)
    assert len(engine.trades) == 1
    assert engine.trades[0].amount == 1000
    assert engine.trades[0].price == pytest.approx(4.0)


def test_engine_tick_orderbook_matching_halt_cooldown_delay_and_t0_force_close(tmp_path):
    """验证 tick 五档盘口撮合、下单延迟、单边涨停拦截、临停冷却只拦开仓不拦平仓及 T+0 强平。"""
    pub = DatasetPublisher(tmp_path)
    day = "2025-01-02"
    code = "513050.XSHG"  # T+0 跨境 ETF

    _publish(pub, "trade_calendar", pd.DataFrame([{"market": "XSHG", "trade_date": day, "is_open": True}]))
    _publish(
        pub,
        "instrument_master",
        pd.DataFrame(
            [
                {
                    "canonical_code": code,
                    "display_name": "中概互联ETF",
                    "name": "ZGHL",
                    "security_type": "fund",
                    "exchange": "XSHG",
                    "list_date": "2017-01-01",
                    "delist_date": None,
                }
            ]
        ),
    )
    _publish(
        pub,
        "price_bars_1d",
        pd.DataFrame(
            [
                {
                    "canonical_code": code,
                    "trade_date": day,
                    "open": 1.000,
                    "high": 1.100,
                    "low": 0.900,
                    "close": 1.010,
                    "volume": 1000000.0,
                    "money": 1000000.0,
                    "paused": False,
                    "high_limit": 1.100,
                    "low_limit": 0.900,
                }
            ]
        ),
    )
    tick_rows = [
        # 09:35:00 下延迟买单（delay=3s）
        {
            "canonical_code": code,
            "trade_time": f"{day} 09:35:00",
            "trade_date": day,
            "current": 1.000,
            "high": 1.005,
            "low": 0.998,
            "volume": 10000.0,
            "money": 10000.0,
            "a1_p": 1.001,
            "a1_v": 1000.0,
            "a2_p": 1.002,
            "a2_v": 2000.0,
            "b1_p": 1.000,
            "b1_v": 2000.0,
            "high_limit": 1.100,
            "low_limit": 0.900,
        },
        # 09:35:03 延迟到期：depth_ratio=0.5，吃 500@1.002 + 500@1.003，加半跳 0.0005 -> 1.0025 & 1.0035，均价 1.003
        {
            "canonical_code": code,
            "trade_time": f"{day} 09:35:03",
            "trade_date": day,
            "current": 1.002,
            "high": 1.005,
            "low": 0.998,
            "volume": 12000.0,
            "money": 12004.0,
            "a1_p": 1.002,
            "a1_v": 1000.0,
            "a2_p": 1.003,
            "a2_v": 2000.0,
            "b1_p": 1.001,
            "b1_v": 2000.0,
            "high_limit": 1.100,
            "low_limit": 0.900,
        },
        # 09:35:10 单边涨停无卖盘，买单必须被拒且绝不以 0 价成交
        {
            "canonical_code": code,
            "trade_time": f"{day} 09:35:10",
            "trade_date": day,
            "current": 1.100,
            "high": 1.100,
            "low": 0.998,
            "volume": 15000.0,
            "money": 15304.0,
            "a1_p": 0.0,
            "a1_v": 0.0,
            "b1_p": 1.100,
            "b1_v": 50000.0,
            "high_limit": 1.100,
            "low_limit": 0.900,
        },
        # 09:40:10 间隔 300s >= halt_gap=60s，触发 60s 临停冷却（至 09:41:10）
        {
            "canonical_code": code,
            "trade_time": f"{day} 09:40:10",
            "trade_date": day,
            "current": 1.010,
            "high": 1.100,
            "low": 0.998,
            "volume": 16000.0,
            "money": 16314.0,
            "a1_p": 1.011,
            "a1_v": 5000.0,
            "b1_p": 1.010,
            "b1_v": 5000.0,
            "high_limit": 1.100,
            "low_limit": 0.900,
        },
        # 09:40:20 冷却期内：买入应被拒（halt_cooldown），卖出（平仓）应放行！
        {
            "canonical_code": code,
            "trade_time": f"{day} 09:40:20",
            "trade_date": day,
            "current": 1.010,
            "high": 1.100,
            "low": 0.998,
            "volume": 17000.0,
            "money": 17324.0,
            "a1_p": 1.011,
            "a1_v": 5000.0,
            "b1_p": 1.010,
            "b1_v": 5000.0,
            "high_limit": 1.100,
            "low_limit": 0.900,
        },
        # 09:41:15 冷却期已过（至 09:41:10）且距上帧 55s < 60s，重新买入 1000 股，测试 11:29:00 上午 T+0 强平
        {
            "canonical_code": code,
            "trade_time": f"{day} 09:41:15",
            "trade_date": day,
            "current": 1.010,
            "high": 1.100,
            "low": 0.998,
            "volume": 20000.0,
            "money": 20354.0,
            "a1_p": 1.010,
            "a1_v": 5000.0,
            "b1_p": 1.009,
            "b1_v": 5000.0,
            "high_limit": 1.100,
            "low_limit": 0.900,
        },
        # 11:29:00 午盘强平检查点有盘口，应自动强平清仓
        {
            "canonical_code": code,
            "trade_time": f"{day} 11:29:00",
            "trade_date": day,
            "current": 1.012,
            "high": 1.100,
            "low": 0.998,
            "volume": 25000.0,
            "money": 25412.0,
            "a1_p": 1.013,
            "a1_v": 5000.0,
            "b1_p": 1.012,
            "b1_v": 5000.0,
            "high_limit": 1.100,
            "low_limit": 0.900,
        },
    ]
    _publish(pub, "ticks", pd.DataFrame(tick_rows))
    _publish(
        pub,
        "adjustment_factor",
        pd.DataFrame([{"canonical_code": code, "trade_date": day, "factor": 1.0, "source_name": "fixture"}]),
    )
    set_data_provider(LocalBulletDataProvider({"workspace_root": str(tmp_path)}))

    recorded_orders: Dict[str, object] = {}

    def initialize(context):
        subscribe(code, "tick")
        set_option("use_real_price", True)
        set_option("tick_orderbook_matching", True)
        set_option("tick_orderbook_depth_ratio", 0.5)
        set_option("tick_order_delay_seconds", 3)
        set_option("tick_extra_slippage", 0.0005)
        set_option("tick_halt_gap_seconds", 60)
        set_option("tick_halt_cooldown_seconds", 60)
        set_option("t0_intraday_force_close", {"am_cutoff": "11:29:00", "pm_cutoff": "14:56:00"})
        set_order_cost(
            OrderCost(open_tax=0, close_tax=0, open_commission=0.0, close_commission=0.0, min_commission=0.0),
            type="fund",
        )

    def handle_tick(context, tick):
        ts = tick.datetime.strftime("%H:%M:%S")
        if ts == "09:35:00":
            recorded_orders["delayed_buy"] = order(code, 1000)
        elif ts == "09:35:10":
            # 立即释放延迟以直接测单边涨停拒单
            set_option("tick_order_delay_seconds", 0)
            recorded_orders["limit_up_buy"] = order(code, 500)
        elif ts == "09:40:20":
            recorded_orders["cooldown_buy"] = order(code, 500)
            recorded_orders["cooldown_sell"] = order(code, -1000)
        elif ts == "09:41:15":
            recorded_orders["am_reopen_buy"] = order(code, 1000)

    engine = BacktestEngine(
        start_date=day,
        end_date=day,
        frequency="tick",
        initial_cash=100000.0,
        initialize=initialize,
        handle_tick=handle_tick,
    )
    engine.run()

    # 1. 09:35:00 下单延迟 3s，于 09:35:03 成交，五档均价 = 1.003
    assert recorded_orders["delayed_buy"].status == OrderStatus.filled
    assert recorded_orders["delayed_buy"].filled == 1000
    assert recorded_orders["delayed_buy"].price == pytest.approx(1.003, abs=1e-9)
    assert engine.trades[0].time == dt_mod.datetime(2025, 1, 2, 9, 35, 3)

    # 2. 09:35:10 涨停无卖盘被拒
    assert recorded_orders["limit_up_buy"].status == OrderStatus.rejected
    assert recorded_orders["limit_up_buy"].extra["rejection_reason"] == "price_at_upper_limit"

    # 3. 09:40:20 临停冷却拦截买入，但不拦截平仓卖出
    assert recorded_orders["cooldown_buy"].status == OrderStatus.rejected
    assert recorded_orders["cooldown_buy"].extra["rejection_reason"] == "halt_cooldown"
    assert recorded_orders["cooldown_sell"].status == OrderStatus.filled
    assert recorded_orders["cooldown_sell"].filled == 1000

    # 4. 09:41:15 买入的 1000 股在 11:29:00 被 T+0 强平，日终无持仓
    assert recorded_orders["am_reopen_buy"].status == OrderStatus.filled
    assert code not in engine.context.portfolio.positions
    force_close_orders = [
        o for o in engine.orders.values() if o.extra.get("force_close_reason") == "t0_intraday_am_cutoff"
    ]
    assert len(force_close_orders) == 1
    assert force_close_orders[0].status == OrderStatus.filled


def test_engine_star_min_lot_continuous_window_pending_recheck_and_sell_proceeds_next_bar(tmp_path):
    """验证科创板 200 股起买、连续竞价窗口保护、挂单涨停复检与卖出资金下一 bar 释放。"""
    pub = DatasetPublisher(tmp_path)
    day1, day2 = "2025-01-02", "2025-01-03"
    star = "688001.XSHG"
    stock = "000001.XSHE"

    _publish(
        pub,
        "trade_calendar",
        pd.DataFrame([{"market": "XSHG", "trade_date": d, "is_open": True} for d in (day1, day2)]),
    )
    _publish(
        pub,
        "instrument_master",
        pd.DataFrame(
            [
                {
                    "canonical_code": star,
                    "display_name": "科创示例",
                    "name": "KC",
                    "security_type": "stock",
                    "exchange": "XSHG",
                    "list_date": "2019-07-22",
                    "delist_date": None,
                },
                {
                    "canonical_code": stock,
                    "display_name": "主板示例",
                    "name": "ZB",
                    "security_type": "stock",
                    "exchange": "XSHE",
                    "list_date": "2000-01-01",
                    "delist_date": None,
                },
            ]
        ),
    )
    _publish(
        pub,
        "price_bars_1d",
        pd.DataFrame(
            [
                {
                    "canonical_code": star,
                    "trade_date": d,
                    "open": 50.0,
                    "high": 55.0,
                    "low": 48.0,
                    "close": 50.0,
                    "volume": 500000.0,
                    "money": 25000000.0,
                    "paused": False,
                    "high_limit": 60.0,
                    "low_limit": 40.0,
                }
                for d in (day1, day2)
            ]
            + [
                {
                    "canonical_code": stock,
                    "trade_date": d,
                    "open": 10.0,
                    "high": 11.0,
                    "low": 9.5,
                    "close": 10.0,
                    "volume": 500000.0,
                    "money": 5000000.0,
                    "paused": False,
                    "high_limit": 11.0,
                    "low_limit": 9.0,
                }
                for d in (day1, day2)
            ]
        ),
    )

    m_rows = []
    for d in (day1, day2):
        for r in _build_full_day_1m_rows(star, d, base_price=50.0):
            r["open"] = r["close"] = 50.0
            r["high"] = 50.5
            r["low"] = 49.5
            m_rows.append(r)
        for r in _build_full_day_1m_rows(stock, d, base_price=10.0):
            # 09:35 价格 11.0（涨停价）使 limit=11.0 挂单进入 pending；
            # 09:36 盘中瞬间回踩 low=10.95 后收 11.0 封涨停：触发穿价条件，由 pending_limit_recheck_limits 再次校验拦截！
            if d == day1 and r["trade_time"].endswith("09:36:00"):
                r["open"] = 11.0
                r["close"] = 11.0
                r["high"] = 11.0
                r["low"] = 10.95
            elif d == day1 and r["trade_time"].endswith("09:35:00"):
                r["open"] = 11.0
                r["close"] = 11.0
                r["high"] = 11.0
                r["low"] = 11.0
            else:
                r["open"] = r["close"] = 10.0
                r["high"] = 10.1
                r["low"] = 9.9
            m_rows.append(r)
    _publish(pub, "price_bars_1m", pd.DataFrame(m_rows))
    _publish(
        pub,
        "adjustment_factor",
        pd.DataFrame(
            [
                {"canonical_code": c, "trade_date": d, "factor": 1.0, "source_name": "fixture"}
                for c in (star, stock)
                for d in (day1, day2)
            ]
        ),
    )
    _sync_corporate_actions(tmp_path, [star, stock], "2024-12-01", "2025-01-10", [])
    set_data_provider(LocalBulletDataProvider({"workspace_root": str(tmp_path)}))

    records: Dict[str, object] = {}

    def initialize(context):
        set_option("use_real_price", True)
        set_slippage(FixedSlippage(0.0))
        set_option("enforce_star_min_lot", True)
        set_option("continuous_trading_window_only", True)
        set_option("pending_limit_recheck_limits", True)
        set_option("sell_proceeds_next_bar", True)
        set_order_cost(
            OrderCost(open_tax=0, close_tax=0, open_commission=0.0, close_commission=0.0, min_commission=0.0),
            type="stock",
        )
        run_daily(on_0931, time="09:31")
        run_daily(on_0932, time="09:32")
        run_daily(on_0935, time="09:35")
        run_daily(on_0936, time="09:36")
        run_daily(on_1458, time="14:58")

    def on_0931(context):
        if context.current_dt.date() == dt_mod.date(2025, 1, 2):
            # 首分钟 09:31 应被 continuous_trading_window_only 跳过
            records["o_0931"] = order(stock, 100)

    def on_0932(context):
        if context.current_dt.date() == dt_mod.date(2025, 1, 2):
            # 科创板 100 股被取消，200 股成功
            records["star_100"] = order(star, 100)
            records["star_200"] = order(star, 200)
            # 主板买 1000 股，耗光约 10000 元（总初始资金 20000）
            records["stock_buy"] = order(stock, 1000)
        elif context.current_dt.date() == dt_mod.date(2025, 1, 3):
            # 次日卖出全部主板 1000 股（净回款 10000 元），同一根 bar 试图立刻用回款买科创板应不足资金
            records["cash_before_sell"] = context.portfolio.available_cash
            records["stock_sell"] = order(stock, -1000)
            records["cash_right_after_sell"] = context.portfolio.available_cash
            records["locked_right_after_sell"] = context.portfolio.locked_cash
            records["same_bar_rebuy"] = order(star, 200)

    def on_0935(context):
        if context.current_dt.date() == dt_mod.date(2025, 1, 2):
            # 09:35 涨停价挂单进入 pending，09:36 low=10.95 穿价但收涨停 11.0，应被 pending_limit_recheck_limits 拦截
            records["limit_order"] = order(stock, 100, style=LimitOrderStyle(11.0))
        elif context.current_dt.date() == dt_mod.date(2025, 1, 3):
            # 下一根 bar（09:35）卖出资金已释放到 available_cash
            records["cash_next_bar"] = context.portfolio.available_cash
            records["locked_next_bar"] = context.portfolio.locked_cash

    def on_0936(context):
        if context.current_dt.date() == dt_mod.date(2025, 1, 2):
            records["limit_wait_reason_0936"] = records["limit_order"].extra.get("wait_reason")
            records["limit_filled_0936"] = records["limit_order"].filled
            # 撤掉该限价单，避免后续 09:37 价格回落 10.0 时成交影响次日现金核算
            engine.cancel_pending_order(records["limit_order"].order_id)

    def on_1458(context):
        if context.current_dt.date() == dt_mod.date(2025, 1, 2):
            # 14:58 收盘集合竞价窗内跳过
            records["o_1458"] = order(stock, 100)

    engine = BacktestEngine(
        start_date=day1,
        end_date=day2,
        frequency="minute",
        initial_cash=25000.0,
        initialize=initialize,
    )
    engine.run()

    assert records["o_0931"].status == OrderStatus.canceled
    assert records["o_0931"].extra["cancel_reason"] == "outside_continuous_window"
    assert records["o_1458"].status == OrderStatus.canceled
    assert records["o_1458"].extra["cancel_reason"] == "outside_continuous_window"

    assert records["star_100"].status == OrderStatus.canceled
    assert records["star_100"].extra["cancel_reason"] == "below_star_min_lot"
    assert records["star_200"].status == OrderStatus.filled
    assert records["star_200"].filled == 200

    # 09:36 挂单在涨停复检下不得成交
    assert records["limit_filled_0936"] == 0
    assert records["limit_wait_reason_0936"] == "one_sided_price_limit"

    # 卖出资金下一 bar 释放且总资产守恒（初始 25000 - 买科创板 10000 - 买主板 10000 = 5000 可用，次日卖主板回款 10000 锁定）
    assert records["stock_sell"].status == OrderStatus.filled
    assert records["cash_right_after_sell"] == pytest.approx(5000.0)
    assert records["locked_right_after_sell"] == pytest.approx(10000.0)
    assert records["same_bar_rebuy"].status == OrderStatus.canceled
    assert records["cash_next_bar"] == pytest.approx(15000.0)
    assert records["locked_next_bar"] == pytest.approx(0.0)


def test_engine_historical_china_fees_and_dividend_receivable_delay(tmp_path):
    """验证 historical_china_fees 跨 2023-08-28 印花税减半切换，以及 dividend_receivable_delay 到账守恒。"""
    pub = DatasetPublisher(tmp_path)
    days = ["2023-08-24", "2023-08-25", "2023-08-28", "2023-08-29", "2023-08-30"]
    data_days = ["2023-08-23"] + days
    code = "600519.XSHG"

    _publish(
        pub,
        "trade_calendar",
        pd.DataFrame([{"market": "XSHG", "trade_date": d, "is_open": True} for d in data_days]),
    )
    _publish(
        pub,
        "instrument_master",
        pd.DataFrame(
            [
                {
                    "canonical_code": code,
                    "display_name": "贵州茅台",
                    "name": "GZMT",
                    "security_type": "stock",
                    "exchange": "XSHG",
                    "list_date": "2001-08-27",
                    "delist_date": None,
                }
            ]
        ),
    )
    _publish(
        pub,
        "price_bars_1d",
        pd.DataFrame(
            [
                {
                    "canonical_code": code,
                    "trade_date": d,
                    "open": 100.0,
                    "high": 101.0,
                    "low": 99.0,
                    "close": 100.0,
                    "volume": 500000.0,
                    "money": 50000000.0,
                    "paused": False,
                    "high_limit": 110.0,
                    "low_limit": 90.0,
                }
                for d in data_days
            ]
        ),
    )
    # 每天给 09:31 首根分钟线，供日频开盘撮合
    _publish(
        pub,
        "price_bars_1m",
        pd.DataFrame(
            [
                {
                    "canonical_code": code,
                    "trade_time": f"{d} 09:31:00",
                    "trade_date": d,
                    "open": 100.0,
                    "high": 100.0,
                    "low": 100.0,
                    "close": 100.0,
                    "volume": 10000.0,
                    "money": 1000000.0,
                    "paused": False,
                }
                for d in days
            ]
        ),
    )
    # 2023-08-28 除息，每股派现 1.0 元（税后 0.8 元，200 股应收 160 元），到账日 2023-08-30
    _sync_corporate_actions(
        tmp_path,
        [code],
        "2023-08-01",
        "2023-09-01",
        [
            {
                "canonical_code": code,
                "action_date": "2023-08-28",
                "ex_date": "2023-08-28",
                "announcement_date": "2023-08-20",
                "record_date": "2023-08-25",
                "payment_date": "2023-08-30",
                "action_type": "dividend",
                "bonus_pre_tax": 1.0,
                "share_bonus_ratio": 0.0,
                "share_transfer_ratio": 0.0,
                "rights_issue_ratio": 0.0,
                "rights_issue_price": 0.0,
                "scale_factor": 1.0,
                "source_name": "fixture",
            }
        ],
    )
    _publish(
        pub,
        "adjustment_factor",
        pd.DataFrame(
            [{"canonical_code": code, "trade_date": d, "factor": 1.0, "source_name": "fixture"} for d in data_days]
        ),
    )
    set_data_provider(LocalBulletDataProvider({"workspace_root": str(tmp_path)}))

    snapshots: Dict[str, Dict[str, float]] = {}

    def initialize(context):
        set_option("use_real_price", True)
        set_slippage(FixedSlippage(0.0))
        set_option("historical_china_fees", True)
        set_option("dividend_receivable_delay", True)
        set_order_cost(
            OrderCost(open_tax=0, close_tax=0.001, open_commission=0.0003, close_commission=0.0003, min_commission=5.0),
            type="stock",
        )

    def handle_data(context, data):
        day_str = context.current_dt.strftime("%Y-%m-%d")
        if day_str == "2023-08-24":
            # 买 400 股（40,000 元）：佣金 12 元，过户费 0.40 元
            order(code, 400)
        elif day_str == "2023-08-25":
            # 印花税减半前卖 200 股（20,000 元）：印花税 20.00 元 + 过户费 0.20 元 = 20.20 元
            order(code, -200)
        elif day_str == "2023-08-28":
            # 除息日记录应收红利 160 元（未到账 2023-08-30），此时 available_cash 尚未收到 160 元
            snapshots["ex_day_before_sell"] = {
                "cash": context.portfolio.available_cash,
                "receivable": context.portfolio.dividend_receivable,
                "total": context.portfolio.total_value,
            }
            # 印花税减半日卖清剩余 200 股（20,000 元）：印花税 10.00 元 + 过户费 0.20 元 = 10.20 元
            order(code, -200)
        elif day_str == "2023-08-29":
            # 虽已清仓，但未到账日仍挂在 dividend_receivable，总资产守恒
            snapshots["between_day"] = {
                "cash": context.portfolio.available_cash,
                "receivable": context.portfolio.dividend_receivable,
                "total": context.portfolio.total_value,
            }
        elif day_str == "2023-08-30":
            # 到账日自动划入 available_cash，dividend_receivable 归零，总资产严格不变
            snapshots["pay_day"] = {
                "cash": context.portfolio.available_cash,
                "receivable": context.portfolio.dividend_receivable,
                "total": context.portfolio.total_value,
            }

    engine = BacktestEngine(
        start_date=days[0],
        end_date=days[-1],
        frequency="day",
        initial_cash=100000.0,
        initialize=initialize,
        handle_data=handle_data,
    )
    engine.run()

    assert len(engine.trades) == 3
    t_buy, t_sell_before, t_sell_after = engine.trades
    # 买入（2023-08-24）：40000 * 0.0003 = 12.0，过户费 40000 * 0.00001 = 0.40
    assert t_buy.commission == pytest.approx(12.0)
    assert t_buy.tax == pytest.approx(0.40)

    # 2023-08-25 卖出（减半前）：20000 * 0.001 = 20.0 印花税 + 0.20 过户费 = 20.20
    assert t_sell_before.commission == pytest.approx(6.0)
    assert t_sell_before.tax == pytest.approx(20.20)

    # 2023-08-28 卖出（减半日）：20000 * 0.0005 = 10.0 印花税 + 0.20 过户费 = 10.20
    assert t_sell_after.commission == pytest.approx(6.0)
    assert t_sell_after.tax == pytest.approx(10.20)

    # 分红应收延迟：除息日应收 160 元；29 日空仓仍保留 160 元应收；30 日划入可用现金且总资产守恒
    assert snapshots["ex_day_before_sell"]["receivable"] == pytest.approx(160.0)
    assert snapshots["between_day"]["receivable"] == pytest.approx(160.0)
    assert snapshots["pay_day"]["receivable"] == pytest.approx(0.0)
    assert snapshots["pay_day"]["cash"] == pytest.approx(snapshots["between_day"]["cash"] + 160.0)
    assert snapshots["pay_day"]["total"] == pytest.approx(snapshots["between_day"]["total"])


def test_engine_tick_call_auction_queue_delay_strict_crossing_and_silent_buffer(tmp_path):
    """验证早盘 09:15/09:20/09:24:45 集合竞价排队、延迟超时拒单、09:25 撮合与 09:26 静默缓冲到 09:30。"""
    pub = DatasetPublisher(tmp_path)
    day = "2025-01-02"
    code_a = "000001.XSHE"  # 有官方 call_auction 表
    code_b = "600519.XSHG"  # 无官方 call_auction 表，回退至 >= 09:25:00 首帧 tick

    _publish(
        pub,
        "trade_calendar",
        pd.DataFrame([{"market": "XSHG", "trade_date": day, "is_open": True}]),
    )
    _publish(
        pub,
        "instrument_master",
        pd.DataFrame(
            [
                {
                    "canonical_code": code_a,
                    "display_name": "标的A",
                    "name": "A",
                    "security_type": "stock",
                    "exchange": "XSHE",
                    "list_date": "2000-01-01",
                    "delist_date": None,
                },
                {
                    "canonical_code": code_b,
                    "display_name": "标的B",
                    "name": "B",
                    "security_type": "stock",
                    "exchange": "XSHG",
                    "list_date": "2000-01-01",
                    "delist_date": None,
                },
            ]
        ),
    )
    _publish(
        pub,
        "price_bars_1d",
        pd.DataFrame(
            [
                {
                    "canonical_code": code_a,
                    "trade_date": day,
                    "open": 10.50,
                    "high": 11.00,
                    "low": 10.00,
                    "close": 10.80,
                    "volume": 500000.0,
                    "money": 5250000.0,
                    "paused": False,
                    "high_limit": 11.55,
                    "low_limit": 9.45,
                },
                {
                    "canonical_code": code_b,
                    "trade_date": day,
                    "open": 20.20,
                    "high": 21.00,
                    "low": 19.80,
                    "close": 20.50,
                    "volume": 500000.0,
                    "money": 10100000.0,
                    "paused": False,
                    "high_limit": 22.00,
                    "low_limit": 18.00,
                },
            ]
        ),
    )
    # 仅给 code_a 发布官方 call_auction 表，验证官方优先与无表回退两条链路
    _publish(
        pub,
        "call_auction",
        pd.DataFrame(
            [
                {
                    "canonical_code": code_a,
                    "trade_date": day,
                    "trade_time": f"{day} 09:25:00",
                    "current": 10.50,
                    "volume": 10000.0,
                    "money": 105000.0,
                    "pre_close": 10.50,
                    "high_limit": 11.55,
                    "low_limit": 9.45,
                    "is_st": False,
                }
            ]
        ),
    )
    tick_rows = [
        # code_a 早盘 09:15 / 09:20 / 09:24:45 / 09:24:58 / 09:25:00 / 09:26:00 / 09:30:03
        {
            "canonical_code": code_a,
            "trade_time": f"{day} 09:15:00",
            "trade_date": day,
            "current": 10.40,
            "high": 0.0,
            "low": 0.0,
            "volume": 0.0,
            "money": 0.0,
            "a1_p": 10.40,
            "a1_v": 5000.0,
            "b1_p": 10.40,
            "b1_v": 5000.0,
            "high_limit": 11.55,
            "low_limit": 9.45,
        },
        {
            "canonical_code": code_a,
            "trade_time": f"{day} 09:20:00",
            "trade_date": day,
            "current": 10.45,
            "high": 0.0,
            "low": 0.0,
            "volume": 0.0,
            "money": 0.0,
            "a1_p": 10.45,
            "a1_v": 6000.0,
            "b1_p": 10.45,
            "b1_v": 6000.0,
            "high_limit": 11.55,
            "low_limit": 9.45,
        },
        {
            "canonical_code": code_a,
            "trade_time": f"{day} 09:24:45",
            "trade_date": day,
            "current": 10.48,
            "high": 0.0,
            "low": 0.0,
            "volume": 0.0,
            "money": 0.0,
            "a1_p": 10.48,
            "a1_v": 8000.0,
            "b1_p": 10.48,
            "b1_v": 8000.0,
            "high_limit": 11.55,
            "low_limit": 9.45,
        },
        {
            "canonical_code": code_a,
            "trade_time": f"{day} 09:24:58",
            "trade_date": day,
            "current": 10.49,
            "high": 0.0,
            "low": 0.0,
            "volume": 0.0,
            "money": 0.0,
            "a1_p": 10.49,
            "a1_v": 9000.0,
            "b1_p": 10.49,
            "b1_v": 9000.0,
            "high_limit": 11.55,
            "low_limit": 9.45,
        },
        {
            "canonical_code": code_a,
            "trade_time": f"{day} 09:25:00",
            "trade_date": day,
            "current": 10.55,  # 与官方表 10.50 不同，用于验证官方表优先
            "high": 10.55,
            "low": 10.55,
            "volume": 12000.0,
            "money": 126600.0,
            "a1_p": 10.56,
            "a1_v": 4000.0,
            "b1_p": 10.55,
            "b1_v": 4000.0,
            "high_limit": 11.55,
            "low_limit": 9.45,
        },
        # 09:26:00 静默缓冲期静止盘口：a1_p=10.50，但连续竞价首帧 09:30:03 才是 10.80
        {
            "canonical_code": code_a,
            "trade_time": f"{day} 09:26:00",
            "trade_date": day,
            "current": 10.50,
            "high": 10.55,
            "low": 10.50,
            "volume": 12000.0,
            "money": 126600.0,
            "a1_p": 10.50,
            "a1_v": 5000.0,
            "b1_p": 10.49,
            "b1_v": 5000.0,
            "high_limit": 11.55,
            "low_limit": 9.45,
        },
        {
            "canonical_code": code_a,
            "trade_time": f"{day} 09:30:03",
            "trade_date": day,
            "current": 10.80,
            "high": 10.80,
            "low": 10.50,
            "volume": 18000.0,
            "money": 191400.0,
            "a1_p": 10.80,
            "a1_v": 5000.0,
            "b1_p": 10.79,
            "b1_v": 5000.0,
            "high_limit": 11.55,
            "low_limit": 9.45,
        },
        # code_b 无官方 call_auction 表，仅 09:25:00 及 09:30:00 tick
        {
            "canonical_code": code_b,
            "trade_time": f"{day} 09:25:00",
            "trade_date": day,
            "current": 20.20,
            "high": 20.20,
            "low": 20.20,
            "volume": 20000.0,
            "money": 404000.0,
            "a1_p": 20.21,
            "a1_v": 5000.0,
            "b1_p": 20.20,
            "b1_v": 5000.0,
            "high_limit": 22.00,
            "low_limit": 18.00,
        },
        {
            "canonical_code": code_b,
            "trade_time": f"{day} 09:30:00",
            "trade_date": day,
            "current": 20.30,
            "high": 20.30,
            "low": 20.20,
            "volume": 25000.0,
            "money": 505500.0,
            "a1_p": 20.31,
            "a1_v": 5000.0,
            "b1_p": 20.30,
            "b1_v": 5000.0,
            "high_limit": 22.00,
            "low_limit": 18.00,
        },
    ]
    _publish(pub, "ticks", pd.DataFrame(tick_rows))
    _publish(
        pub,
        "adjustment_factor",
        pd.DataFrame(
            [
                {"canonical_code": c, "trade_date": day, "factor": 1.0, "source_name": "fixture"}
                for c in (code_a, code_b)
            ]
        ),
    )
    set_data_provider(LocalBulletDataProvider({"workspace_root": str(tmp_path)}))

    observed_ticks: List[str] = []
    orders_map: Dict[str, object] = {}
    pre_0925_trade_counts: List[int] = []
    at_0925_pos_a: List[int] = []
    at_0926_trade_count: List[int] = []

    def initialize(context):
        subscribe([code_a, code_b], "tick")
        set_option("use_real_price", True)
        set_option("tick_orderbook_matching", True)
        set_option("tick_call_auction_queue", True)
        set_option("tick_call_auction_strict_crossing", True)
        set_option("tick_call_auction_clear_cap_ratio", 0.10)
        set_option("tick_order_delay_seconds", 3)
        set_option("tick_halt_gap_seconds", 60)
        set_option("tick_halt_cooldown_seconds", 60)
        set_order_cost(
            OrderCost(open_tax=0, close_tax=0, open_commission=0.0, close_commission=0.0, min_commission=0.0),
            type="stock",
        )
        run_daily(on_0920_daily, time="09:20")

    def on_0920_daily(context):
        # run_daily 在 09:20 为尚未有早盘 tick 的 code_b 下竞价买单，验证回退 >= 09:25 首帧 tick
        orders_map["daily_b_buy"] = order(code_b, 500, style=LimitOrderStyle(20.50))

    def handle_tick(context, tick):
        ts = tick.datetime.strftime("%H:%M:%S")
        observed_ticks.append(f"{tick.code}@{ts}")
        if tick.code != code_a:
            return
        if ts == "09:20:00":
            # 限价 10.50 等于官方开盘价 10.50：严格穿价模式下不得成交
            orders_map["not_crossed_a"] = order(code_a, 300, style=LimitOrderStyle(10.50))
        elif ts == "09:24:45":
            # 09:24:45 + 3s = 09:24:48 < 09:25:00，正常排入 09:25 集合竞价；请求 1500 股受 10% 上限缩为 1000 股
            orders_map["crossed_a"] = order(code_a, 1500, style=LimitOrderStyle(10.60))
        elif ts == "09:24:58":
            # 09:25 前检查尚未发生任何成交
            pre_0925_trade_counts.append(len(engine.trades))
            # 09:24:58 + 3s = 09:25:01 >= 09:25:00，默认 reject -> missed_call_auction
            orders_map["late_a"] = order(code_a, 200, style=LimitOrderStyle(10.70))
        elif ts == "09:25:00":
            pos = context.portfolio.positions.get(code_a)
            at_0925_pos_a.append(int(pos.total_amount) if pos else 0)
        elif ts == "09:26:00":
            # 09:26 静默缓冲期下单：不得按 09:26 的 a1_p=10.50 成交，应等到 09:30:03 按 10.80 成交
            at_0926_trade_count.append(len(engine.trades))
            orders_map["silent_buf_a"] = order(code_a, 200, style=LimitOrderStyle(10.90))

    engine = BacktestEngine(
        start_date=day,
        end_date=day,
        frequency="tick",
        initial_cash=200000.0,
        initialize=initialize,
        handle_tick=handle_tick,
    )
    engine.run()

    # 1. 09:15/09:20/09:24:45 均收到逐帧 handle_tick，且 09:25 前零成交
    assert f"{code_a}@09:15:00" in observed_ticks
    assert f"{code_a}@09:20:00" in observed_ticks
    assert f"{code_a}@09:24:45" in observed_ticks
    assert pre_0925_trade_counts == [0]

    # 2. 09:20 限价 == 10.50 未严格穿价取消
    assert orders_map["not_crossed_a"].status == OrderStatus.canceled
    assert orders_map["not_crossed_a"].extra["cancel_reason"] == "limit_not_crossed"

    # 3. 09:24:45 买 1500 股在 09:25:00 按官方表 10.50 成交 1000 股（参与率上限 10% * 10000）
    assert orders_map["crossed_a"].status == OrderStatus.partly_canceled
    assert orders_map["crossed_a"].filled == 1000
    assert orders_map["crossed_a"].price == pytest.approx(10.50)
    assert orders_map["crossed_a"].extra["call_auction_source"] == "call_auction_table"
    assert at_0925_pos_a == [1000]

    # 4. 09:20 run_daily 下单 code_b 无官方表时回退 >= 09:25 首帧 tick (20.20, vol=20000) 成交 500 股
    assert orders_map["daily_b_buy"].status == OrderStatus.filled
    assert orders_map["daily_b_buy"].filled == 500
    assert orders_map["daily_b_buy"].price == pytest.approx(20.20)
    assert orders_map["daily_b_buy"].extra["call_auction_source"] == "first_tick_at_or_after_0925"

    # 5. 09:24:58 + 3s >= 09:25:00 错过集合竞价拒单
    assert orders_map["late_a"].status == OrderStatus.rejected
    assert orders_map["late_a"].extra["rejection_reason"] == "missed_call_auction"

    # 6. 09:26:00 下单不在 09:26 静止盘口(10.50)成交，而在 09:30:03 首帧(10.80)成交且不被临停误拦
    assert at_0926_trade_count == [2]  # 09:26 时刻仅含 09:25 的两笔竞价成交
    assert orders_map["silent_buf_a"].status == OrderStatus.filled
    assert orders_map["silent_buf_a"].filled == 200
    assert orders_map["silent_buf_a"].price == pytest.approx(10.80)
    assert orders_map["silent_buf_a"].extra.get("pre_continuous_buffered") is True

    # 核对成交时间轴：前两笔在 09:25:00，第三笔在 09:30:03
    assert len(engine.trades) == 3
    assert engine.trades[0].time == dt_mod.datetime(2025, 1, 2, 9, 25, 0)
    assert engine.trades[1].time == dt_mod.datetime(2025, 1, 2, 9, 25, 0)
    assert engine.trades[2].time == dt_mod.datetime(2025, 1, 2, 9, 30, 3)


def test_engine_tick_call_auction_unfilled_continuous_same_batch_cash_star_and_limit_down(tmp_path):
    """验证集合竞价未成交/超时顺延至 09:30、同次先卖不复用买款、科创板 200 股、跌停被动买与历史税费。"""
    pub = DatasetPublisher(tmp_path)
    day = "2023-08-28"  # 印花税减半生效日（卖方 0.0005，双边过户费 0.00001）
    held_code = "000001.XSHE"
    buy_code = "000002.XSHE"
    star_code = "688001.XSHG"
    down_code = "000003.XSHE"

    _publish(
        pub,
        "trade_calendar",
        pd.DataFrame([{"market": "XSHG", "trade_date": day, "is_open": True}]),
    )
    _publish(
        pub,
        "instrument_master",
        pd.DataFrame(
            [
                {
                    "canonical_code": c,
                    "display_name": c,
                    "name": c,
                    "security_type": "stock",
                    "exchange": "XSHG" if c.endswith(".XSHG") else "XSHE",
                    "list_date": "2019-07-22",
                    "delist_date": None,
                }
                for c in (held_code, buy_code, star_code, down_code)
            ]
        ),
    )
    _publish(
        pub,
        "price_bars_1d",
        pd.DataFrame(
            [
                {
                    "canonical_code": held_code,
                    "trade_date": day,
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.5,
                    "close": 10.0,
                    "volume": 500000.0,
                    "money": 5000000.0,
                    "paused": False,
                    "high_limit": 11.0,
                    "low_limit": 9.0,
                },
                {
                    "canonical_code": buy_code,
                    "trade_date": day,
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.5,
                    "close": 10.0,
                    "volume": 500000.0,
                    "money": 5000000.0,
                    "paused": False,
                    "high_limit": 11.0,
                    "low_limit": 9.0,
                },
                {
                    "canonical_code": star_code,
                    "trade_date": day,
                    "open": 20.0,
                    "high": 21.0,
                    "low": 19.0,
                    "close": 20.0,
                    "volume": 500000.0,
                    "money": 10000000.0,
                    "paused": False,
                    "high_limit": 24.0,
                    "low_limit": 16.0,
                },
                {
                    "canonical_code": down_code,
                    "trade_date": day,
                    "open": 9.0,
                    "high": 10.0,
                    "low": 9.0,
                    "close": 9.0,
                    "volume": 500000.0,
                    "money": 4500000.0,
                    "paused": False,
                    "high_limit": 11.0,
                    "low_limit": 9.0,
                },
            ]
        ),
    )
    _publish(
        pub,
        "call_auction",
        pd.DataFrame(
            [
                {
                    "canonical_code": held_code,
                    "trade_date": day,
                    "trade_time": f"{day} 09:25:00",
                    "current": 10.0,
                    "volume": 50000.0,
                    "money": 500000.0,
                    "pre_close": 10.0,
                    "high_limit": 11.0,
                    "low_limit": 9.0,
                    "is_st": False,
                },
                {
                    "canonical_code": buy_code,
                    "trade_date": day,
                    "trade_time": f"{day} 09:25:00",
                    "current": 10.0,
                    "volume": 5000.0,  # 10% 上限 -> 500 股
                    "money": 50000.0,
                    "pre_close": 10.0,
                    "high_limit": 11.0,
                    "low_limit": 9.0,
                    "is_st": False,
                },
                {
                    "canonical_code": star_code,
                    "trade_date": day,
                    "trade_time": f"{day} 09:25:00",
                    "current": 20.0,
                    "volume": 20000.0,
                    "money": 400000.0,
                    "pre_close": 20.0,
                    "high_limit": 24.0,
                    "low_limit": 16.0,
                    "is_st": False,
                },
                {
                    "canonical_code": down_code,
                    "trade_date": day,
                    "trade_time": f"{day} 09:25:00",
                    "current": 9.0,  # 跌停开盘
                    "volume": 20000.0,
                    "money": 180000.0,
                    "pre_close": 10.0,
                    "high_limit": 11.0,
                    "low_limit": 9.0,
                    "is_st": False,
                },
            ]
        ),
    )
    tick_rows = [
        # 09:20 / 09:24:58 / 09:30:00
        {
            "canonical_code": held_code,
            "trade_time": f"{day} 09:20:00",
            "trade_date": day,
            "current": 10.0,
            "high": 0.0,
            "low": 0.0,
            "volume": 0.0,
            "money": 0.0,
            "a1_p": 10.0,
            "a1_v": 5000.0,
            "b1_p": 10.0,
            "b1_v": 5000.0,
            "high_limit": 11.0,
            "low_limit": 9.0,
        },
        {
            "canonical_code": held_code,
            "trade_time": f"{day} 09:30:00",
            "trade_date": day,
            "current": 10.0,
            "high": 10.0,
            "low": 10.0,
            "volume": 60000.0,
            "money": 600000.0,
            "a1_p": 10.01,
            "a1_v": 5000.0,
            "b1_p": 10.00,
            "b1_v": 5000.0,
            "high_limit": 11.0,
            "low_limit": 9.0,
        },
        {
            "canonical_code": buy_code,
            "trade_time": f"{day} 09:24:58",
            "trade_date": day,
            "current": 10.0,
            "high": 0.0,
            "low": 0.0,
            "volume": 0.0,
            "money": 0.0,
            "a1_p": 10.0,
            "a1_v": 5000.0,
            "b1_p": 10.0,
            "b1_v": 5000.0,
            "high_limit": 11.0,
            "low_limit": 9.0,
        },
        {
            "canonical_code": buy_code,
            "trade_time": f"{day} 09:30:00",
            "trade_date": day,
            "current": 10.10,
            "high": 10.10,
            "low": 10.00,
            "volume": 10000.0,
            "money": 100500.0,
            "a1_p": 10.10,
            "a1_v": 5000.0,
            "b1_p": 10.09,
            "b1_v": 5000.0,
            "high_limit": 11.0,
            "low_limit": 9.0,
        },
        {
            "canonical_code": star_code,
            "trade_time": f"{day} 09:30:00",
            "trade_date": day,
            "current": 20.0,
            "high": 20.0,
            "low": 20.0,
            "volume": 25000.0,
            "money": 500000.0,
            "a1_p": 20.01,
            "a1_v": 5000.0,
            "b1_p": 20.00,
            "b1_v": 5000.0,
            "high_limit": 24.0,
            "low_limit": 16.0,
        },
        {
            "canonical_code": down_code,
            "trade_time": f"{day} 09:30:00",
            "trade_date": day,
            "current": 9.0,
            "high": 9.0,
            "low": 9.0,
            "volume": 25000.0,
            "money": 225000.0,
            "a1_p": 9.00,
            "a1_v": 5000.0,
            "b1_p": 0.0,
            "b1_v": 0.0,
            "high_limit": 11.0,
            "low_limit": 9.0,
        },
    ]
    _publish(pub, "ticks", pd.DataFrame(tick_rows))
    _publish(
        pub,
        "adjustment_factor",
        pd.DataFrame(
            [
                {"canonical_code": c, "trade_date": day, "factor": 1.0, "source_name": "fixture"}
                for c in (held_code, buy_code, star_code, down_code)
            ]
        ),
    )
    _sync_corporate_actions(
        tmp_path, [held_code, buy_code, star_code, down_code], "2023-08-01", "2023-09-01", []
    )
    set_data_provider(LocalBulletDataProvider({"workspace_root": str(tmp_path)}))

    # --- 场景 A：同次竞价先卖不立即复用买款 + 科创板 200 股 + 部分/超时顺延至 09:30 + 跌停保守拒单 ---
    rec_a: Dict[str, object] = {}

    def init_a(context):
        subscribe([held_code, buy_code, star_code, down_code], "tick")
        set_option("use_real_price", True)
        set_option("tick_orderbook_matching", True)
        set_option("tick_call_auction_queue", True)
        set_option("tick_call_auction_strict_crossing", True)
        set_option("tick_call_auction_clear_cap_ratio", 0.10)
        set_option("tick_call_auction_unfilled_action", "continuous")
        set_option("tick_call_auction_late_action", "continuous")
        set_option("tick_call_auction_passive_limit_down", False)
        set_option("tick_order_delay_seconds", 3)
        set_option("enforce_star_min_lot", True)
        set_option("historical_china_fees", True)
        set_order_cost(
            OrderCost(open_tax=0, close_tax=0.001, open_commission=0.0003, close_commission=0.0003, min_commission=5.0),
            type="stock",
        )
        run_daily(on_0920_a, time="09:20")
        run_daily(on_0925_a, time="09:25")

    def on_0920_a(context):
        # 初始现金仅 10000 元，持仓 held_code 2000 股（价值 20000 元）
        # 1. 先卖 held_code 2000 股（回款约 19984 元），但同次竞价买单不得复用这笔回款！
        rec_a["sell_held"] = order(held_code, -2000, style=LimitOrderStyle(9.80))
        # 2. 买 buy_code 800 股（限价 10.20）：受 10% 上限(500 股)在 09:25 成交 500 股(耗 5005.05)，剩余 300 股顺延至 09:30:00 成交
        rec_a["partial_buy"] = order(buy_code, 800, style=LimitOrderStyle(10.20))
        # 3. 科创板买 100 股（不满足 200 股起买取消）
        rec_a["star_100"] = order(star_code, 100, style=LimitOrderStyle(20.50))
        # 4. 科创板买 200 股（耗 ~4005.04，与买 buy_code 500 股合计 ~9010 <= 10000，成功）
        rec_a["star_200"] = order(star_code, 200, style=LimitOrderStyle(20.50))
        # 5. 同次竞价再用剩余 <1000 元去买 500 股 buy_code：不得复用 sell_held 的 20000 回款，现金仅剩 ~990 -> 不足 100 股取消
        rec_a["no_reuse_buy"] = order(buy_code, 500, style=LimitOrderStyle(10.20))
        # 6. 跌停开盘被动买单（limit=9.00 == low_limit），passive_limit_down=False 拦截后因 continuous 顺延到 09:30 成交
        # 注意此时现金已不够 100 股，等 09:25 结束后卖款入账，09:30:00 时反而有钱成交，所以这里同时验证顺延逻辑！

    def on_0925_a(context):
        rec_a["cash_at_0925_after_auction"] = context.portfolio.available_cash

    def on_tick_a(context, tick):
        if tick.code == buy_code and tick.datetime.strftime("%H:%M:%S") == "09:24:58":
            # 09:24:58 + 3s = 09:25:01 >= 09:25:00，late_action='continuous' 顺延至 09:30:00 成交
            rec_a["late_continuous"] = order(buy_code, 200, style=LimitOrderStyle(10.20))

    engine_a = BacktestEngine(
        start_date=day,
        end_date=day,
        frequency="tick",
        initial_cash=10000.0,
        initial_positions=[{"security": held_code, "amount": 2000, "avg_cost": 10.0}],
        initialize=init_a,
        handle_tick=on_tick_a,
    )
    engine_a.run()

    # 卖单在 09:25 成交，按 2023-08-28 印花税减半：20000 * 0.0005 = 10.0 印花税 + 20000 * 0.00001 = 0.20 过户费 = 10.20，佣金 6.0
    assert rec_a["sell_held"].status == OrderStatus.filled
    sell_trades = [t for t in engine_a.trades if t.order_id == rec_a["sell_held"].order_id]
    assert len(sell_trades) == 1
    assert sell_trades[0].commission == pytest.approx(6.0)
    assert sell_trades[0].tax == pytest.approx(10.20)

    # 科创板 100 股取消，200 股成交
    assert rec_a["star_100"].status == OrderStatus.canceled
    assert rec_a["star_100"].extra["cancel_reason"] == "below_star_min_lot"
    assert rec_a["star_200"].status == OrderStatus.filled
    assert rec_a["star_200"].filled == 200

    # 同次竞价禁止复用卖单回款：no_reuse_buy 必须因现金不足取消，但 09:25 竞价结束后卖单回款已入账
    assert rec_a["no_reuse_buy"].status == OrderStatus.canceled
    assert rec_a["no_reuse_buy"].extra["cancel_reason"] == "insufficient_cash"
    assert rec_a["cash_at_0925_after_auction"] > 20000.0

    # 部分成交余量顺延：buy_code 800 股 -> 09:25 成交 500@10.0 + 09:30:00 成交 300@10.10，总 800 股
    assert rec_a["partial_buy"].status == OrderStatus.filled
    assert rec_a["partial_buy"].filled == 800
    assert rec_a["partial_buy"].price == pytest.approx((500 * 10.0 + 300 * 10.10) / 800)
    partial_trades = [t for t in engine_a.trades if t.order_id == rec_a["partial_buy"].order_id]
    assert len(partial_trades) == 2
    assert partial_trades[0].time == dt_mod.datetime(2023, 8, 28, 9, 25, 0)
    assert partial_trades[1].time == dt_mod.datetime(2023, 8, 28, 9, 30, 0)

    # 延迟超时单 late_action='continuous' 顺延至 09:30:00 成交
    assert rec_a["late_continuous"].status == OrderStatus.filled
    assert rec_a["late_continuous"].filled == 200
    assert rec_a["late_continuous"].price == pytest.approx(10.10)
    assert rec_a["late_continuous"].extra.get("call_auction_late_routed") == "continuous"

    # --- 场景 B：验证 tick_call_auction_passive_limit_down False vs True ---
    for allow_passive, expect_filled in ((False, False), (True, True)):
        rec_b: Dict[str, object] = {}

        def init_b(context, _allow=allow_passive):
            subscribe(down_code, "tick")
            set_option("use_real_price", True)
            set_option("tick_call_auction_queue", True)
            set_option("tick_call_auction_strict_crossing", True)
            set_option("tick_call_auction_passive_limit_down", _allow)
            set_option("tick_call_auction_unfilled_action", "cancel")
            set_order_cost(
                OrderCost(open_tax=0, close_tax=0, open_commission=0.0, close_commission=0.0, min_commission=0.0),
                type="stock",
            )
            run_daily(
                lambda ctx: rec_b.__setitem__("down_buy", order(down_code, 300, style=LimitOrderStyle(9.0))),
                time="09:20",
            )

        eng_b = BacktestEngine(
            start_date=day,
            end_date=day,
            frequency="tick",
            initial_cash=50000.0,
            initialize=init_b,
        )
        eng_b.run()
        if expect_filled:
            assert rec_b["down_buy"].status == OrderStatus.filled
            assert rec_b["down_buy"].filled == 300
            assert rec_b["down_buy"].price == pytest.approx(9.0)
        else:
            assert rec_b["down_buy"].status == OrderStatus.canceled
            assert rec_b["down_buy"].extra["cancel_reason"] == "conservative_limit_down_buy"


def test_asset_dir_and_resolve_asset_path_security_and_strategy_injection(tmp_path, monkeypatch):
    """验证 get_asset_dir / resolve_asset_path 优先级、路径逃逸拦截及策略全局与 jqdata 注入。"""
    monkeypatch.delenv("BT_ASSET_DIR", raising=False)
    monkeypatch.delenv("BT_MODEL_DIR", raising=False)

    # 1. 无环境变量且无策略上下文时返回 None，resolve_asset_path 抛清晰 FileNotFoundError
    assert get_asset_dir() is None
    with pytest.raises(FileNotFoundError, match="BT_ASSET_DIR"):
        resolve_asset_path("model.json")

    # 2. BT_MODEL_DIR 生效；BT_ASSET_DIR 优先级高于 BT_MODEL_DIR
    model_dir = tmp_path / "models_env"
    asset_dir = tmp_path / "assets_env"
    (model_dir / "sub").mkdir(parents=True)
    (asset_dir / "sub").mkdir(parents=True)
    (model_dir / "sub" / "cfg.json").write_text('{"src": "model"}', encoding="utf-8")
    (asset_dir / "sub" / "cfg.json").write_text('{"src": "asset"}', encoding="utf-8")

    monkeypatch.setenv("BT_MODEL_DIR", str(model_dir))
    assert get_asset_dir() == model_dir.resolve()
    assert resolve_asset_path("sub/cfg.json") == (model_dir / "sub" / "cfg.json").resolve()

    monkeypatch.setenv("BT_ASSET_DIR", str(asset_dir))
    assert get_asset_dir() == asset_dir.resolve()
    assert resolve_asset_path("sub/cfg.json") == (asset_dir / "sub" / "cfg.json").resolve()

    # 3. 严格拦截 .. 路径逃逸、绝对路径、盘符路径、空路径与越界软链接
    outside_file = tmp_path / "secret.txt"
    outside_file.write_text("top-secret", encoding="utf-8")
    escape_link = asset_dir / "escape_link.txt"
    escape_link.symlink_to(outside_file)

    for bad_path in (
        "",
        "   ",
        "../secret.txt",
        "sub/../../secret.txt",
        "..\\secret.txt",
        "/etc/passwd",
        str(outside_file),
        "C:\\Windows\\win.ini",
        "sub\x00cfg.json",
        "escape_link.txt",
    ):
        with pytest.raises(ValueError):
            resolve_asset_path(bad_path)

    # 缺失目标文件抛清晰 FileNotFoundError
    with pytest.raises(FileNotFoundError, match="missing.bin"):
        resolve_asset_path("sub/missing.bin")

    # 4. 清除环境变量后，通过真实策略文件加载自动发现同目录 assets/，并验证全局作用域与 jqdata 注入
    monkeypatch.delenv("BT_ASSET_DIR", raising=False)
    monkeypatch.delenv("BT_MODEL_DIR", raising=False)

    strat_dir = tmp_path / "demo_strategy"
    strat_assets = strat_dir / "assets" / "weights"
    strat_assets.mkdir(parents=True)
    weight_file = strat_assets / "alpha.json"
    weight_file.write_text('{"version": 1}', encoding="utf-8")

    strat_file = strat_dir / "strategy.py"
    strat_file.write_text(
        "from jqdata import get_asset_dir as jq_get_asset_dir, resolve_asset_path as jq_resolve_asset_path\n"
        "TOP_ASSET_DIR = get_asset_dir()\n"
        "TOP_WEIGHT = resolve_asset_path('weights/alpha.json')\n"
        "def initialize(context):\n"
        "    g.asset_dir = get_asset_dir()\n"
        "    g.jq_asset_dir = jq_get_asset_dir()\n"
        "    g.weight_path = resolve_asset_path('weights/alpha.json')\n"
        "    g.jq_weight_path = jq_resolve_asset_path('weights/alpha.json')\n",
        encoding="utf-8",
    )

    pub = DatasetPublisher(tmp_path / "bt_data")
    day = "2025-01-02"
    _publish(pub, "trade_calendar", pd.DataFrame([{"market": "XSHG", "trade_date": day, "is_open": True}]))
    set_data_provider(LocalBulletDataProvider({"workspace_root": str(tmp_path / "bt_data")}))

    engine = BacktestEngine(
        strategy_file=str(strat_file),
        start_date=day,
        end_date=day,
        frequency="day",
        initial_cash=100000.0,
    )
    engine.run()

    from bullet_trade.core.globals import g
    import sys

    expected_dir = (strat_dir / "assets").resolve()
    expected_file = weight_file.resolve()
    assert sys.modules["strategy"].TOP_ASSET_DIR == expected_dir
    assert sys.modules["strategy"].TOP_WEIGHT == expected_file
    assert g.asset_dir == expected_dir
    assert g.jq_asset_dir == expected_dir
    assert g.weight_path == expected_file
    assert g.jq_weight_path == expected_file
