"""跨数据源统一复权回归测试。

作者: BruceLee
职责: 验证 JQData、JQDataRPC、Tushare、RQData、GM、MiniQMT、EasyTdx 及本地双路径
      在未复权累计因子、动态前复权（含历史参考日真实价）、后复权方向与配股权益分离上的一致性。
输入: 离线合成行情与 mock 上游客户端，不访问网络、不读写共享行情目录。
输出: pytest 断言。
上下游: 覆盖 bullet_trade.data.providers 各适配器及 bullet_data.adjust。
"""

from __future__ import annotations

from datetime import date as Date
from types import SimpleNamespace

import pandas as pd
import pytest

from bullet_trade.data.providers.easy_tdx import EasyTdxProvider
from bullet_trade.data.providers.gm import GmDataProvider
from bullet_trade.data.providers.jqdata import JQDataProvider
from bullet_trade.data.providers.jqdata_rpc import JQDataRpcProvider
from bullet_trade.data.providers.local import LocalBulletDataProvider
from bullet_trade.data.providers.miniqmt import MiniQMTProvider
from bullet_trade.data.providers.rqdata import RQDataProvider
from bullet_trade.data.providers.tushare import TushareProvider


@pytest.mark.unit
def test_jqdata_provider_raw_with_factor_uses_post_and_keeps_raw_prices(monkeypatch) -> None:
    """JQDataProvider 在 fq=None 请求 factor 时，价格保持原价，factor 走 fq='post' 绝对累计因子。"""
    calls: list[dict] = []

    def fake_jq_get_price(**kwargs):
        calls.append(dict(kwargs))
        idx = pd.to_datetime(["2022-01-12", "2022-01-14"])
        if kwargs.get("fq") == "post":
            return pd.DataFrame({"factor": [1.0, 5.0]}, index=idx)
        assert kwargs.get("fq") is None
        return pd.DataFrame({"close": [5.192, 1.015]}, index=idx)

    monkeypatch.setattr("bullet_trade.data.providers.jqdata.jq.get_price", fake_jq_get_price)
    provider = JQDataProvider({"cache_dir": None})
    monkeypatch.setattr(
        provider._cache, "cached_call", lambda _n, kw, fn, result_type=None: fn(kw)
    )

    # 1. 只取 factor（工作台同步 adjustment_factor 的路径）
    only_factor = provider.get_price(
        "513100.XSHG",
        start_date="2022-01-12",
        end_date="2022-01-14",
        fields=["factor"],
        fq=None,
        force_no_engine=True,
    )
    assert only_factor["factor"].tolist() == [1.0, 5.0]
    assert calls[-1]["fq"] == "post"

    # 2. 同时取原价 + factor：价格不复权、因子为真实累计因子
    both = provider.get_price(
        "513100.XSHG",
        start_date="2022-01-12",
        end_date="2022-01-14",
        fields=["close", "factor"],
        fq=None,
    )
    assert both["close"].tolist() == [5.192, 1.015]
    assert both["factor"].tolist() == [1.0, 5.0]


@pytest.mark.unit
def test_tushare_provider_etf_adjustment_pre_post_and_raw_factor(monkeypatch) -> None:
    """TushareProvider 支持 ETF 复权（优先 fund_adj，缺因子回退事件）、修正 post 方向并支持深市基金。"""
    provider = TushareProvider({"cache_dir": None})

    class _DummyTS:
        def pro_bar(self, **kwargs):
            return pd.DataFrame(
                {
                    "ts_code": [kwargs["ts_code"], kwargs["ts_code"]],
                    "trade_date": ["20220112", "20220114"],
                    "open": [5.180, 1.035],
                    "high": [5.210, 1.045],
                    "low": [5.150, 1.010],
                    "close": [5.192, 1.015],
                    "pre_close": [5.150, 1.038],
                    "vol": [1000.0, 5000.0],
                    "amount": [519.2, 510.0],
                }
            )

    class _DummyPro:
        def fund_adj(self, ts_code, start_date, end_date):
            _ = (ts_code, start_date, end_date)
            return pd.DataFrame(
                {"trade_date": ["20220112", "20220114"], "adj_factor": [1.0, 5.0]}
            )

        def fund_div(self, ts_code):
            assert ts_code == "159915.SZ"
            return pd.DataFrame(
                [
                    {
                        "div_proc": "实施",
                        "ex_date": "20240610",
                        "div_cash": 0.05,
                    }
                ]
            )

    monkeypatch.setattr(provider, "_ensure_ts_module", lambda: _DummyTS())
    monkeypatch.setattr(provider, "_ensure_client", lambda: _DummyPro())
    monkeypatch.setattr(
        provider._cache, "cached_call", lambda _n, kw, fn, result_type=None: fn(kw)
    )

    # 1. ETF 前复权（不再返回原价 5.192）
    pre = provider.get_price(
        "513100.XSHG",
        start_date="2022-01-12",
        end_date="2022-01-14",
        fields=["close", "pre_close"],
        fq="pre",
        pre_factor_ref_date="2022-01-14",
    )
    assert pre.iloc[0]["close"] == pytest.approx(5.192 / 5.0)
    assert pre.iloc[1]["close"] == pytest.approx(1.015)

    # 2. ETF 后复权（修正倒数：后期价放大为 1.015 * 5）
    post = provider.get_price(
        "513100.XSHG",
        start_date="2022-01-12",
        end_date="2022-01-14",
        fields=["close"],
        fq="post",
        pre_factor_ref_date="2022-01-12",
    )
    assert post.iloc[0]["close"] == pytest.approx(5.192)
    assert post.iloc[1]["close"] == pytest.approx(1.015 * 5.0)

    # 3. fq=None 请求 factor 时返回真实累计因子且价格不变
    raw = provider.get_price(
        "513100.XSHG",
        start_date="2022-01-12",
        end_date="2022-01-14",
        fields=["close", "factor"],
        fq=None,
    )
    assert raw["close"].tolist() == [5.192, 1.015]
    assert raw["factor"].tolist() == [1.0, 5.0]

    # 4. 深市 ETF 159915.XSHE 走 fund_div（per_base=1）
    events = provider.get_split_dividend("159915.XSHE", "2024-01-01", "2024-12-31")
    assert len(events) == 1
    assert events[0]["security_type"] == "fund"
    assert events[0]["per_base"] == 1
    assert events[0]["bonus_pre_tax"] == pytest.approx(0.05)


@pytest.mark.unit
def test_gm_provider_raw_with_factor_returns_cumulative_factor_without_scaling_prices() -> None:
    """GM 在 fq=None 显式请求 factor 时返回真实累计 adj_factor，同时保持价格和 pre_close 未复权。"""
    info = {
        "symbol": "SHSE.513100",
        "sec_type": 2,
        "sec_type1": 1020,
        "sec_type2": 102001,
        "price_tick": 0.001,
        "listed_date": "2013-05-15",
        "delisted_date": "2099-01-01",
    }

    class _Client:
        def auth(self):
            return None

        def query(self, method, **kwargs):
            if method in {"get_instrumentinfos", "get_symbol_infos"}:
                return [info]
            if method == "get_trading_dates":
                return ["2022-01-12", "2022-01-14"]
            if method == "history":
                return [
                    {
                        "symbol": "SHSE.513100",
                        "eob": "2022-01-12 15:00:00+08:00",
                        "open": 5.18,
                        "high": 5.21,
                        "low": 5.15,
                        "close": 5.192,
                        "volume": 100000.0,
                        "amount": 519200.0,
                    },
                    {
                        "symbol": "SHSE.513100",
                        "eob": "2022-01-14 15:00:00+08:00",
                        "open": 1.035,
                        "high": 1.045,
                        "low": 1.01,
                        "close": 1.015,
                        "volume": 500000.0,
                        "amount": 510000.0,
                    },
                ]
            if method == "get_history_instruments":
                return [
                    {
                        "symbol": "SHSE.513100",
                        "trade_date": "2022-01-12",
                        "is_suspended": 0,
                        "pre_close": 5.15,
                        "upper_limit": 5.665,
                        "lower_limit": 4.635,
                        "adj_factor": 1.0,
                    },
                    {
                        "symbol": "SHSE.513100",
                        "trade_date": "2022-01-14",
                        "is_suspended": 0,
                        "pre_close": 1.038,
                        "upper_limit": 1.142,
                        "lower_limit": 0.934,
                        "adj_factor": 5.0,
                    },
                ]
            raise AssertionError(method)

    provider = GmDataProvider({"client": _Client()})
    raw = provider.get_price(
        "513100.XSHG",
        start_date="2022-01-12",
        end_date="2022-01-14",
        fields=["close", "pre_close", "factor"],
        fq=None,
        skip_paused=True,
    )
    assert raw["close"].tolist() == [5.192, 1.015]
    assert raw["pre_close"].tolist() == [5.15, 1.038]
    assert raw["factor"].tolist() == [1.0, 5.0]


@pytest.mark.unit
def test_rqdata_provider_minute_bars_join_daily_factor_and_manual_pre_ref() -> None:
    """RQData 分钟线请求 factor 或 pre_factor_ref_date 时按日期映射，不再因带时分秒 join 变 NaN。"""

    class _FakeRQ:
        def get_price(self, **kwargs):
            idx = pd.MultiIndex.from_tuples(
                [
                    ("513100.XSHG", pd.Timestamp("2022-01-12 09:31:00")),
                    ("513100.XSHG", pd.Timestamp("2022-01-14 09:31:00")),
                ],
                names=["order_book_id", "datetime"],
            )
            return pd.DataFrame({"close": [5.192, 1.015], "volume": [100.0, 500.0]}, index=idx)

        def get_ex_factor(self, order_book_ids, start_date=None, end_date=None, market="cn"):
            _ = (order_book_ids, start_date, end_date, market)
            return pd.DataFrame(
                {
                    "order_book_id": ["513100.XSHG"],
                    "ex_date": ["2022-01-14"],
                    "ex_cum_factor": [5.0],
                }
            )

        def get_trading_dates(self, start, end, market="cn"):
            _ = (start, end, market)
            return [pd.Timestamp("2022-01-12"), pd.Timestamp("2022-01-14")]

    provider = RQDataProvider({"rqdatac": _FakeRQ(), "authenticated": True})
    minute_pre = provider.get_price(
        "513100.XSHG",
        start_date="2022-01-12 09:30:00",
        end_date="2022-01-14 15:00:00",
        frequency="1m",
        fields=["close", "factor"],
        fq="pre",
        pre_factor_ref_date="2022-01-14",
    )
    assert minute_pre["factor"].tolist() == [1.0, 5.0]
    assert minute_pre.iloc[0]["close"] == pytest.approx(5.192 / 5.0)
    assert minute_pre.iloc[1]["close"] == pytest.approx(1.015)


@pytest.mark.unit
def test_miniqmt_excludes_rights_from_free_scale_covers_sz_fund_and_exposes_factor(
    monkeypatch,
) -> None:
    """MiniQMT 不把付费配股计入免费持仓倍数，正确识别深市基金，且在 fq=None/pre 下输出真实因子。"""

    class _FakeXt:
        def get_instrument_detail(self, code):
            return {"PriceTick": 0.001 if code.startswith(("5", "15")) else 0.01, "OpenDate": "20150101"}

        def get_divid_factors(self, stock_code, start_time="", end_time=""):
            _ = (start_time, end_time)
            if stock_code == "159915.SZ":
                return pd.DataFrame(
                    {
                        "time": [int(pd.Timestamp("2024-06-10", tz="Asia/Shanghai").timestamp() * 1000)],
                        "interest": [0.05],
                        "stockBonus": [0.0],
                        "stockGift": [0.0],
                        "allotNum": [0.0],
                        "allotPrice": [0.0],
                    }
                )
            return pd.DataFrame(
                {
                    "time": [int(pd.Timestamp("2023-08-10", tz="Asia/Shanghai").timestamp() * 1000)],
                    "interest": [0.0],
                    "stockBonus": [0.0],
                    "stockGift": [0.0],
                    "allotNum": [0.3],
                    "allotPrice": [9.59],
                }
            )

        def get_local_data(self, stock_list, count=-1, period="1d", start_time="", end_time="", dividend_type="none"):
            _ = (count, period, start_time, end_time, dividend_type)
            code = stock_list[0]
            return {
                code: pd.DataFrame(
                    {
                        "time": ["20230801", "20230810"],
                        "open": [11.60, 11.17],
                        "high": [11.70, 11.20],
                        "low": [11.50, 10.70],
                        "close": [11.64, 10.75],
                        "volume": [1000.0, 2000.0],
                        "amount": [11640.0, 21500.0],
                    }
                )
            }

        def get_trading_dates(self, market, start_time="", end_time="", count=-1):
            _ = (market, start_time, end_time, count)
            return [
                int(pd.Timestamp("2023-08-01").timestamp() * 1000),
                int(pd.Timestamp("2023-08-10").timestamp() * 1000),
            ]

    provider = MiniQMTProvider({"cache_dir": None, "auto_download": False})
    monkeypatch.setattr(provider, "_ensure_xtdata", lambda: _FakeXt())
    monkeypatch.setattr(
        provider._cache, "cached_call", lambda _n, kw, fn, result_type=None: fn(kw)
    )

    # 1. 配股事件：scale_factor 必须为 1.0（不白送股），配股信息单独保留
    rights_events = provider.get_split_dividend("600081.XSHG", "2023-01-01", "2023-12-31")
    assert len(rights_events) == 1
    assert rights_events[0]["scale_factor"] == pytest.approx(1.0)
    assert rights_events[0]["rights_issue_ratio"] == pytest.approx(0.3)
    assert rights_events[0]["rights_issue_price"] == pytest.approx(9.59)

    # 2. 深市 ETF 识别为 fund 且 per_base=1
    sz_fund_events = provider.get_split_dividend("159915.XSHE", "2024-01-01", "2024-12-31")
    assert len(sz_fund_events) == 1
    assert sz_fund_events[0]["security_type"] == "fund"
    assert sz_fund_events[0]["per_base"] == 1
    assert sz_fund_events[0]["bonus_pre_tax"] == pytest.approx(0.05)

    # 3. fq=None 请求 factor 时返回事件派生的累计后复权因子（> 1.0），且原价不变
    raw = provider.get_price(
        "600081.XSHG",
        start_date="2023-08-01",
        end_date="2023-08-10",
        fields=["close", "factor"],
        fq=None,
        skip_paused=True,
    )
    assert raw["close"].tolist() == [11.64, 10.75]
    expected_ref = round((11.64 + 0.3 * 9.59) / 1.3, 2)  # 11.17
    assert raw.iloc[0]["factor"] == pytest.approx(1.0)
    assert raw.iloc[1]["factor"] == pytest.approx(11.64 / expected_ref)


@pytest.mark.unit
def test_easy_tdx_raw_with_factor_returns_cumulative_event_factor() -> None:
    """EasyTdxProvider 在 fq=None 请求 factor 时保持原价并返回单调递增累计事件因子。"""
    kline = [
        {"datetime": "2023-08-01", "open": 11.6, "high": 11.7, "low": 11.5, "close": 11.64, "vol": 1000.0, "amount": 11640.0},
        {"datetime": "2023-08-10", "open": 11.17, "high": 11.2, "low": 10.7, "close": 10.75, "vol": 2000.0, "amount": 21500.0},
    ]
    xdxr = pd.DataFrame(
        [
            {
                "market": 1,
                "code": "600081",
                "date": "2023-08-10",
                "category": 1,
                "fenhong": 0.0,
                "songzhuangu": 0.0,
                "peigu": 0.3,
                "peigujia": 9.59,
            }
        ]
    )

    class _FakeMacClient:
        def get_stock_kline(self, **kwargs):
            _ = kwargs
            return kline

    provider = EasyTdxProvider({"client": _FakeMacClient(), "use_stub": False})
    provider._fetch_xdxr_events = lambda _sec: xdxr  # type: ignore[method-assign]

    raw = provider.get_price(
        "600081.XSHG",
        start_date="2023-08-01",
        end_date="2023-08-10",
        fields=["close", "factor"],
        fq="none",
    )
    assert raw["close"].tolist() == [11.64, 10.75]
    expected_ref = round((11.64 + 0.3 * 9.59) / 1.3, 2)
    assert raw.iloc[0]["factor"] == pytest.approx(1.0)
    assert raw.iloc[1]["factor"] == pytest.approx(11.64 / expected_ref)


@pytest.mark.unit
def test_cross_provider_parity_on_rights_issue_and_dynamic_prefactor(tmp_path) -> None:
    """同一配股样本在本地（权益派生路径）、JQDataRPC、MiniQMT、EasyTdx 上动态前复权完全一致。"""
    from bullet_data.bullet_trade_source import BulletTradeSyncSource, ProviderSyncContract
    from bullet_data.maintenance import IncrementalSyncRequest, MaintenanceService
    from bullet_data.publisher import DatasetPublisher, PublishRequest
    from bullet_data.schema import get_object_spec

    code = "600081.XSHG"
    d1, d2 = "2023-08-01", "2023-08-10"
    expected_ref = round((11.64 + 0.3 * 9.59) / 1.3, 2)  # 11.17
    cum_factor = 11.64 / expected_ref

    # 1. 本地 BulletData（无原生 adjustment_factor，强制走 corporate_actions 自动派生路径）
    pub = DatasetPublisher(tmp_path)
    pub.publish(
        PublishRequest("instrument_master", "fix", "r1"),
        pd.DataFrame(
            [
                {
                    "canonical_code": code,
                    "source_code": code,
                    "display_name": "测试配股",
                    "name": "CSPG",
                    "security_type": "stock",
                    "exchange": "XSHG",
                    "list_date": "2000-01-01",
                    "delist_date": None,
                    "is_active": True,
                }
            ]
        ),
    )
    cal = pd.DataFrame(
        {
            "market": "XSHG",
            "trade_date": pd.date_range(d1, d2, freq="D").strftime("%Y-%m-%d"),
            "is_open": [day in (d1, d2) for day in pd.date_range(d1, d2, freq="D").strftime("%Y-%m-%d")],
        }
    )
    pub.publish(PublishRequest("trade_calendar", "fix", "r2"), cal)
    pub.publish(
        PublishRequest("price_bars_1d", "fix", "r3"),
        pd.DataFrame(
            {
                "canonical_code": [code, code],
                "trade_date": [d1, d2],
                "open": [11.60, 11.17],
                "high": [11.70, 11.20],
                "low": [11.50, 10.70],
                "close": [11.64, 10.75],
                "volume": [1000.0, 2000.0],
                "money": [11640.0, 21500.0],
                "pre_close": [11.50, expected_ref],
                "paused": [False, False],
            }
        ),
    )
    action_row = {
        "canonical_code": code,
        "action_date": d2,
        "ex_date": d2,
        "announcement_date": None,
        "record_date": d1,
        "payment_date": None,
        "action_type": "rights",
        "bonus_pre_tax": 0.0,
        "share_bonus_ratio": 0.0,
        "share_transfer_ratio": 0.0,
        "rights_issue_ratio": 0.3,
        "rights_issue_price": 9.59,
        "scale_factor": 1.0,
        "source_name": "fix",
    }
    sync_source = BulletTradeSyncSource(
        SimpleNamespace(
            get_corporate_actions_detail=lambda sec, *, start_date, end_date: pd.DataFrame.from_records(
                [action_row] if sec == code else [],
                columns=get_object_spec("corporate_actions").columns,
            )
        ),
        source_name="fix",
        contract=ProviderSyncContract(corporate_actions_detail=True),
        observed_at=d2,
    )
    MaintenanceService(tmp_path).run_incremental(
        IncrementalSyncRequest("r4", "corporate_actions", "fix", (code,), d1, d2),
        sync_source,
    )

    local_provider = LocalBulletDataProvider({"workspace_root": str(tmp_path)})
    local_pre_after = local_provider.get_price(
        code, start_date=d1, end_date=d2, fields=["close"], fq="pre", pre_factor_ref_date=d2
    )
    local_pre_before = local_provider.get_price(
        code, start_date=d1, end_date=d1, fields=["close"], fq="pre", pre_factor_ref_date=d1
    )
    assert local_pre_after.attrs["adjustment_source"] == "derived:corporate_actions"
    assert float(local_pre_before.iloc[0]["close"]) == pytest.approx(11.64)
    assert float(local_pre_after.iloc[0]["close"]) == pytest.approx(expected_ref)
    assert float(local_pre_after.iloc[1]["close"]) == pytest.approx(10.75)

    # 2. 核对本地账户权益不把配股当免费送股
    local_div = local_provider.get_split_dividend(code, d1, d2)
    assert len(local_div) == 1
    assert local_div[0]["scale_factor"] == pytest.approx(1.0)

    # 3. EasyTdx 事件复权结果与本地派生完全一致
    tdx_client = SimpleNamespace(
        get_stock_kline=lambda **_: [
            {"datetime": d1, "open": 11.60, "high": 11.70, "low": 11.50, "close": 11.64, "vol": 1000.0, "amount": 11640.0},
            {"datetime": d2, "open": 11.17, "high": 11.20, "low": 10.70, "close": 10.75, "vol": 2000.0, "amount": 21500.0},
        ]
    )
    tdx = EasyTdxProvider({"client": tdx_client, "use_stub": False})
    tdx._fetch_xdxr_events = lambda _s: pd.DataFrame(  # type: ignore[method-assign]
        [{"market": 1, "code": "600081", "date": d2, "category": 1, "fenhong": 0.0, "songzhuangu": 0.0, "peigu": 0.3, "peigujia": 9.59}]
    )
    tdx_pre_after = tdx.get_price(code, start_date=d1, end_date=d2, fields=["close"], fq="pre", pre_factor_ref_date=d2)
    tdx_pre_before = tdx.get_price(code, start_date=d1, end_date=d1, fields=["close"], fq="pre", pre_factor_ref_date=d1)
    assert float(tdx_pre_before.iloc[0]["close"]) == pytest.approx(float(local_pre_before.iloc[0]["close"]))
    assert float(tdx_pre_after.iloc[0]["close"]) == pytest.approx(float(local_pre_after.iloc[0]["close"]))
    assert float(tdx_pre_after.iloc[1]["close"]) == pytest.approx(float(local_pre_after.iloc[1]["close"]))

    # 4. JQDataRpcProvider fq=None 取 factor 返回相同累计因子
    rpc = JQDataRpcProvider({"host": "fixture.invalid", "port": 19000, "authkey": "k"})
    rpc._call = lambda _m, **kw: pd.DataFrame(  # type: ignore[method-assign]
        {"factor": [1.0, cum_factor]}, index=pd.to_datetime([d1, d2])
    ) if kw.get("fq") == "post" else pd.DataFrame({"close": [11.64, 10.75]}, index=pd.to_datetime([d1, d2]))
    rpc_raw = rpc.get_price(code, start_date=d1, end_date=d2, fields=["close", "factor"], fq=None)
    assert rpc_raw["close"].tolist() == [11.64, 10.75]
    assert rpc_raw["factor"].tolist() == pytest.approx([1.0, cum_factor])
