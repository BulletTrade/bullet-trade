"""M2 回测去未来量、单笔同 Bar 不重复吃量与纯日线无分时运行离线反事实测试。

作者: BruceLee
职责:
    基于真实 BacktestEngine 与 LocalBulletDataProvider 合成离线工作区，验证 M2 全部核心契约：
    1. 1m/5m 即时市价单与立即可成限价单使用当前已完成 bar 成交量 × order_volume_ratio，
       改变当日其余时段及日终总量不影响成交；零量 bar 绝不借全天量；不同委托独立限量，
       同一笔限价单在同根 bar 不重复吃量；
    2. 日频开盘（即使存在 1m 表含 09:31）不读取 09:31 高低量与日终量，仅用届时可知开盘价/竞价
       与严格前日量；盘前与开盘窗缺失 open 绝不泄露当日 close；
    3. 纯日线普通运行（不设 daily_open_fallback、无任何分时/竞价/Tick、strict_data=True）
       跨日持仓 open/close 调度估值、开盘前后状态对照、真实下单与账户守恒，且不误记缺数；
    4. 纯日线开盘限价部分/未成可主动撤单或日终释放，全程零分钟读取；显式 14:50 缺分钟仍严格报错；
    5. 安全策略写法实跑：开盘执行、可预定收盘执行、收盘后算信号次日执行，以及防收盘信号回填今日成交。
主要输入:
    pytest tmp_path 临时离线 bullet-data Parquet 合成夹具与策略回调。
主要输出:
    因果反事实、数据读取次数、成交量价时间、data_quality 与账户资金持仓守恒断言。
上下游关系:
    可选依赖 bullet_data（未安装时通过 pytest.importorskip 跳过本模块）；
    下游检验 core.engine、core.equity_matching 与 data.api。
关键环境或配置约定:
    全程禁网；用例前后重置全局设置、上下文、调度与订单队列。
"""

from __future__ import annotations

import datetime as dt_mod
import socket
import types
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Sequence, Tuple

import pandas as pd
import pytest

pytest.importorskip("bullet_data")
from bullet_data.publisher import DatasetPublisher, PublishRequest  # noqa: E402

from bullet_trade.core.api import (  # noqa: E402
    FixedSlippage,
    LimitOrderStyle,
    MarketOrderStyle,
    OrderCost,
    OrderStatus,
    cancel_order,
    get_bars,
    get_call_auction,
    get_current_data,
    get_current_tick,
    get_price,
    get_ticks,
    order,
    run_daily,
    set_option,
    set_order_cost,
    set_slippage,
    subscribe,
)
from bullet_trade.core.engine import BacktestEngine  # noqa: E402
from bullet_trade.core.exceptions import BacktestDataError, FutureDataError  # noqa: E402
from bullet_trade.core.globals import g  # noqa: E402
from bullet_trade.core.orders import clear_order_queue  # noqa: E402
from bullet_trade.core.scheduler import unschedule_all  # noqa: E402
from bullet_trade.core.settings import reset_settings  # noqa: E402
from bullet_trade.data.api import (  # noqa: E402
    reload_data_provider_from_env,
    set_current_context,
    set_data_provider,
    set_security_tplus_resolver,
)
from bullet_trade.data.providers.local import LocalBulletDataProvider  # noqa: E402


class _SpyLocalProvider(LocalBulletDataProvider):
    """记录行情与竞价读取明细的本地只读探针 provider。

    协作对象:
        继承 LocalBulletDataProvider，供 M2 反事实测试核验零分钟读与零未来字段读。
    关键状态:
        price_calls: get_price 调用参数列表。
        auction_calls: get_call_auction 调用参数列表。
    """

    def __init__(self, config: Dict[str, Any]) -> None:
        """初始化探针状态并透传本地数据工作区配置。

        Args:
            config: LocalBulletDataProvider 配置字典。
        """
        super().__init__(config)
        self.price_calls: List[Dict[str, Any]] = []
        self.auction_calls: List[Dict[str, Any]] = []

    def get_price(self, security: Any, *args: Any, **kwargs: Any) -> pd.DataFrame:
        """记录每次 get_price 调用的频率、时间与字段参数并透传父类。

        Args:
            security: 标的代码或列表。
            *args: 位置参数。
            **kwargs: 关键字参数。

        Returns:
            pd.DataFrame: 父类返回的行情表。
        """
        self.price_calls.append(
            {
                "security": security,
                "frequency": kwargs.get("frequency"),
                "start_date": str(kwargs.get("start_date")) if kwargs.get("start_date") is not None else None,
                "end_date": str(kwargs.get("end_date")) if kwargs.get("end_date") is not None else None,
                "fields": list(kwargs["fields"]) if kwargs.get("fields") is not None else None,
            }
        )
        return super().get_price(security, *args, **kwargs)

    def get_call_auction(self, security: Any, *args: Any, **kwargs: Any) -> pd.DataFrame:
        """记录每次集合竞价查询参数并透传父类。

        Args:
            security: 标的代码或列表。
            *args: 位置参数。
            **kwargs: 关键字参数。

        Returns:
            pd.DataFrame: 父类返回的集合竞价表。
        """
        self.auction_calls.append({"security": security, "kwargs": dict(kwargs)})
        return super().get_call_auction(security, *args, **kwargs)


def _pub(pub: DatasetPublisher, name: str, rows: Sequence[Dict[str, Any]]) -> None:
    """将合成行序列发布到本地工作区指定 canonical 对象。

    Args:
        pub: DatasetPublisher 实例。
        name: canonical 对象名。
        rows: 行字典序列。
    """
    pub.publish(PublishRequest(object_name=name, source_name="m2", sync_run_id=f"m2_{name}"), pd.DataFrame(rows))


def _sync_empty_corporate_actions(wdir: Any, codes: List[str], start_date: str, end_date: str) -> None:
    """为多日持仓工作区写入空的 corporate_actions 区间覆盖证据。

    Args:
        wdir: 临时工作区根目录。
        codes: 标的代码列表。
        start_date: 覆盖开始日。
        end_date: 覆盖结束日。
    """
    from bullet_data import (
        BulletTradeSyncSource,
        IncrementalSyncRequest,
        MaintenanceService,
        ProviderSyncContract,
    )
    from bullet_data.schema import get_object_spec

    def _fetch(_security: str, *, start_date: str, end_date: str) -> pd.DataFrame:
        return pd.DataFrame(columns=get_object_spec("corporate_actions").columns)

    start_pad = (pd.Timestamp(start_date) - pd.Timedelta(days=45)).strftime("%Y-%m-%d")
    end_pad = (pd.Timestamp(end_date) + pd.Timedelta(days=45)).strftime("%Y-%m-%d")
    source = BulletTradeSyncSource(
        SimpleNamespace(get_corporate_actions_detail=_fetch),
        source_name="m2",
        contract=ProviderSyncContract(corporate_actions_detail=True),
        observed_at=end_pad,
    )
    receipt = MaintenanceService(wdir).run_incremental(
        IncrementalSyncRequest("m2-sync-ca", "corporate_actions", "m2", codes, start_pad, end_pad),
        source,
    )
    assert receipt.state == "SUCCEEDED"


def _bar_1d(
    code: str,
    day: str,
    *,
    open_p: Optional[float] = 10.0,
    high: float = 10.5,
    low: float = 9.5,
    close: float = 10.2,
    vol: float = 20000.0,
    paused: bool = False,
    hi_lim: float = 11.0,
    lo_lim: float = 9.0,
) -> Dict[str, Any]:
    """构造单条合成日线记录。

    Args:
        code: 标的代码。
        day: 交易日。
        open_p: 开盘价（支持 None/NaN 构造缺失开盘测试）。
        high: 最高价。
        low: 最低价。
        close: 收盘价。
        vol: 成交量。
        paused: 是否停牌。
        hi_lim: 涨停价。
        lo_lim: 跌停价。

    Returns:
        Dict[str, Any]: 符合 price_bars_1d schema 的记录字典。
    """
    base = float(open_p) if open_p is not None else float(close)
    eff_high = max(high, base, float(close))
    eff_low = min(low, base, float(close))
    return {
        "canonical_code": code,
        "trade_date": day,
        "open": open_p,
        "high": eff_high,
        "low": eff_low,
        "close": close,
        "volume": vol,
        "money": round(base * vol, 2),
        "paused": paused,
        "high_limit": hi_lim,
        "low_limit": lo_lim,
    }


def _full_day_1m(code: str, day: str, overrides: Dict[str, Dict[str, Any]], *, default_vol: float = 5000.0) -> List[Dict[str, Any]]:
    """生成单日完整 240 根 1m 合成 K 线，并按 HH:MM:SS 覆写关键 bar。

    Args:
        code: 标的代码。
        day: 交易日。
        overrides: 按 HH:MM:SS 覆写字段的字典。
        default_vol: 其余分钟默认成交量。

    Returns:
        List[Dict[str, Any]]: 240 条 1m 记录。
    """
    rows: List[Dict[str, Any]] = []
    day_ts = pd.Timestamp(day)
    for start_h, start_m in ((9, 31), (13, 1)):
        cursor = day_ts + pd.Timedelta(hours=start_h, minutes=start_m)
        for _ in range(120):
            hms = cursor.strftime("%H:%M:%S")
            rec: Dict[str, Any] = {
                "canonical_code": code,
                "trade_time": f"{day} {hms}",
                "trade_date": day,
                "open": 10.0,
                "high": 10.05,
                "low": 9.95,
                "close": 10.0,
                "volume": default_vol,
                "money": 10.0 * default_vol,
                "paused": False,
            }
            if hms in overrides:
                rec.update(overrides[hms])
            rows.append(rec)
            cursor += pd.Timedelta(minutes=1)
    return rows


def _full_day_5m(code: str, day: str, overrides: Dict[str, Dict[str, Any]], *, default_vol: float = 5000.0) -> List[Dict[str, Any]]:
    """生成单日完整 48 根 5m 合成 K 线，并按 HH:MM:SS 覆写关键 bar。

    Args:
        code: 标的代码。
        day: 交易日。
        overrides: 按 HH:MM:SS 覆写字段的字典。
        default_vol: 其余 5m bar 默认成交量。

    Returns:
        List[Dict[str, Any]]: 48 条 5m 记录。
    """
    rows: List[Dict[str, Any]] = []
    day_ts = pd.Timestamp(day)
    for start_h, start_m in ((9, 35), (13, 5)):
        cursor = day_ts + pd.Timedelta(hours=start_h, minutes=start_m)
        for _ in range(24):
            hms = cursor.strftime("%H:%M:%S")
            rec: Dict[str, Any] = {
                "canonical_code": code,
                "trade_time": f"{day} {hms}",
                "trade_date": day,
                "open": 4.0,
                "high": 4.05,
                "low": 3.95,
                "close": 4.0,
                "volume": default_vol,
                "money": 4.0 * default_vol,
                "paused": False,
            }
            if hms in overrides:
                rec.update(overrides[hms])
            rows.append(rec)
            cursor += pd.Timedelta(minutes=5)
    return rows


def _seed_workspace(
    wdir: Any,
    days: List[str],
    instruments: List[Tuple[str, str, str, str]],
    bars_1d: List[Dict[str, Any]],
    *,
    bars_1m: Optional[List[Dict[str, Any]]] = None,
    bars_5m: Optional[List[Dict[str, Any]]] = None,
    call_auction: Optional[List[Dict[str, Any]]] = None,
    with_corporate_actions: bool = False,
) -> None:
    """发布 M2 离线回放工作区所需的最小基础表与可选行情表。

    Args:
        wdir: 临时工作区根目录。
        days: 交易日列表。
        instruments: (code, security_type, exchange, list_date) 序列。
        bars_1d: 日线记录列表。
        bars_1m: 可选 1m 记录列表。
        bars_5m: 可选 5m 记录列表。
        call_auction: 可选集合竞价记录列表。
        with_corporate_actions: 是否发布空 corporate_actions 覆盖证据（跨日持仓需要）。
    """
    pub = DatasetPublisher(wdir)
    _pub(pub, "trade_calendar", [{"market": "XSHG", "trade_date": d, "is_open": True} for d in days])
    _pub(
        pub,
        "instrument_master",
        [
            {
                "canonical_code": c,
                "display_name": c,
                "name": c,
                "security_type": st,
                "exchange": ex,
                "list_date": ld,
                "delist_date": None,
            }
            for c, st, ex, ld in instruments
        ],
    )
    _pub(
        pub,
        "adjustment_factor",
        [{"canonical_code": c, "trade_date": d, "factor": 1.0, "source_name": "m2"} for c, _, _, _ in instruments for d in days],
    )
    _pub(pub, "price_bars_1d", bars_1d)
    if bars_1m is not None:
        _pub(pub, "price_bars_1m", bars_1m)
    if bars_5m is not None:
        _pub(pub, "price_bars_5m", bars_5m)
    if call_auction is not None:
        _pub(pub, "call_auction", call_auction)
    if with_corporate_actions:
        _sync_empty_corporate_actions(wdir, [c for c, _, _, _ in instruments], days[0], days[-1])


@pytest.fixture(autouse=True)
def _strict_offline_isolation(monkeypatch):
    """全程禁网并在每个用例前后清理全局设置、调度、上下文与订单队列。"""

    def _deny(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("M2 离线测试禁止任何网络连接")

    monkeypatch.setattr(socket.socket, "connect", _deny)
    clear_order_queue()
    unschedule_all()
    set_security_tplus_resolver(None)
    reset_settings()
    try:
        yield
    finally:
        clear_order_queue()
        unschedule_all()
        set_security_tplus_resolver(None)
        set_current_context(None)
        reset_settings()
        reload_data_provider_from_env()


@pytest.mark.parametrize("freq", ["minute", "5m"])
def test_m2_intraday_bar_volume_causal_and_no_same_bar_double_fill(tmp_path, freq):
    """M2-1: 1m/5m 即时单与立即可成限价按当前 bar 量独立限量，不借全天量，零量不成交，同单同 bar 不重复吃量。"""
    day, code = "2025-01-02", "510300.XSHG"
    outcomes: Dict[str, Any] = {}

    for tag, rest_vol, daily_vol in (("A", 100.0, 20000.0), ("B", 50000.0, 5000000.0)):
        wdir = tmp_path / f"{freq}_{tag}"
        bar_overrides = {
            "09:35:00": {"open": 4.0, "high": 4.02, "low": 3.99, "close": 4.00, "volume": 1000.0},
            "09:40:00": {"open": 4.0, "high": 4.00, "low": 4.00, "close": 4.00, "volume": 0.0},
        }
        kwargs: Dict[str, Any] = {}
        if freq == "minute":
            kwargs["bars_1m"] = _full_day_1m(code, day, bar_overrides, default_vol=rest_vol)
        else:
            kwargs["bars_5m"] = _full_day_5m(code, day, bar_overrides, default_vol=rest_vol)
        _seed_workspace(
            wdir,
            [day],
            [(code, "fund", "XSHG", "2015-01-01")],
            [_bar_1d(code, day, open_p=4.0, high=4.2, low=3.8, close=4.05, vol=daily_vol, hi_lim=4.4, lo_lim=3.6)],
            **kwargs,
        )
        spy = _SpyLocalProvider({"workspace_root": str(wdir)})
        set_data_provider(spy)
        rec: Dict[str, Any] = {}

        def init(ctx: Any) -> None:
            set_option("use_real_price", True)
            set_option("order_volume_ratio", 0.5)
            set_slippage(FixedSlippage(0.0))
            set_order_cost(OrderCost(0, 0, 0.0001, 0.0001, 1.0), type="fund")
            run_daily(
                lambda c: (
                    rec.__setitem__("mkt1", order(code, 2000)),
                    rec.__setitem__("mkt2", order(code, 2000)),
                    rec.__setitem__("lmt_imm", order(code, 2000, style=LimitOrderStyle(4.02))),
                ),
                time="09:35",
            )
            run_daily(
                lambda c: rec.__setitem__("mkt_zero", order(code, 500)),
                time="09:40",
            )

        eng = BacktestEngine(
            start_date=day,
            end_date=day,
            frequency=freq,
            initial_cash=200000.0,
            strict_data=True,
            initialize=init,
        )
        eng.run()
        t_0935 = [(t.order_id, t.time, t.amount, t.price) for t in eng.trades if t.time == dt_mod.datetime(2025, 1, 2, 9, 35, 0)]
        outcomes[tag] = {"rec": rec, "t_0935": t_0935, "calls": spy.price_calls}

    # 仅改当日其余时段量与日终全天量，09:35 成交完全一致（均为当 bar 1000*0.5=500，每笔独立限量）
    assert [(x[1], x[2], x[3]) for x in outcomes["A"]["t_0935"]] == [(x[1], x[2], x[3]) for x in outcomes["B"]["t_0935"]]
    for tag in ("A", "B"):
        rec = outcomes[tag]["rec"]
        assert rec["mkt1"].filled == 500 and rec["mkt1"].extra.get("cancel_reason") == "insufficient_bar_volume"
        assert rec["mkt2"].filled == 500 and rec["mkt2"].extra.get("cancel_reason") == "insufficient_bar_volume"
        # 同一笔立即可成限价单在 09:35 仅成交一次 500 股，同 bar 不重复吃量
        lmt_0935 = [x for x in outcomes[tag]["t_0935"] if x[0] == rec["lmt_imm"].order_id]
        assert len(lmt_0935) == 1 and lmt_0935[0][2] == 500
        # 09:40 零量 bar 绝不借全天量成交
        assert rec["mkt_zero"].filled == 0 and rec["mkt_zero"].status == OrderStatus.canceled
        assert rec["mkt_zero"].extra.get("cancel_reason") == "missing_or_zero_volume_minute"
        # 绝不读取当日日线 volume
        assert not [
            c for c in outcomes[tag]["calls"]
            if c["frequency"] == "daily" and c["fields"] and "volume" in c["fields"]
        ]


def test_m2_daily_open_ignores_0931_and_eod_volume_even_with_1m_present(tmp_path):
    """M2-2: 工作区存在 1m 表含 09:31 时，日频开盘绝不读 09:31 高低量与当日日终量。"""
    days, code = ["2025-01-03", "2025-01-06"], "000001.XSHE"
    outcomes: Dict[str, Any] = {}

    for tag, m0931_low, m0931_vol, eod_vol in (("A", 9.95, 1000.0, 10000.0), ("B", 9.00, 900000.0, 9000000.0)):
        wdir = tmp_path / f"with_1m_{tag}"
        bars_1m = _full_day_1m(
            code,
            "2025-01-06",
            {"09:31:00": {"open": 10.0, "high": 10.8, "low": m0931_low, "close": 10.5, "volume": m0931_vol}},
        )
        _seed_workspace(
            wdir,
            days,
            [(code, "stock", "XSHE", "2015-01-01")],
            [
                _bar_1d(code, "2025-01-03", open_p=9.9, close=10.0, vol=20000.0),  # 严格前日量 20000*0.1=2000
                _bar_1d(code, "2025-01-06", open_p=10.0, high=10.9, low=9.1, close=10.6, vol=eod_vol),
            ],
            bars_1m=bars_1m,
        )
        spy = _SpyLocalProvider({"workspace_root": str(wdir)})
        set_data_provider(spy)
        rec: Dict[str, Any] = {}

        def init(ctx: Any) -> None:
            set_option("use_real_price", True)
            set_option("order_volume_ratio", 0.1)
            set_slippage(FixedSlippage(0.0))

        def on_open(ctx: Any, data: Any) -> None:
            rec["mkt"] = order(code, 5000)
            rec["lmt_below"] = order(code, 1000, style=LimitOrderStyle(9.80))

        eng = BacktestEngine(
            start_date="2025-01-06",
            end_date="2025-01-06",
            frequency="day",
            initial_cash=200000.0,
            strict_data=True,
            initialize=init,
            handle_data=on_open,
        )
        eng.run()
        outcomes[tag] = {
            "trades": [(t.time, t.amount, t.price) for t in eng.trades],
            "rec": rec,
            "calls": spy.price_calls,
            "dq": eng._data_quality_summary(),
        }

    assert outcomes["A"]["trades"] == outcomes["B"]["trades"]
    for tag in ("A", "B"):
        assert outcomes[tag]["rec"]["mkt"].filled == 2000
        assert outcomes[tag]["rec"]["mkt"].extra.get("volume_cap_source") == "prior_daily_volume"
        assert outcomes[tag]["rec"]["lmt_below"].filled == 0
        assert outcomes[tag]["dq"] == {}
        # 绝未发起 09:31 分钟读取或当日日线 volume/high/low 读取
        assert not [c for c in outcomes[tag]["calls"] if c["frequency"] in ("minute", "1m")]
        assert not [
            c for c in outcomes[tag]["calls"]
            if c["frequency"] == "daily"
            and c["start_date"] == "2025-01-06"
            and c["end_date"] == "2025-01-06"
            and set(c["fields"] or []).intersection({"high", "low", "volume"})
        ]


def test_m2_daily_only_multiday_position_valuation_open_close_and_preopen_guard(tmp_path):
    """M2-3: 纯日线无分时不配 fallback 跨日持仓，验证盘前/开盘/收盘估值、真实下单、资金守恒与零缺数。"""
    days = ["2025-01-02", "2025-01-03", "2025-01-06"]
    code = "000001.XSHE"
    _seed_workspace(
        tmp_path,
        days,
        [(code, "stock", "XSHE", "2015-01-01")],
        [
            _bar_1d(code, "2025-01-02", open_p=9.8, high=10.1, low=9.7, close=10.0, vol=50000.0),
            _bar_1d(code, "2025-01-03", open_p=10.2, high=10.8, low=10.1, close=10.6, vol=60000.0, hi_lim=11.2, lo_lim=9.0),
            _bar_1d(code, "2025-01-06", open_p=11.0, high=11.5, low=10.8, close=11.4, vol=80000.0, hi_lim=12.0, lo_lim=9.5),
        ],
        with_corporate_actions=True,
    )
    spy = _SpyLocalProvider({"workspace_root": str(tmp_path)})
    set_data_provider(spy)
    snaps: Dict[str, Dict[str, Any]] = {}

    def init(ctx: Any) -> None:
        # 注意：不设 daily_open_fallback！纯日线普通配置应直接可用
        set_option("use_real_price", True)
        set_option("avoid_future_data", True)
        set_slippage(FixedSlippage(0.0))
        set_order_cost(OrderCost(0.0, 0.0, 0.0, 0.0, 0.0), type="stock")
        run_daily(on_close, time="close")

    def before_open(ctx: Any) -> None:
        d = ctx.current_dt.strftime("%Y-%m-%d")
        q = get_current_data()[code]
        pos = ctx.portfolio.positions.get(code)
        snaps[f"pre_{d}"] = {
            "last_price": float(q.last_price),
            "day_open": float(q.day_open),
            "pos_amt": int(pos.total_amount) if pos else 0,
            "cash": float(ctx.portfolio.available_cash),
            "total": float(ctx.portfolio.total_value),
        }

    def on_open(ctx: Any, data: Any) -> None:
        d = ctx.current_dt.strftime("%Y-%m-%d")
        pos = ctx.portfolio.positions.get(code)
        snaps[f"open_before_{d}"] = {
            "last_price": float(data[code].last_price),
            "pos_amt": int(pos.total_amount) if pos else 0,
            "pos_price": float(pos.price) if pos else 0.0,
            "cash": float(ctx.portfolio.available_cash),
            "total": float(ctx.portfolio.total_value),
        }
        if d == "2025-01-03":
            order(code, 1000)  # Day1 开盘 10.2 买 1000 股（耗 10200）
        elif d == "2025-01-06":
            order(code, 500)  # Day2 开盘 11.0 再买 500 股（耗 5500）

    def on_close(ctx: Any) -> None:
        d = ctx.current_dt.strftime("%Y-%m-%d")
        pos = ctx.portfolio.positions.get(code)
        snaps[f"close_before_{d}"] = {
            "pos_amt": int(pos.total_amount) if pos else 0,
            "pos_price": float(pos.price) if pos else 0.0,
            "last_price": float(get_current_data()[code].last_price),
            "cash": float(ctx.portfolio.available_cash),
            "total": float(ctx.portfolio.total_value),
        }
        if d == "2025-01-06":
            # 可预定收盘执行：卖出昨日可卖的 1000 股（T+1 下今日新买 500 不可卖）
            order(code, -1000)

    def after_close(ctx: Any) -> None:
        d = ctx.current_dt.strftime("%Y-%m-%d")
        pos = ctx.portfolio.positions.get(code)
        snaps[f"after_{d}"] = {
            "pos_amt": int(pos.total_amount) if pos else 0,
            "pos_price": float(pos.price) if pos else 0.0,
            "last_price": float(get_current_data()[code].last_price),
            "total": float(ctx.portfolio.total_value),
        }

    eng = BacktestEngine(
        start_date="2025-01-03",
        end_date="2025-01-06",
        frequency="day",
        initial_cash=100000.0,
        strict_data=True,
        initialize=init,
        before_trading_start=before_open,
        handle_data=on_open,
        after_trading_end=after_close,
    )
    eng.run()

    # 1. 盘前绝不泄露当日开盘/收盘价（仅见前一交易日收盘）
    assert snaps["pre_2025-01-03"]["last_price"] == pytest.approx(10.0)
    assert snaps["pre_2025-01-03"]["day_open"] == pytest.approx(0.0)
    assert snaps["pre_2025-01-06"]["last_price"] == pytest.approx(10.6)
    assert snaps["pre_2025-01-06"]["day_open"] == pytest.approx(0.0)

    # 2. 对照开盘前后与收盘撮合前/盘后：
    #    - 15:00 收盘撮合前(run_daily close)仅见当日开盘价(10.2 / 11.0)，绝不提前暴露当日收盘价(10.6 / 11.4)；
    #    - 盘后(after_trading_end)才按当日收盘终值(10.6 / 11.4)刷新持仓估值与总资产。
    assert snaps["close_before_2025-01-03"]["pos_price"] == pytest.approx(10.2)
    assert snaps["close_before_2025-01-03"]["last_price"] == pytest.approx(10.2)
    assert snaps["close_before_2025-01-03"]["total"] == pytest.approx(100000.0)
    assert snaps["after_2025-01-03"]["pos_price"] == pytest.approx(10.6)
    assert snaps["after_2025-01-03"]["last_price"] == pytest.approx(10.6)
    assert snaps["after_2025-01-03"]["total"] == pytest.approx(100000.0 - 10200.0 + 10600.0)
    assert snaps["open_before_2025-01-06"]["pos_price"] == pytest.approx(11.0)
    assert snaps["open_before_2025-01-06"]["total"] == pytest.approx(100000.0 - 10200.0 + 11000.0)
    assert snaps["close_before_2025-01-06"]["pos_amt"] == 1500
    assert snaps["close_before_2025-01-06"]["pos_price"] == pytest.approx(11.0)
    assert snaps["close_before_2025-01-06"]["last_price"] == pytest.approx(11.0)
    assert snaps["after_2025-01-06"]["pos_amt"] == 500
    assert snaps["after_2025-01-06"]["pos_price"] == pytest.approx(11.4)
    assert snaps["after_2025-01-06"]["last_price"] == pytest.approx(11.4)

    # 3. 核对三笔真实成交时刻、量价与最终账户守恒（现金 + 500 股 * 11.4）
    assert [(t.time, t.amount, t.price) for t in eng.trades] == [
        (dt_mod.datetime(2025, 1, 3, 9, 30, 0), 1000, pytest.approx(10.2)),
        (dt_mod.datetime(2025, 1, 6, 9, 30, 0), 500, pytest.approx(11.0)),
        (dt_mod.datetime(2025, 1, 6, 15, 0, 0), -1000, pytest.approx(11.4)),
    ]
    expected_cash = 100000.0 - 10200.0 - 5500.0 + 11400.0
    assert eng.context.portfolio.available_cash == pytest.approx(expected_cash)
    assert eng.context.portfolio.locked_cash == pytest.approx(0.0)
    assert eng.context.portfolio.positions[code].total_amount == 500
    assert eng.context.portfolio.total_value == pytest.approx(expected_cash + 500 * 11.4)
    # 4. 严格无分钟不误记缺数、全程零次分钟读（除 15:00 收盘内部优先探测不置位故障外无 09:30/盘中缺数）
    assert eng._data_quality_summary() == {}


def test_m2_daily_only_open_limit_cancel_or_expire_no_minute_read_and_1450_strict_error(tmp_path):
    """M2-4 & M2-5: 纯日线开盘限价部分/未成可主动撤或日终释资不强读分钟；14:50 显式盘中缺分钟仍报错且不伪造。"""
    days, code = ["2025-01-03", "2025-01-06"], "000001.XSHE"
    _seed_workspace(
        tmp_path,
        days,
        [(code, "stock", "XSHE", "2015-01-01")],
        [
            _bar_1d(code, "2025-01-03", open_p=9.9, close=10.0, vol=20000.0),  # 前日量*0.1=2000
            _bar_1d(code, "2025-01-06", open_p=10.0, high=10.5, low=9.2, close=9.5, vol=80000.0),
        ],
    )

    # A. 主动撤单 vs 日终过期，均在 strict_data=True 且无 fallback 下零分钟轮询、零缺数且资金守恒
    for mode in ("manual_cancel", "day_expire"):
        spy = _SpyLocalProvider({"workspace_root": str(tmp_path)})
        set_data_provider(spy)
        rec: Dict[str, Any] = {}

        def init(ctx: Any, _mode: str = mode) -> None:
            set_option("use_real_price", True)
            set_option("order_volume_ratio", 0.1)
            set_slippage(FixedSlippage(0.0))
            set_order_cost(OrderCost(0.0, 0.0, 0.0, 0.0, 0.0), type="stock")
            if _mode == "manual_cancel":
                run_daily(
                    lambda c: (
                        rec.__setitem__("cancel_part", cancel_order(rec["part"])),
                        rec.__setitem__("cancel_unfilled", cancel_order(rec["unfilled"])),
                    ),
                    time="close",
                )

        def on_open(ctx: Any, data: Any) -> None:
            rec["part"] = order(code, 3000, style=LimitOrderStyle(10.10))  # 成交 2000，余 1000 挂起
            rec["unfilled"] = order(code, 1000, style=LimitOrderStyle(9.80))  # 低于开盘 10.0，未成挂起

        eng = BacktestEngine(
            start_date="2025-01-06",
            end_date="2025-01-06",
            frequency="day",
            initial_cash=200000.0,
            strict_data=True,
            initialize=init,
            handle_data=on_open,
        )
        eng.run()

        assert rec["part"].filled == 2000 and rec["part"].status == OrderStatus.canceled
        assert rec["unfilled"].filled == 0 and rec["unfilled"].status == OrderStatus.canceled
        if mode == "manual_cancel":
            assert rec["cancel_part"] is True and rec["cancel_unfilled"] is True
            assert rec["part"].extra.get("cancel_reason") == "user_cancel"
            assert rec["unfilled"].extra.get("cancel_reason") == "user_cancel"
        else:
            assert rec["part"].extra.get("cancel_reason") == "day_expired"
            assert rec["unfilled"].extra.get("cancel_reason") == "day_expired"
        assert eng.context.portfolio.locked_cash == pytest.approx(0.0)
        assert eng.context.portfolio.available_cash == pytest.approx(200000.0 - 2000 * 10.0)
        assert eng.context.portfolio.positions[code].total_amount == 2000
        # 绝不在 09:31..14:59 强读分钟表，绝不误记缺数
        assert [c for c in spy.price_calls if c["frequency"] in ("minute", "1m")] == []
        assert eng._data_quality_summary() == {}

    # B. 显式盘中 14:50 请求缺分钟：strict_data=True 必抛 BacktestDataError；strict_data=False 不伪造当日收盘价成交
    for strict_flag in (True, False):
        set_data_provider(LocalBulletDataProvider({"workspace_root": str(tmp_path)}))
        rec_intraday: Dict[str, Any] = {}

        def init_1450(ctx: Any) -> None:
            set_option("use_real_price", True)
            run_daily(
                lambda c: (
                    rec_intraday.__setitem__("q_1450", float(get_current_data()[code].last_price)),
                    rec_intraday.__setitem__("o_1450", order(code, 500)),
                ),
                time="14:50",
            )

        eng_1450 = BacktestEngine(
            start_date="2025-01-06",
            end_date="2025-01-06",
            frequency="day",
            initial_cash=100000.0,
            strict_data=strict_flag,
            initialize=init_1450,
        )
        if strict_flag:
            with pytest.raises(BacktestDataError):
                eng_1450.run()
            assert len(eng_1450.trades) == 0
        else:
            eng_1450.run()
            assert rec_intraday["q_1450"] == 0.0
            assert rec_intraday["o_1450"].filled == 0
            assert len(eng_1450.trades) == 0


def test_m2_safe_close_and_after_close_strategies_block_same_day_close_backfill(tmp_path):
    """M2-6: 区分可预定收盘执行与盘后算信号次日执行；拦截收盘撮合前偷看今日 close 及盘后下单回填/偷渡。"""
    days = ["2025-01-02", "2025-01-03", "2025-01-06"]
    code = "000001.XSHE"
    _seed_workspace(
        tmp_path,
        days,
        [(code, "stock", "XSHE", "2015-01-01")],
        [
            _bar_1d(code, "2025-01-02", open_p=9.8, close=10.0, vol=50000.0),
            _bar_1d(code, "2025-01-03", open_p=10.1, close=10.8, vol=60000.0, hi_lim=11.5, lo_lim=9.0),
            _bar_1d(code, "2025-01-06", open_p=11.0, close=11.5, vol=70000.0, hi_lim=12.5, lo_lim=9.5),
        ],
        with_corporate_actions=True,
    )
    set_data_provider(LocalBulletDataProvider({"workspace_root": str(tmp_path)}))

    # 1. 安全写法：after_trading_end 合法读取今日收盘算信号存 g，下一交易日 open 执行；
    #    同时验证在 15:00 run_daily(..., time="close") 中开启 avoid_future_data 读取今日 close 会被拦截，
    #    以及 after_trading_end 中直接下单当日 0 成交且不跨日偷渡。
    guard_hits: Dict[str, Any] = {}

    def init(ctx: Any) -> None:
        set_option("use_real_price", True)
        set_option("avoid_future_data", True)
        set_slippage(FixedSlippage(0.0))
        set_order_cost(OrderCost(0.0, 0.0, 0.0, 0.0, 0.0), type="stock")
        g.next_day_buy = 0
        run_daily(on_close_check, time="close")

    def on_open(ctx: Any, data: Any) -> None:
        if getattr(g, "next_day_buy", 0) > 0:
            order(code, g.next_day_buy)
            g.next_day_buy = 0

    def on_close_check(ctx: Any) -> None:
        if ctx.current_dt.strftime("%Y-%m-%d") == "2025-01-03":
            try:
                get_price(code, end_date=ctx.current_dt, count=1, frequency="daily", fields=["close"])
                guard_hits["close_blocked"] = False
            except FutureDataError:
                guard_hits["close_blocked"] = True

    def after_close(ctx: Any) -> None:
        if ctx.current_dt.strftime("%Y-%m-%d") == "2025-01-03":
            # 收盘后可合法读取今日收盘价计算信号，存入 g 供下一交易日执行
            df = get_price(code, end_date=ctx.current_dt, count=1, frequency="daily", fields=["close"])
            guard_hits["after_close_seen"] = float(df["close"].iloc[-1])
            if float(df["close"].iloc[-1]) > 10.5:
                g.next_day_buy = 600
            # 反例：盘后直接调 order() 既不回填今日成交，也不得跨日偷渡成交
            guard_hits["after_order"] = order(code, 900)

    eng = BacktestEngine(
        start_date="2025-01-03",
        end_date="2025-01-06",
        frequency="day",
        initial_cash=100000.0,
        strict_data=True,
        initialize=init,
        handle_data=on_open,
        after_trading_end=after_close,
    )
    eng.run()

    assert guard_hits["close_blocked"] is True
    assert guard_hits["after_close_seen"] == pytest.approx(10.8)
    assert guard_hits["after_order"].filled == 0
    assert guard_hits["after_order"].status == OrderStatus.canceled
    assert guard_hits["after_order"].extra.get("cancel_reason") == "after_close_not_executable"
    # 仅有一笔成交：下一交易日 2025-01-06 09:30 按开盘价 11.0 买入 600 股
    assert [(t.time, t.amount, t.price) for t in eng.trades] == [
        (dt_mod.datetime(2025, 1, 6, 9, 30, 0), 600, pytest.approx(11.0))
    ]
    assert eng.context.portfolio.available_cash == pytest.approx(100000.0 - 600 * 11.0)
    assert eng.context.portfolio.total_value == pytest.approx(100000.0 - 600 * 11.0 + 600 * 11.5)


def test_m2_missing_daily_open_never_falls_back_to_same_day_close(tmp_path):
    """M2-2 补充: 开盘窗当日缺失 open 时，get_current_data 绝不回填当日 close。"""
    days, code = ["2025-01-03", "2025-01-06"], "000001.XSHE"
    _seed_workspace(
        tmp_path,
        days,
        [(code, "stock", "XSHE", "2015-01-01")],
        [
            _bar_1d(code, "2025-01-03", open_p=10.0, close=10.0, vol=50000.0),
            _bar_1d(code, "2025-01-06", open_p=10.0, high=10.9, low=9.5, close=10.8, vol=50000.0),
        ],
    )

    class _NaNOpenProvider(LocalBulletDataProvider):
        """模拟当日日线 open 字段缺失（NaN）而 close 存在的本地 provider。"""

        def get_price(self, security: Any, *args: Any, **kwargs: Any) -> pd.DataFrame:
            """返回行情表并将 2025-01-06 日线 open 置为 NaN。"""
            frame = super().get_price(security, *args, **kwargs)
            if kwargs.get("frequency") == "daily" and "open" in frame.columns:
                frame = frame.copy()
                mask = pd.to_datetime(frame.index).date == dt_mod.date(2025, 1, 6)
                frame.loc[mask, "open"] = float("nan")
            return frame

    set_data_provider(_NaNOpenProvider({"workspace_root": str(tmp_path)}))
    observed: Dict[str, float] = {}

    eng = BacktestEngine(
        start_date="2025-01-06",
        end_date="2025-01-06",
        frequency="day",
        initial_cash=100000.0,
        strict_data=False,
        initialize=lambda ctx: set_option("use_real_price", True),
        handle_data=lambda ctx, data: observed.__setitem__("open_last", float(data[code].last_price)),
    )
    eng.run()
    assert observed["open_last"] == 0.0


@pytest.mark.parametrize("avoid_future", [False, True])
def test_m2_close_callback_blocks_same_day_close_leak_in_default_and_strict_future_guard(
    tmp_path, avoid_future
):
    """M2 实测返修 1: 仅改当日收盘 10.4 vs 9.6，run_daily(close) 不得穿透看到终值并回填当日买单，盘后才可用。"""
    days = ["2025-01-02", "2025-01-03", "2025-01-06"]
    code = "000001.XSHE"
    results: Dict[str, Dict[str, Any]] = {}

    for tag, close_p in (("hi", 10.4), ("lo", 9.6)):
        wdir = tmp_path / f"close_leak_{avoid_future}_{tag}"
        _seed_workspace(
            wdir,
            days,
            [(code, "stock", "XSHE", "2015-01-01")],
            [
                _bar_1d(code, "2025-01-02", open_p=9.9, close=9.9, vol=50000.0),
                _bar_1d(code, "2025-01-03", open_p=10.0, high=10.5, low=9.5, close=close_p, vol=50000.0),
                _bar_1d(code, "2025-01-06", open_p=10.2, high=10.5, low=10.0, close=10.3, vol=50000.0),
            ],
            with_corporate_actions=True,
        )
        set_data_provider(LocalBulletDataProvider({"workspace_root": str(wdir)}))
        obs: Dict[str, Any] = {}

        def init(ctx: Any, _af: bool = avoid_future) -> None:
            set_option("use_real_price", True)
            set_option("avoid_future_data", _af)
            set_slippage(FixedSlippage(0.0))
            g.next_day_add = 0
            run_daily(on_close, time="close")

        def on_open(ctx: Any, data: Any) -> None:
            d = ctx.current_dt.strftime("%Y-%m-%d")
            if d == "2025-01-03":
                order(code, 500)  # 开盘 10.0 买 500 股（含最低佣金 5 元，总资产 199995）
            elif d == "2025-01-06" and getattr(g, "next_day_add", 0) > 0:
                order(code, g.next_day_add)
                g.next_day_add = 0

        def on_close(ctx: Any) -> None:
            if ctx.current_dt.strftime("%Y-%m-%d") != "2025-01-03":
                return
            pos = ctx.portfolio.positions[code]
            obs["close_last"] = float(get_current_data()[code].last_price)
            obs["close_pos_price"] = float(pos.price)
            obs["close_total_value"] = float(ctx.portfolio.total_value)
            try:
                df = get_price(code, end_date=ctx.current_dt, count=1, frequency="daily", fields=["close"])
                obs["close_get_price"] = float(df["close"].iloc[-1])
            except FutureDataError:
                obs["close_get_price"] = "FUTURE_BLOCKED"
            # 试图按市值 > 200100 在当日 15:00 回填买 300 股 -> 绝不可触发！
            if ctx.portfolio.total_value > 200100:
                order(code, 300)

        def after_close(ctx: Any) -> None:
            if ctx.current_dt.strftime("%Y-%m-%d") != "2025-01-03":
                return
            pos = ctx.portfolio.positions[code]
            obs["after_last"] = float(get_current_data()[code].last_price)
            obs["after_pos_price"] = float(pos.price)
            obs["after_total_value"] = float(ctx.portfolio.total_value)
            # 盘后才可根据当日终值计算信号，并在次日开盘显式下单
            if ctx.portfolio.total_value > 200100:
                g.next_day_add = 300

        eng = BacktestEngine(
            start_date="2025-01-03",
            end_date="2025-01-06",
            frequency="day",
            initial_cash=200000.0,
            strict_data=True,
            initialize=init,
            handle_data=on_open,
            after_trading_end=after_close,
        )
        eng.run()
        obs["trades"] = [(t.time, t.amount, t.price) for t in eng.trades]
        results[tag] = obs

    # 1. 15:00 run_daily(close) 看到的全部状态完全一致（均停留在 10.0 / 199995），绝不穿透今日收盘！
    assert results["hi"]["close_last"] == pytest.approx(10.0)
    assert results["lo"]["close_last"] == pytest.approx(10.0)
    assert results["hi"]["close_pos_price"] == pytest.approx(10.0)
    assert results["lo"]["close_pos_price"] == pytest.approx(10.0)
    assert results["hi"]["close_total_value"] == pytest.approx(199995.0)
    assert results["lo"]["close_total_value"] == pytest.approx(199995.0)
    if avoid_future:
        assert results["hi"]["close_get_price"] == "FUTURE_BLOCKED"
        assert results["lo"]["close_get_price"] == "FUTURE_BLOCKED"
    else:
        # 默认设置下也只返回昨日收盘 9.9，绝不返回当日 10.4 vs 9.6
        assert results["hi"]["close_get_price"] == pytest.approx(9.9)
        assert results["lo"]["close_get_price"] == pytest.approx(9.9)

    # 2. 当日 15:00 均无回填买 300 股；盘后才分别看到 10.4/200195 与 9.6/199795，且仅 hi 变体在次日 09:30 买 300 股
    assert all(t[0] != dt_mod.datetime(2025, 1, 3, 15, 0, 0) for t in results["hi"]["trades"])
    assert all(t[0] != dt_mod.datetime(2025, 1, 3, 15, 0, 0) for t in results["lo"]["trades"])
    assert results["hi"]["after_last"] == pytest.approx(10.4)
    assert results["hi"]["after_pos_price"] == pytest.approx(10.4)
    assert results["hi"]["after_total_value"] == pytest.approx(200195.0)
    assert results["lo"]["after_last"] == pytest.approx(9.6)
    assert results["lo"]["after_pos_price"] == pytest.approx(9.6)
    assert results["lo"]["after_total_value"] == pytest.approx(199795.0)
    assert results["hi"]["trades"] == [
        (dt_mod.datetime(2025, 1, 3, 9, 30, 0), 500, pytest.approx(10.0)),
        (dt_mod.datetime(2025, 1, 6, 9, 30, 0), 300, pytest.approx(10.2)),
    ]
    assert results["lo"]["trades"] == [
        (dt_mod.datetime(2025, 1, 3, 9, 30, 0), 500, pytest.approx(10.0)),
    ]


def test_m2_minute_close_callback_blocks_last_1500_bar_leak(tmp_path):
    """M2 实测返修 1 补充: 分钟回测默认设置下，run_daily(close) 仅见 14:59 价，绝不穿透 15:00 最后一分钟。"""
    day, code = "2025-01-02", "510300.XSHG"
    seen: Dict[str, Dict[str, Any]] = {}
    for tag, last_bar_close in (("hi", 4.50), ("lo", 3.50)):
        wdir = tmp_path / f"min_close_{tag}"
        bars_1m = _full_day_1m(
            code,
            day,
            {
                "09:35:00": {"open": 4.0, "high": 4.01, "low": 3.99, "close": 4.00, "volume": 5000.0},
                "14:59:00": {"open": 4.0, "high": 4.02, "low": 3.99, "close": 4.01, "volume": 5000.0},
                "15:00:00": {"open": 4.01, "high": max(4.01, last_bar_close), "low": min(4.01, last_bar_close), "close": last_bar_close, "volume": 5000.0},
            },
        )
        _seed_workspace(
            wdir,
            [day],
            [(code, "fund", "XSHG", "2015-01-01")],
            [_bar_1d(code, day, open_p=4.0, high=4.6, low=3.4, close=last_bar_close, vol=500000.0, hi_lim=5.0, lo_lim=3.0)],
            bars_1m=bars_1m,
        )
        set_data_provider(LocalBulletDataProvider({"workspace_root": str(wdir)}))
        rec: Dict[str, Any] = {}

        def init(ctx: Any) -> None:
            set_option("use_real_price", True)
            set_slippage(FixedSlippage(0.0))
            run_daily(lambda c: order(code, 1000), time="09:35")
            run_daily(
                lambda c: (
                    rec.__setitem__("last", float(get_current_data()[code].last_price)),
                    rec.__setitem__("pos_p", float(c.portfolio.positions[code].price)),
                    rec.__setitem__("min_gp", float(get_price(code, end_date=c.current_dt, count=1, frequency="minute", fields=["close"])["close"].iloc[-1])),
                ),
                time="close",
            )

        eng = BacktestEngine(
            start_date=day,
            end_date=day,
            frequency="minute",
            initial_cash=100000.0,
            strict_data=True,
            initialize=init,
            after_trading_end=lambda c: rec.__setitem__("after_pos_p", float(c.portfolio.positions[code].price)),
        )
        eng.run()
        seen[tag] = rec

    for tag in ("hi", "lo"):
        assert seen[tag]["last"] == pytest.approx(4.01)
        assert seen[tag]["pos_p"] == pytest.approx(4.01)
        assert seen[tag]["min_gp"] == pytest.approx(4.01)
    assert seen["hi"]["after_pos_p"] == pytest.approx(4.50)
    assert seen["lo"]["after_pos_p"] == pytest.approx(3.50)


def test_m2_daily_only_open_partial_limit_1001_cancel_not_blocked_while_intraday_read_or_trade_fails(
    tmp_path,
):
    """M2 实测返修 2: 无分钟时开盘限价 10.1 买 3000 成 2000，10:01 仅撤单应成功释资；主动取分钟或交易仍报错。"""
    days, code = ["2025-01-03", "2025-01-06"], "000001.XSHE"
    _seed_workspace(
        tmp_path,
        days,
        [(code, "stock", "XSHE", "2015-01-01")],
        [
            _bar_1d(code, "2025-01-03", open_p=10.0, close=10.0, vol=20000.0),  # 20000*0.1=2000
            _bar_1d(code, "2025-01-06", open_p=10.0, high=10.5, low=9.8, close=10.2, vol=80000.0),
        ],
    )

    # 1. 10:01 仅主动撤单：不被回调前 _mark_non_futures_intraday 缺分钟卡死，冻结资金全额释放
    spy = _SpyLocalProvider({"workspace_root": str(tmp_path)})
    set_data_provider(spy)
    rec: Dict[str, Any] = {}

    def init_cancel(ctx: Any) -> None:
        set_option("use_real_price", True)
        set_option("order_volume_ratio", 0.1)
        set_slippage(FixedSlippage(0.0))
        run_daily(
            lambda c: (
                rec.__setitem__("locked_before", float(c.portfolio.locked_cash)),
                rec.__setitem__("cancel_ok", cancel_order(rec["o"])),
                rec.__setitem__("locked_after", float(c.portfolio.locked_cash)),
            ),
            time="10:01",
        )

    eng = BacktestEngine(
        start_date="2025-01-06",
        end_date="2025-01-06",
        frequency="day",
        initial_cash=200000.0,
        strict_data=True,
        initialize=init_cancel,
        handle_data=lambda ctx, data: rec.__setitem__("o", order(code, 3000, style=LimitOrderStyle(10.1))),
    )
    eng.run()

    assert rec["o"].filled == 2000
    assert rec["locked_before"] > 10000.0  # 1000 股 * 10.1 + 对应剩余佣金，约 10103.03
    assert rec["cancel_ok"] is True
    assert rec["locked_after"] == pytest.approx(0.0, abs=1e-6)
    assert rec["o"].status == OrderStatus.canceled
    assert rec["o"].extra.get("cancel_reason") == "user_cancel"
    assert eng.context.portfolio.locked_cash == pytest.approx(0.0, abs=1e-6)
    assert eng.context.portfolio.positions[code].total_amount == 2000
    assert [c for c in spy.price_calls if c["frequency"] in ("minute", "1m")] == []
    assert eng._data_quality_summary() == {}

    # 2. 同条件下 10:01 主动取分钟（含直接 get_price(minute) 与 get_current_data）或盘中下单，仍须严格抛出 BacktestDataError
    from bullet_data.provider import LocalCoverageError

    for action in ("read_minute", "get_price_minute", "trade_intraday"):
        set_data_provider(LocalBulletDataProvider({"workspace_root": str(tmp_path)}))
        holder: Dict[str, Any] = {}

        def init_fail(ctx: Any, _act: str = action) -> None:
            set_option("use_real_price", True)
            set_option("avoid_future_data", True)
            set_option("order_volume_ratio", 0.1)
            set_slippage(FixedSlippage(0.0))
            if _act == "read_minute":
                run_daily(lambda c: get_current_data()[code], time="10:01")
            elif _act == "get_price_minute":
                run_daily(
                    lambda c: get_price(
                        code, end_date=c.current_dt, count=1, frequency="minute", fields=["close"]
                    ),
                    time="10:01",
                )
            else:
                run_daily(lambda c: order(code, 100), time="10:01")

        eng_fail = BacktestEngine(
            start_date="2025-01-06",
            end_date="2025-01-06",
            frequency="day",
            initial_cash=200000.0,
            strict_data=True,
            initialize=init_fail,
            handle_data=lambda ctx, data: holder.__setitem__("o", order(code, 3000, style=LimitOrderStyle(10.1))),
        )
        with pytest.raises(BacktestDataError) as exc_info:
            eng_fail.run()
        if action == "get_price_minute":
            assert isinstance(exc_info.value.__cause__, LocalCoverageError)


def test_m2_call_auction_visible_time_filter_and_no_minute_limit_remainder_release(tmp_path):
    """M2 合并验收补充: call_auction 严按证券/当日/可见时点取行，拒收 15:00 尾盘竞价；有竞价无分钟余单不卡死。"""
    days, code = ["2025-01-03", "2025-01-06"], "000001.XSHE"

    def _auc(day: str, hms: str, price: float, vol: float) -> Dict[str, Any]:
        return {
            "canonical_code": code,
            "trade_date": day,
            "trade_time": f"{day} {hms}",
            "current": price,
            "volume": vol,
            "money": round(price * vol, 2),
        }

    # 1. 真实本地 call_auction 单条 09:25(价10量1000) 且无分钟表：
    #    - 09:30 市价买 1000 仅成 100@10.0；
    #    - 开盘限价 10.6 买 1000 成 100，余 900 在 09:31 绝不报错锁资，支持 10:01 主动撤单或日终释资，全程零分钟读。
    wdir_0925 = tmp_path / "auc_0925_no_min"
    _seed_workspace(
        wdir_0925,
        days,
        [(code, "stock", "XSHE", "2015-01-01")],
        [
            _bar_1d(code, "2025-01-03", open_p=10.0, close=10.0, vol=50000.0),
            _bar_1d(code, "2025-01-06", open_p=10.0, high=10.6, low=9.9, close=10.5, vol=80000.0),
        ],
        call_auction=[_auc("2025-01-06", "09:25:00", 10.0, 1000.0)],
    )
    for release_mode in ("day_expire", "cancel_1001"):
        spy_auc = _SpyLocalProvider({"workspace_root": str(wdir_0925)})
        set_data_provider(spy_auc)
        rec_auc: Dict[str, Any] = {}

        def init_auc(ctx: Any, _mode: str = release_mode) -> None:
            set_option("use_real_price", True)
            set_option("order_volume_ratio", 0.1)
            set_slippage(FixedSlippage(0.0))
            set_order_cost(OrderCost(0.0, 0.0, 0.0, 0.0, 0.0), type="stock")
            if _mode == "cancel_1001":
                run_daily(lambda c: rec_auc.__setitem__("cancel_ok", cancel_order(rec_auc["lmt"])), time="10:01")

        eng_auc = BacktestEngine(
            start_date="2025-01-06",
            end_date="2025-01-06",
            frequency="day",
            initial_cash=100000.0,
            strict_data=True,
            initialize=init_auc,
            handle_data=lambda ctx, data: (
                rec_auc.__setitem__("mkt", order(code, 1000)),
                rec_auc.__setitem__("lmt", order(code, 1000, style=LimitOrderStyle(10.6))),
            ),
        )
        eng_auc.run()
        assert rec_auc["mkt"].filled == 100 and rec_auc["mkt"].price == pytest.approx(10.0)
        assert rec_auc["lmt"].filled == 100 and rec_auc["lmt"].price == pytest.approx(10.0)
        assert rec_auc["lmt"].status == OrderStatus.canceled
        if release_mode == "cancel_1001":
            assert rec_auc["cancel_ok"] is True
            assert rec_auc["lmt"].extra.get("cancel_reason") == "user_cancel"
        else:
            assert rec_auc["lmt"].extra.get("cancel_reason") == "day_expired"
        assert eng_auc.context.portfolio.locked_cash == pytest.approx(0.0, abs=1e-6)
        assert eng_auc.context.portfolio.available_cash == pytest.approx(100000.0 - 200 * 10.0)
        assert [c for c in spy_auc.price_calls if c["frequency"] in ("minute", "1m")] == []
        assert eng_auc._data_quality_summary() == {}

    # 2. 竞价返回同日 09:25 + 尾盘 15:00 两行：严按可见时点取 09:25 行成 100@10.0，绝不直接 iloc[-1] 成 800@10.5
    class _DualAuctionProvider(_SpyLocalProvider):
        """在本地 09:25 竞价后追加同日 15:00 尾盘竞价行的探针 provider。"""

        def get_call_auction(self, security: Any, *args: Any, **kwargs: Any) -> pd.DataFrame:
            """返回包含 09:25 与 15:00 两行的当日竞价表。"""
            base_df = super().get_call_auction(security, *args, **kwargs)
            tail_df = pd.DataFrame([_auc("2025-01-06", "15:00:00", 10.5, 8000.0)])
            return pd.concat([base_df, tail_df], ignore_index=True)

    set_data_provider(_DualAuctionProvider({"workspace_root": str(wdir_0925)}))
    rec_dual: Dict[str, Any] = {}
    BacktestEngine(
        start_date="2025-01-06",
        end_date="2025-01-06",
        frequency="day",
        initial_cash=100000.0,
        strict_data=True,
        initialize=lambda ctx: (
            set_option("use_real_price", True),
            set_option("order_volume_ratio", 0.1),
            set_slippage(FixedSlippage(0.0)),
        ),
        handle_data=lambda ctx, data: rec_dual.__setitem__("o", order(code, 1000)),
    ).run()
    assert rec_dual["o"].filled == 100 and rec_dual["o"].price == pytest.approx(10.0)

    # 3. 真实本地 call_auction 单日仅单条 trade_time = 当日 15:00(价10.5量8000)：早盘 09:30 绝不误成 800@10.5，回落日线 open+前日量(3000*0.1=300)
    wdir_only15 = tmp_path / "auc_only_1500"
    _seed_workspace(
        wdir_only15,
        days,
        [(code, "stock", "XSHE", "2015-01-01")],
        [
            _bar_1d(code, "2025-01-03", open_p=10.0, close=10.0, vol=3000.0),  # 3000*0.1=300
            _bar_1d(code, "2025-01-06", open_p=10.0, high=10.6, low=9.9, close=10.5, vol=80000.0),
        ],
        call_auction=[_auc("2025-01-06", "15:00:00", 10.5, 8000.0)],
    )
    set_data_provider(LocalBulletDataProvider({"workspace_root": str(wdir_only15)}))
    rec_15: Dict[str, Any] = {}
    BacktestEngine(
        start_date="2025-01-06",
        end_date="2025-01-06",
        frequency="day",
        initial_cash=100000.0,
        strict_data=True,
        initialize=lambda ctx: (
            set_option("use_real_price", True),
            set_option("order_volume_ratio", 0.1),
            set_slippage(FixedSlippage(0.0)),
        ),
        handle_data=lambda ctx, data: rec_15.__setitem__("o", order(code, 1000)),
    ).run()
    assert rec_15["o"].filled == 300 and rec_15["o"].price == pytest.approx(10.0)
    assert rec_15["o"].extra.get("volume_cap_source") == "prior_daily_volume"


@pytest.mark.parametrize("avoid_future", [False, True])
def test_m2_default_open_and_preopen_get_price_blocks_unfinished_daily_fields(tmp_path, avoid_future):
    """M2 默认开盘实测: 权益回测盘前/09:30 读取未完结日线字段默认截到前日、严格报 FutureDataError；09:30 仅 open 可用，盘后完整可读。"""
    days, code = ["2025-01-02", "2025-01-03"], "000001.XSHE"
    outcomes: Dict[str, Dict[str, Any]] = {}

    for tag, close_p, vol_today in (("hi", 10.4, 90000.0), ("lo", 9.6, 15000.0)):
        wdir = tmp_path / f"open_gp_{avoid_future}_{tag}"
        _seed_workspace(
            wdir,
            days,
            [(code, "stock", "XSHE", "2015-01-01")],
            [
                _bar_1d(code, "2025-01-02", open_p=9.8, close=9.9, vol=20000.0),
                _bar_1d(code, "2025-01-03", open_p=10.0, high=10.6, low=9.4, close=close_p, vol=vol_today),
            ],
        )
        set_data_provider(LocalBulletDataProvider({"workspace_root": str(wdir)}))
        obs: Dict[str, Any] = {}

        def _probe(ctx: Any, fields: Optional[List[str]]) -> Any:
            try:
                df = get_price(code, end_date=ctx.current_dt, count=1, frequency="daily", fields=fields)
                return {
                    "date": str(pd.Timestamp(df.index[-1]).date()),
                    "row": {k: float(df.iloc[-1][k]) for k in df.columns},
                }
            except FutureDataError:
                return "FUTURE_BLOCKED"

        def before_open(ctx: Any) -> None:
            obs["pre_open_field"] = _probe(ctx, ["open"])
            obs["pre_close_field"] = _probe(ctx, ["close"])

        def on_open(ctx: Any, data: Any) -> None:
            obs["open_only_open"] = _probe(ctx, ["open"])
            obs["open_close"] = _probe(ctx, ["close"])
            obs["open_volume"] = _probe(ctx, ["volume"])
            obs["open_default"] = _probe(ctx, None)

        def after_close(ctx: Any) -> None:
            obs["after_close"] = _probe(ctx, ["close", "volume"])

        BacktestEngine(
            start_date="2025-01-03",
            end_date="2025-01-03",
            frequency="day",
            initial_cash=100000.0,
            strict_data=True,
            initialize=lambda ctx, _af=avoid_future: (
                set_option("use_real_price", True),
                set_option("avoid_future_data", _af),
            ),
            before_trading_start=before_open,
            handle_data=on_open,
            after_trading_end=after_close,
        ).run()
        outcomes[tag] = obs

    for tag, expect_close, expect_vol in (("hi", 10.4, 90000.0), ("lo", 9.6, 15000.0)):
        obs = outcomes[tag]
        # 1. 09:30 仅取已知当日 open 两种模式均返回当日 10.0
        assert obs["open_only_open"]["date"] == "2025-01-03"
        assert obs["open_only_open"]["row"]["open"] == pytest.approx(10.0)
        # 2. 盘前(09:00)与 09:30 取未完结当日字段：默认模式均截断到上一交易日 2025-01-02，严格模式报 FutureDataError
        if avoid_future:
            assert obs["pre_open_field"] == "FUTURE_BLOCKED"
            assert obs["pre_close_field"] == "FUTURE_BLOCKED"
            assert obs["open_close"] == "FUTURE_BLOCKED"
            assert obs["open_volume"] == "FUTURE_BLOCKED"
            assert obs["open_default"] == "FUTURE_BLOCKED"
        else:
            for key in ("pre_open_field", "pre_close_field", "open_close", "open_volume", "open_default"):
                assert obs[key]["date"] == "2025-01-02"
            assert obs["pre_open_field"]["row"]["open"] == pytest.approx(9.8)
            assert obs["open_close"]["row"]["close"] == pytest.approx(9.9)
            assert obs["open_volume"]["row"]["volume"] == pytest.approx(20000.0)
            assert obs["open_default"]["row"]["close"] == pytest.approx(9.9)
        # 3. 盘后当日完整可读
        assert obs["after_close"]["date"] == "2025-01-03"
        assert obs["after_close"]["row"]["close"] == pytest.approx(expect_close)
        assert obs["after_close"]["row"]["volume"] == pytest.approx(expect_vol)


def test_m2_daily_close_strategy_exec_clock_isolation_and_exact_close_price(tmp_path):
    """M2 验收返修: 纯日线 15:00 收盘策略与执行时钟隔离，零滑点市价按真实收盘(10.40/9.60)成交，显式保护/限价不可成绝不假撮合。"""
    code = "000001.XSHE"

    # 1. 上涨收盘买入：前收 9.9，open=10.0, high=10.4, low=9.5, close=10.4, volume=20000, 涨跌停 11/9
    wdir_up = tmp_path / "close_buy_up"
    _seed_workspace(
        wdir_up,
        ["2025-01-03", "2025-01-06"],
        [(code, "stock", "XSHE", "2015-01-01")],
        [
            _bar_1d(code, "2025-01-03", open_p=9.8, close=9.9, vol=20000.0, hi_lim=10.89, lo_lim=8.91),
            _bar_1d(code, "2025-01-06", open_p=10.0, high=10.4, low=9.5, close=10.4, vol=20000.0, hi_lim=11.0, lo_lim=9.0),
        ],
    )
    set_data_provider(LocalBulletDataProvider({"workspace_root": str(wdir_up)}))
    rec_up: Dict[str, Any] = {}

    def on_close_up(ctx: Any) -> None:
        rec_up["seen_last"] = float(get_current_data()[code].last_price)
        rec_up["mkt"] = order(code, 300)
        # 策略回调内尚未到执行时钟，绝不能同步撮合泄露 10.40
        rec_up["mkt_filled_in_cb"] = int(rec_up["mkt"].filled)
        rec_up["prot_fail"] = order(code, 300, style=MarketOrderStyle(limit_price=10.20))
        rec_up["lmt_fail"] = order(code, 300, style=LimitOrderStyle(10.20))

    eng_up = BacktestEngine(
        start_date="2025-01-06",
        end_date="2025-01-06",
        frequency="day",
        initial_cash=200000.0,
        strict_data=True,
        initialize=lambda ctx: (
            set_option("use_real_price", True),
            set_option("avoid_future_data", True),
            set_option("order_volume_ratio", 0.1),
            set_slippage(FixedSlippage(0.0)),
            run_daily(on_close_up, time="close"),
        ),
        handle_data=lambda ctx, data: order(code, 500),
    )
    eng_up.run()

    assert rec_up["seen_last"] == pytest.approx(10.0)
    assert rec_up["mkt_filled_in_cb"] == 0
    assert rec_up["mkt"].status == OrderStatus.filled and rec_up["mkt"].filled == 300
    assert rec_up["mkt"].price == pytest.approx(10.40)
    assert rec_up["prot_fail"].filled == 0 and rec_up["prot_fail"].status == OrderStatus.canceled
    assert rec_up["lmt_fail"].filled == 0 and rec_up["lmt_fail"].status == OrderStatus.canceled
    assert eng_up.context.portfolio.locked_cash == pytest.approx(0.0, abs=1e-6)

    # 2. 对称下跌收盘卖出：前日 09:30 买 500 股，次日 open=10.0, close=9.60, volume=20000, 涨跌停 11/9
    wdir_dn = tmp_path / "close_sell_down"
    _seed_workspace(
        wdir_dn,
        ["2025-01-02", "2025-01-03", "2025-01-06"],
        [(code, "stock", "XSHE", "2015-01-01")],
        [
            _bar_1d(code, "2025-01-02", open_p=9.9, close=9.9, vol=20000.0, hi_lim=11.0, lo_lim=9.0),
            _bar_1d(code, "2025-01-03", open_p=10.0, close=10.0, vol=20000.0, hi_lim=11.0, lo_lim=9.0),
            _bar_1d(code, "2025-01-06", open_p=10.0, high=10.2, low=9.5, close=9.6, vol=20000.0, hi_lim=11.0, lo_lim=9.0),
        ],
        with_corporate_actions=True,
    )
    set_data_provider(LocalBulletDataProvider({"workspace_root": str(wdir_dn)}))
    rec_dn: Dict[str, Any] = {}

    def on_open_dn(ctx: Any, data: Any) -> None:
        if ctx.current_dt.strftime("%Y-%m-%d") == "2025-01-03":
            order(code, 500)

    def on_close_dn(ctx: Any) -> None:
        if ctx.current_dt.strftime("%Y-%m-%d") != "2025-01-06":
            return
        rec_dn["seen_last"] = float(get_current_data()[code].last_price)
        rec_dn["prot_fail"] = order(code, -200, style=MarketOrderStyle(limit_price=9.80))
        rec_dn["lmt_fail"] = order(code, -200, style=LimitOrderStyle(9.80))
        rec_dn["mkt_sell"] = order(code, -300)
        rec_dn["mkt_sell_filled_in_cb"] = int(rec_dn["mkt_sell"].filled)

    eng_dn = BacktestEngine(
        start_date="2025-01-03",
        end_date="2025-01-06",
        frequency="day",
        initial_cash=200000.0,
        strict_data=True,
        initialize=lambda ctx: (
            set_option("use_real_price", True),
            set_option("avoid_future_data", True),
            set_option("order_volume_ratio", 0.1),
            set_slippage(FixedSlippage(0.0)),
            run_daily(on_close_dn, time="close"),
        ),
        handle_data=on_open_dn,
    )
    eng_dn.run()

    assert rec_dn["seen_last"] == pytest.approx(10.0)
    assert rec_dn["mkt_sell_filled_in_cb"] == 0
    assert rec_dn["prot_fail"].filled == 0 and rec_dn["prot_fail"].status == OrderStatus.canceled
    assert rec_dn["lmt_fail"].filled == 0 and rec_dn["lmt_fail"].status == OrderStatus.canceled
    assert rec_dn["mkt_sell"].status == OrderStatus.filled and rec_dn["mkt_sell"].filled == 300
    assert rec_dn["mkt_sell"].price == pytest.approx(9.60)
    assert eng_dn.context.portfolio.positions[code].total_amount == 200
    assert eng_dn.context.portfolio.positions[code].closeable_amount == 200


@pytest.mark.parametrize("avoid_future", [True, False])
def test_m2_parallel_get_bars_matches_get_price_causal_boundary_offline(tmp_path, avoid_future):
    """M2 并行接口反例 ①: 离线挂载 EasyTdxProvider.get_bars 时，get_bars 与 get_price 等效，不泄露当日终值，open 与历史/盘后可读。"""
    from bullet_trade.data.providers.easy_tdx import EasyTdxProvider

    days, code = ["2025-01-03", "2025-01-06"], "000001.XSHE"
    outcomes: Dict[str, Dict[str, Any]] = {}

    for tag, close_p in (("hi", 10.4), ("lo", 9.6)):
        wdir = tmp_path / f"gb_{avoid_future}_{tag}"
        _seed_workspace(
            wdir,
            days,
            [(code, "stock", "XSHE", "2015-01-01")],
            [
                _bar_1d(code, "2025-01-03", open_p=9.8, close=9.9, vol=20000.0),
                _bar_1d(code, "2025-01-06", open_p=10.0, high=10.5, low=9.5, close=close_p, vol=20000.0),
            ],
        )
        rec_provider = _SpyLocalProvider({"workspace_root": str(wdir)})
        rec_provider.get_bars = types.MethodType(EasyTdxProvider.get_bars, rec_provider)
        set_data_provider(rec_provider)
        obs: Dict[str, Any] = {}

        def _call_bars(ctx: Any, fields: List[str], include_now: bool, end_override: Any = None) -> Any:
            try:
                res = get_bars(
                    code,
                    1,
                    unit="1d",
                    end_dt=end_override if end_override is not None else ctx.current_dt,
                    fields=fields,
                    include_now=include_now,
                    df=True,
                )
                return float(res[fields[0]].iloc[-1])
            except FutureDataError:
                return "FUTURE_BLOCKED"

        def on_open(ctx: Any, data: Any) -> None:
            obs["open_close_f"] = _call_bars(ctx, ["close"], False)
            obs["open_close_t"] = _call_bars(ctx, ["close"], True)
            obs["open_open_ok"] = _call_bars(ctx, ["open"], True)
            obs["open_hist_ok"] = _call_bars(ctx, ["close"], False, end_override=ctx.previous_date)

        def on_close(ctx: Any) -> None:
            obs["close_cb_f"] = _call_bars(ctx, ["close"], False)
            obs["close_cb_t"] = _call_bars(ctx, ["close"], True)

        def on_after(ctx: Any) -> None:
            obs["after_close"] = _call_bars(ctx, ["close"], True)

        BacktestEngine(
            start_date="2025-01-06",
            end_date="2025-01-06",
            frequency="day",
            initial_cash=100000.0,
            strict_data=True,
            initialize=lambda ctx, _af=avoid_future: (
                set_option("use_real_price", True),
                set_option("avoid_future_data", _af),
                run_daily(on_close, time="close"),
            ),
            handle_data=on_open,
            after_trading_end=on_after,
        ).run()
        outcomes[tag] = obs

    for tag, expect_close in (("hi", 10.4), ("lo", 9.6)):
        obs = outcomes[tag]
        assert obs["open_open_ok"] == pytest.approx(10.0)
        assert obs["open_hist_ok"] == pytest.approx(9.9)
        assert obs["after_close"] == pytest.approx(expect_close)
        if avoid_future:
            for k in ("open_close_f", "open_close_t", "close_cb_f", "close_cb_t"):
                assert obs[k] == "FUTURE_BLOCKED"
        else:
            for k in ("open_close_f", "open_close_t", "close_cb_f", "close_cb_t"):
                assert obs[k] == pytest.approx(9.9)


def test_m2_parallel_get_call_auction_and_preclose_native_ticks_respect_visible_time(tmp_path):
    """M2 并行接口反例 ②&③: get_call_auction 在 09:15/09:30 严控可见时点防 fields 绕过；15:00 收盘前原生 ticks 不见 15:00 终值。"""
    days, code = ["2025-01-03", "2025-01-06"], "000001.XSHE"
    day = "2025-01-06"

    def _tk(hms: str, cur: float) -> Dict[str, Any]:
        return {
            "canonical_code": code,
            "trade_time": f"{day} {hms}",
            "trade_date": day,
            "current": cur,
            "high": cur,
            "low": cur,
            "volume": 1000.0,
            "money": 1000.0 * cur,
            "a1_p": cur,
            "a1_v": 1000.0,
            "b1_p": cur,
            "b1_v": 1000.0,
            "high_limit": 11.0,
            "low_limit": 9.0,
        }

    pub = DatasetPublisher(tmp_path)
    _seed_workspace(
        tmp_path,
        days,
        [(code, "stock", "XSHE", "2015-01-01")],
        [
            _bar_1d(code, "2025-01-03", open_p=9.9, close=9.9, vol=20000.0),
            _bar_1d(code, day, open_p=10.0, high=10.5, low=9.5, close=10.4, vol=20000.0),
        ],
        call_auction=[
            {
                "canonical_code": code,
                "trade_date": day,
                "trade_time": f"{day} 09:25:00",
                "current": 10.0,
                "volume": 1000.0,
                "money": 10000.0,
            }
        ],
    )
    _pub(pub, "ticks", [_tk("14:59:57", 10.1), _tk("15:00:00", 10.4)])

    class _InjectedCloseAuctionProvider(LocalBulletDataProvider):
        """在真实本地 09:25 竞价基础上额外注入同日 15:00 尾盘竞价记录的离线 provider。"""

        def get_call_auction(self, security: Any, *args: Any, **kwargs: Any) -> pd.DataFrame:
            """返回含 09:25 与 15:00 两行的当日集合竞价表。"""
            base_df = super().get_call_auction(security, *args, **kwargs)
            extra = pd.DataFrame(
                [
                    {
                        "canonical_code": code,
                        "trade_date": day,
                        "trade_time": f"{day} 15:00:00",
                        "current": 10.5,
                        "volume": 8000.0,
                        "money": 84000.0,
                    }
                ]
            )
            full = pd.concat([base_df, extra], ignore_index=True)
            req_fields = kwargs.get("fields")
            return full[list(req_fields)].copy() if req_fields is not None else full

    for avoid_future in (False, True):
        set_data_provider(_InjectedCloseAuctionProvider({"workspace_root": str(tmp_path)}))
        obs: Dict[str, Any] = {}

        def on_0915(ctx: Any) -> None:
            obs["auc_0915_all"] = get_call_auction(code, start_date=day, end_date=day)
            obs["auc_0915_nofields"] = get_call_auction(
                code, start_date=day, end_date=day, fields=["current", "volume"]
            )

        def on_open(ctx: Any, data: Any) -> None:
            obs["auc_0930_all"] = get_call_auction(code, start_date=day, end_date=day)
            obs["auc_0930_nofields"] = get_call_auction(
                code, start_date=day, end_date=day, fields=["current", "volume"]
            )

        def on_close(ctx: Any) -> None:
            try:
                tks = get_ticks(code, end_dt=ctx.current_dt, count=5, df=True)
                obs["close_ticks_max"] = float(tks["current"].iloc[-1]) if not tks.empty else None
            except FutureDataError:
                obs["close_ticks_max"] = "FUTURE_BLOCKED"
            try:
                ct = get_current_tick(code, dt=ctx.current_dt, df=False)
                obs["close_cur_tick"] = float(ct["current"]) if ct else None
            except FutureDataError:
                obs["close_cur_tick"] = "FUTURE_BLOCKED"

        def on_after(ctx: Any) -> None:
            obs["after_auc_len"] = len(get_call_auction(code, start_date=day, end_date=day))
            obs["after_cur_tick"] = float(get_current_tick(code, dt=ctx.current_dt, df=False)["current"])

        BacktestEngine(
            start_date=day,
            end_date=day,
            frequency="day",
            initial_cash=100000.0,
            strict_data=True,
            initialize=lambda ctx, _af=avoid_future: (
                set_option("use_real_price", True),
                set_option("avoid_future_data", _af),
                run_daily(on_0915, time="09:15"),
                run_daily(on_close, time="close"),
            ),
            handle_data=on_open,
            after_trading_end=on_after,
        ).run()

        # 09:15 绝不可见 09:25 竞价（无论是否省略时间列）
        assert obs["auc_0915_all"].empty
        assert obs["auc_0915_nofields"].empty
        # 09:30 仅可见 09:25（价 10.0 量 1000），绝不可见注入的 15:00（价 10.5 量 8000）
        assert len(obs["auc_0930_all"]) == 1 and float(obs["auc_0930_all"].iloc[0]["current"]) == pytest.approx(10.0)
        assert len(obs["auc_0930_nofields"]) == 1 and float(obs["auc_0930_nofields"].iloc[0]["current"]) == pytest.approx(10.0)
        # 15:00 收盘前决策回调原生 get_ticks / get_current_tick 绝不提前见 15:00 终值 10.4
        if avoid_future:
            assert obs["close_ticks_max"] == "FUTURE_BLOCKED"
            assert obs["close_cur_tick"] == "FUTURE_BLOCKED"
        else:
            assert obs["close_ticks_max"] == pytest.approx(10.1)
            assert obs["close_cur_tick"] == pytest.approx(10.1)
        # 盘后完整可读
        assert obs["after_auc_len"] == 2
        assert obs["after_cur_tick"] == pytest.approx(10.4)


@pytest.mark.parametrize("freq", ["minute", "5m"])
@pytest.mark.parametrize("avoid_future", [True, False])
def test_m2_intraday_1m_5m_close_schedule_isolation_and_pending_no_pre_exposure(
    tmp_path, freq, avoid_future
):
    """M2 收盘反例: 1m/原生5m 在 run_daily(close) 内不提前暴露最后一根与原有挂单成交，退出后按 15:00 真实价量成交。"""
    day, code = "2025-01-06", "000001.XSHE"
    prev_hms = "14:59:00" if freq == "minute" else "14:55:00"

    for tag, close_p in (("up", 10.1), ("dn", 9.9)):
        wdir = tmp_path / f"close_{freq}_{avoid_future}_{tag}"
        bar_overrides = {
            "14:50:00": {"open": 10.0, "high": 10.05, "low": 10.0, "close": 10.0, "volume": 5000.0},
            prev_hms: {"open": 10.0, "high": 10.05, "low": 10.0, "close": 10.0, "volume": 5000.0},
            "15:00:00": {
                "open": 10.0,
                "high": max(10.0, close_p),
                "low": min(10.0, close_p),
                "close": close_p,
                "volume": 5000.0,
            },
        }
        kwargs: Dict[str, Any] = {}
        if freq == "minute":
            kwargs["bars_1m"] = _full_day_1m(code, day, bar_overrides, default_vol=5000.0)
            # 14:51..14:59 保持 low=10.0，避免 14:50 挂的 9.95 限价单在 15:00 之前提前穿价
            for row in kwargs["bars_1m"]:
                if row["trade_time"] >= f"{day} 14:50:00" and row["trade_time"] < f"{day} 15:00:00":
                    row["open"] = row["close"] = row["low"] = 10.0
                    row["high"] = 10.05
        else:
            kwargs["bars_5m"] = _full_day_5m(code, day, bar_overrides, default_vol=5000.0)
            for row in kwargs["bars_5m"]:
                if row["trade_time"] >= f"{day} 14:50:00" and row["trade_time"] < f"{day} 15:00:00":
                    row["open"] = row["close"] = row["low"] = 10.0
                    row["high"] = 10.05

        _seed_workspace(
            wdir,
            [day],
            [(code, "stock", "XSHE", "2015-01-01")],
            [_bar_1d(code, day, open_p=10.0, high=10.2, low=9.8, close=close_p, vol=200000.0, hi_lim=11.0, lo_lim=9.0)],
            **kwargs,
        )
        set_data_provider(LocalBulletDataProvider({"workspace_root": str(wdir)}))
        rec: Dict[str, Any] = {}

        def submit_pending(ctx: Any) -> None:
            rec["pending"] = order(code, 200, style=LimitOrderStyle(9.95))

        def submit_close(ctx: Any) -> None:
            rec["seen_last"] = float(get_current_data()[code].last_price)
            # 原有挂单在 15:00 的撮合结果绝不能先于同一收盘调度决策暴露
            rec["pending_filled_in_cb"] = int(rec["pending"].filled)
            rec["pos_amt_in_cb"] = int(ctx.portfolio.positions[code].total_amount) if code in ctx.portfolio.positions else 0
            rec["o1"] = order(code, 200)
            # 第一单在回调内仅入队不即时撮合，绝不泄露 15:00 终值或允许同回调据此追单
            rec["o1_filled_in_cb"] = int(rec["o1"].filled)
            rec["o1_price_in_cb"] = float(rec["o1"].price)
            if rec["o1"].price > 10.0:
                rec["chase"] = order(code, 100)

        eng = BacktestEngine(
            start_date=day,
            end_date=day,
            frequency=freq,
            initial_cash=100000.0,
            strict_data=True,
            initialize=lambda ctx, _af=avoid_future: (
                set_option("use_real_price", True),
                set_option("avoid_future_data", _af),
                set_option("order_volume_ratio", 0.1),
                set_slippage(FixedSlippage(0.0)),
                run_daily(submit_pending, time="14:50"),
                run_daily(submit_close, time="close"),
            ),
        )
        eng.run()

        assert rec["seen_last"] == pytest.approx(10.0)
        assert rec["pending_filled_in_cb"] == 0
        assert rec["pos_amt_in_cb"] == 0
        assert rec["o1_filled_in_cb"] == 0
        assert rec["o1_price_in_cb"] == 0.0
        assert "chase" not in rec

        # 退出回调后按 15:00 已完成最后一根 bar 真实价量（10.1 / 9.9, volume=5000*0.1=500）成交 200 股
        assert rec["o1"].status == OrderStatus.filled and rec["o1"].filled == 200
        assert rec["o1"].price == pytest.approx(close_p)
        o1_trades = [t for t in eng.trades if t.order_id == rec["o1"].order_id]
        assert len(o1_trades) == 1 and o1_trades[0].time == dt_mod.datetime(2025, 1, 6, 15, 0, 0)

        # 原有挂单在 15:00 收盘执行时钟统一撮合：dn(low=9.9<9.95) 穿价按 9.95 成交，up(low=10.0) 未成日终释资
        if tag == "dn":
            assert rec["pending"].status == OrderStatus.filled and rec["pending"].filled == 200
            assert rec["pending"].price == pytest.approx(9.95)
        else:
            assert rec["pending"].filled == 0 and rec["pending"].status == OrderStatus.canceled
            assert rec["pending"].extra.get("cancel_reason") == "day_expired"
        assert eng.context.portfolio.locked_cash == pytest.approx(0.0, abs=1e-6)


@pytest.mark.parametrize("strict_flag", [True, False])
def test_m2_after_close_schedule_reads_eod_and_cancels_errant_order_without_minute_read(
    tmp_path, strict_flag
):
    """M2 盘后调度闭环: 两个交易日 run_daily(after_close) 读终值正常，误单不查分钟不冻结不带到次日，次日开盘正常。"""
    days = ["2025-01-02", "2025-01-03", "2025-01-06"]
    code = "000001.XSHE"
    _seed_workspace(
        tmp_path,
        days,
        [(code, "stock", "XSHE", "2015-01-01")],
        [
            _bar_1d(code, "2025-01-02", open_p=9.9, close=9.9, vol=20000.0, hi_lim=11.0, lo_lim=9.0),
            _bar_1d(code, "2025-01-03", open_p=10.0, high=10.5, low=9.8, close=10.4, vol=20000.0, hi_lim=11.0, lo_lim=9.0),
            _bar_1d(code, "2025-01-06", open_p=10.5, high=11.0, low=10.2, close=10.8, vol=20000.0, hi_lim=11.5, lo_lim=9.3),
        ],
        with_corporate_actions=True,
    )
    spy = _SpyLocalProvider({"workspace_root": str(tmp_path)})
    set_data_provider(spy)
    rec: Dict[str, Any] = {"after_seen": {}, "errant": []}

    def on_open(ctx: Any, data: Any) -> None:
        d = ctx.current_dt.strftime("%Y-%m-%d")
        if d == "2025-01-03":
            order(code, 500)  # Day1 09:30 买 500@10.0
        elif d == "2025-01-06":
            order(code, 200)  # Day2 09:30 正常再买 200@10.5

    def on_after_close(ctx: Any) -> None:
        d = ctx.current_dt.strftime("%Y-%m-%d")
        q_last = float(get_current_data()[code].last_price)
        gp_close = float(
            get_price(code, end_date=ctx.current_dt, count=1, frequency="daily", fields=["close"])["close"].iloc[-1]
        )
        rec["after_seen"][d] = (q_last, gp_close)
        # 收市后 15:30 误下市价单与限价单：均不得查分钟、不得冻结、不得带入次日
        err_mkt = order(code, 300)
        err_lmt = order(code, 300, style=LimitOrderStyle(10.6))
        rec["errant"].append((d, err_mkt, err_lmt, float(ctx.portfolio.locked_cash)))

    eng = BacktestEngine(
        start_date="2025-01-03",
        end_date="2025-01-06",
        frequency="day",
        initial_cash=100000.0,
        strict_data=strict_flag,
        initialize=lambda ctx: (
            set_option("use_real_price", True),
            set_option("avoid_future_data", True),
            set_option("order_volume_ratio", 0.1),
            set_slippage(FixedSlippage(0.0)),
            run_daily(on_after_close, time="after_close"),
        ),
        handle_data=on_open,
    )
    eng.run()

    # 1. 两个交易日 15:30 盘后读当日终值均正确
    assert rec["after_seen"]["2025-01-03"] == (pytest.approx(10.4), pytest.approx(10.4))
    assert rec["after_seen"]["2025-01-06"] == (pytest.approx(10.8), pytest.approx(10.8))

    # 2. 两天盘后误单均 0 成交、不冻结，日终统一按 after_close_not_executable 取消
    assert len(rec["errant"]) == 2
    for _d, err_mkt, err_lmt, locked_in_cb in rec["errant"]:
        assert locked_in_cb == pytest.approx(0.0)
        for err_o in (err_mkt, err_lmt):
            assert err_o.filled == 0
            assert err_o.status == OrderStatus.canceled
            assert err_o.extra.get("cancel_reason") == "after_close_not_executable"

    # 3. 仅有两笔合法开盘成交，盘后误单未带入次日，全程零分钟读取、零缺数
    assert [(t.time, t.amount, t.price) for t in eng.trades] == [
        (dt_mod.datetime(2025, 1, 3, 9, 30, 0), 500, pytest.approx(10.0)),
        (dt_mod.datetime(2025, 1, 6, 9, 30, 0), 200, pytest.approx(10.5)),
    ]
    assert eng.context.portfolio.positions[code].total_amount == 700
    assert eng.context.portfolio.locked_cash == pytest.approx(0.0)
    assert [c for c in spy.price_calls if c["frequency"] in ("minute", "1m")] == []
    assert eng._data_quality_summary() == {}


@pytest.mark.parametrize("unit", ["1m", "5m"])
@pytest.mark.parametrize("avoid_future", [False, True])
def test_m2_explicit_future_end_dt_get_bars_1m_5m_clamped_or_blocked_and_past_readable(
    tmp_path, unit, avoid_future
):
    """M2 显式未来截止复验: 09:30 传 end_dt=当日15:00 调 get_bars(1m/5m, include_now=True)，宽松截断到当下、严格抛 FutureDataError，过去与研究查询正常。"""
    from bullet_trade.data.providers.easy_tdx import EasyTdxProvider

    prev_day, day, code = "2025-01-03", "2025-01-06", "000001.XSHE"
    outcomes: Dict[str, Dict[str, Any]] = {}

    for tag, close15 in (("up", 10.1), ("dn", 9.9)):
        wdir = tmp_path / f"gb_fut_{unit}_{avoid_future}_{tag}"
        ovr_prev = {"15:00:00": {"open": 9.8, "high": 9.85, "low": 9.8, "close": 9.85, "volume": 5000.0}}
        ovr_day = {
            "09:35:00": {"open": 10.0, "high": 10.02, "low": 10.0, "close": 10.02, "volume": 5000.0},
            "15:00:00": {
                "open": 10.0,
                "high": max(10.0, close15),
                "low": min(10.0, close15),
                "close": close15,
                "volume": 5000.0,
            },
        }
        kwargs: Dict[str, Any] = {}
        if unit == "1m":
            kwargs["bars_1m"] = _full_day_1m(code, prev_day, ovr_prev) + _full_day_1m(code, day, ovr_day)
        else:
            kwargs["bars_5m"] = _full_day_5m(code, prev_day, ovr_prev) + _full_day_5m(code, day, ovr_day)

        _seed_workspace(
            wdir,
            [prev_day, day],
            [(code, "stock", "XSHE", "2015-01-01")],
            [
                _bar_1d(code, prev_day, open_p=9.8, close=9.85, vol=20000.0),
                _bar_1d(code, day, open_p=10.0, high=10.2, low=9.8, close=close15, vol=20000.0),
            ],
            **kwargs,
        )
        prov = LocalBulletDataProvider({"workspace_root": str(wdir)})
        prov.get_bars = types.MethodType(EasyTdxProvider.get_bars, prov)
        set_data_provider(prov)
        obs: Dict[str, Any] = {}
        end15 = dt_mod.datetime(2025, 1, 6, 15, 0, 0)
        past0935 = dt_mod.datetime(2025, 1, 6, 9, 35, 0)

        def on_open(ctx: Any, data: Any) -> None:
            try:
                res = get_bars(
                    code, 1, unit=unit, end_dt=end15, fields=["close"], include_now=True, df=True
                )
                obs["open_future"] = (
                    (res.index[-1].to_pydatetime(), float(res["close"].iloc[-1]))
                    if isinstance(res, pd.DataFrame) and not res.empty
                    else None
                )
            except FutureDataError:
                obs["open_future"] = "FUTURE_BLOCKED"

        def on_0940(ctx: Any) -> None:
            res = get_bars(
                code, 1, unit=unit, end_dt=past0935, fields=["close"], include_now=True, df=True
            )
            obs["past_0935"] = float(res["close"].iloc[-1])

        BacktestEngine(
            start_date=day,
            end_date=day,
            frequency="day",
            initial_cash=100000.0,
            strict_data=True,
            initialize=lambda ctx, _af=avoid_future: (
                set_option("use_real_price", True),
                set_option("avoid_future_data", _af),
                run_daily(on_0940, time="09:40"),
            ),
            handle_data=on_open,
        ).run()

        # 无回测上下文（研究环境）查询不受影响
        res_research = get_bars(
            code, 1, unit=unit, end_dt=end15, fields=["close"], include_now=True, df=True
        )
        obs["research_15"] = float(res_research["close"].iloc[-1])
        outcomes[tag] = obs

    assert outcomes["up"]["research_15"] == pytest.approx(10.1)
    assert outcomes["dn"]["research_15"] == pytest.approx(9.9)
    for tag in ("up", "dn"):
        assert outcomes[tag]["past_0935"] == pytest.approx(10.02)
        if avoid_future:
            assert outcomes[tag]["open_future"] == "FUTURE_BLOCKED"
        else:
            # 宽松截断至 09:30，仅可见前日 15:00 历史 bar（9.85），绝不见当日 15:00 的 10.1/9.9
            assert outcomes[tag]["open_future"] == (dt_mod.datetime(2025, 1, 3, 15, 0, 0), pytest.approx(9.85))


@pytest.mark.parametrize("avoid_future", [False, True])
def test_m2_explicit_future_get_ticks_and_get_current_tick_clamped_or_blocked(tmp_path, avoid_future):
    """M2 显式未来截止复验: get_ticks/get_current_tick 显式未来截断或报 FutureDataError，起点晚于可见终点返空，过去与 15:00 既有边界正常。"""
    day, code = "2025-01-06", "000001.XSHE"

    def _tk(hms: str, cur: float) -> Dict[str, Any]:
        return {
            "canonical_code": code,
            "trade_time": f"{day} {hms}",
            "trade_date": day,
            "current": cur,
            "high": cur,
            "low": cur,
            "volume": 1000.0,
            "money": 1000.0 * cur,
            "a1_p": cur,
            "a1_v": 1000.0,
            "b1_p": cur,
            "b1_v": 1000.0,
            "high_limit": 11.0,
            "low_limit": 9.0,
        }

    outcomes: Dict[str, Dict[str, Any]] = {}
    end15 = dt_mod.datetime(2025, 1, 6, 15, 0, 0)
    start1450 = dt_mod.datetime(2025, 1, 6, 14, 50, 0)
    past0935 = dt_mod.datetime(2025, 1, 6, 9, 35, 0)

    for tag, close15 in (("hi", 10.4), ("lo", 9.6)):
        wdir = tmp_path / f"tk_fut_{avoid_future}_{tag}"
        _seed_workspace(
            wdir,
            ["2025-01-03", day],
            [(code, "stock", "XSHE", "2015-01-01")],
            [
                _bar_1d(code, "2025-01-03", open_p=9.9, close=9.9, vol=20000.0),
                _bar_1d(code, day, open_p=10.0, high=10.5, low=9.5, close=close15, vol=20000.0),
            ],
        )
        pub = DatasetPublisher(wdir)
        _pub(
            pub,
            "ticks",
            [_tk("09:30:00", 10.0), _tk("09:35:00", 10.05), _tk("14:59:57", 10.1), _tk("15:00:00", close15)],
        )
        set_data_provider(LocalBulletDataProvider({"workspace_root": str(wdir)}))
        obs: Dict[str, Any] = {}

        def on_open(ctx: Any, data: Any) -> None:
            try:
                tks = get_ticks(code, end_dt=end15, count=5, df=True)
                obs["open_ticks_15"] = tks["current"].tolist() if not tks.empty else []
            except FutureDataError:
                obs["open_ticks_15"] = "FUTURE_BLOCKED"
            try:
                tks_rng_df = get_ticks(code, start_dt=start1450, end_dt=end15, df=True)
                tks_rng_list = get_ticks(code, start_dt=start1450, end_dt=end15, df=False)
                obs["open_ticks_future_range"] = (tks_rng_df.empty, tks_rng_list == [])
            except FutureDataError:
                obs["open_ticks_future_range"] = "FUTURE_BLOCKED"
            # 起点晚于默认可见终点（09:30）均返回空
            obs["open_ticks_start_after_end"] = get_ticks(code, start_dt=start1450, df=True).empty
            try:
                ct = get_current_tick(code, dt=end15, df=False)
                obs["open_cur_tick_15"] = float(ct["current"]) if ct else None
            except FutureDataError:
                obs["open_cur_tick_15"] = "FUTURE_BLOCKED"

        def on_1000(ctx: Any) -> None:
            tks = get_ticks(code, end_dt=past0935, count=5, df=True)
            obs["past_ticks_0935"] = tks["current"].tolist()
            obs["past_cur_tick_0935"] = float(get_current_tick(code, dt=past0935, df=False)["current"])

        def on_close(ctx: Any) -> None:
            # 验证 15:00 决策前既有的 < 15:00:00 更早边界未被破坏
            try:
                tks = get_ticks(code, end_dt=ctx.current_dt, count=5, df=True)
                obs["close_pre_ticks_last"] = float(tks["current"].iloc[-1])
            except FutureDataError:
                obs["close_pre_ticks_last"] = "FUTURE_BLOCKED"
            try:
                ct = get_current_tick(code, dt=ctx.current_dt, df=False)
                obs["close_pre_cur_tick"] = float(ct["current"])
            except FutureDataError:
                obs["close_pre_cur_tick"] = "FUTURE_BLOCKED"

        BacktestEngine(
            start_date=day,
            end_date=day,
            frequency="day",
            initial_cash=100000.0,
            strict_data=True,
            initialize=lambda ctx, _af=avoid_future: (
                set_option("use_real_price", True),
                set_option("avoid_future_data", _af),
                run_daily(on_1000, time="10:00"),
                run_daily(on_close, time="close"),
            ),
            handle_data=on_open,
        ).run()

        # 无回测上下文（研究环境）查询不受影响
        obs["research_cur_tick_15"] = float(get_current_tick(code, dt=end15, df=False)["current"])
        outcomes[tag] = obs

    assert outcomes["hi"]["research_cur_tick_15"] == pytest.approx(10.4)
    assert outcomes["lo"]["research_cur_tick_15"] == pytest.approx(9.6)
    for tag in ("hi", "lo"):
        obs = outcomes[tag]
        assert obs["open_ticks_start_after_end"] is True
        assert obs["past_ticks_0935"] == [pytest.approx(10.0), pytest.approx(10.05)]
        assert obs["past_cur_tick_0935"] == pytest.approx(10.05)
        if avoid_future:
            assert obs["open_ticks_15"] == "FUTURE_BLOCKED"
            assert obs["open_ticks_future_range"] == "FUTURE_BLOCKED"
            assert obs["open_cur_tick_15"] == "FUTURE_BLOCKED"
            assert obs["close_pre_ticks_last"] == "FUTURE_BLOCKED"
            assert obs["close_pre_cur_tick"] == "FUTURE_BLOCKED"
        else:
            assert obs["open_ticks_15"] == [pytest.approx(10.0)]
            assert obs["open_ticks_future_range"] == (True, True)
            assert obs["open_cur_tick_15"] == pytest.approx(10.0)
            assert obs["close_pre_ticks_last"] == pytest.approx(10.1)
            assert obs["close_pre_cur_tick"] == pytest.approx(10.1)


@pytest.mark.parametrize("avoid_future", [False, True])
def test_m2_tick_replay_handle_tick_get_ticks_explicit_future_clamped_or_blocked(
    tmp_path, avoid_future
):
    """M2 Tick 回放入口复验: handle_tick 策略显式查未来 get_ticks 宽松截断/全未来返空、严格抛 FutureDataError，内部预取与四帧分发不受影响。"""
    day, code = "2025-01-06", "000001.XSHE"
    end15 = dt_mod.datetime(2025, 1, 6, 15, 0, 0)
    frames = [
        ("09:30:00", 9.91),
        ("09:30:03", 9.95),
        ("14:59:57", 10.04),
        ("15:00:00", 10.30),
    ]

    _seed_workspace(
        tmp_path,
        ["2025-01-03", day],
        [(code, "stock", "XSHE", "2015-01-01")],
        [
            _bar_1d(code, "2025-01-03", open_p=9.90, close=9.90, vol=20000.0),
            _bar_1d(code, day, open_p=9.91, high=10.30, low=9.91, close=10.30, vol=20000.0),
        ],
    )
    pub = DatasetPublisher(tmp_path)
    _pub(
        pub,
        "ticks",
        [
            {
                "canonical_code": code,
                "trade_time": f"{day} {hms}",
                "trade_date": day,
                "current": px,
                "high": px,
                "low": 9.91,
                "volume": 1000.0 * (i + 1),
                "money": 1000.0 * (i + 1) * px,
                "a1_p": px,
                "a1_v": 1000.0,
                "b1_p": px,
                "b1_v": 1000.0,
                "high_limit": 11.0,
                "low_limit": 9.0,
            }
            for i, (hms, px) in enumerate(frames)
        ],
    )
    set_data_provider(LocalBulletDataProvider({"workspace_root": str(tmp_path)}))

    delivered: List[Tuple[str, float]] = []
    obs: Dict[str, Any] = {}

    def on_tick(ctx: Any, tick: Any) -> None:
        hms = tick.datetime.strftime("%H:%M:%S")
        delivered.append((hms, float(tick.current)))
        if hms == "09:30:00":
            obs["cur_tick_unchanged"] = get_current_tick(code, dt=ctx.current_dt, df=False)
            try:
                tks = get_ticks(code, end_dt=end15, count=4, df=True)
                obs["t0930_future_end"] = tks["current"].tolist() if not tks.empty else []
            except FutureDataError:
                obs["t0930_future_end"] = "FUTURE_BLOCKED"
            try:
                tks_df = get_ticks(code, start_dt=end15, end_dt=end15, df=True)
                tks_list = get_ticks(code, start_dt=end15, end_dt=end15, df=False)
                obs["t0930_future_range"] = (tks_df.empty, tks_list == [])
            except FutureDataError:
                obs["t0930_future_range"] = "FUTURE_BLOCKED"
        elif hms == "09:30:03":
            obs["t093003_arrived"] = get_ticks(code, end_dt=ctx.current_dt, count=4, df=True)["current"].tolist()
            if not avoid_future:
                obs["t093003_future_clamped"] = get_ticks(code, end_dt=end15, count=4, df=True)["current"].tolist()
        elif hms == "15:00:00":
            obs["t1500_all"] = get_ticks(code, end_dt=ctx.current_dt, count=4, df=True)["current"].tolist()

    BacktestEngine(
        start_date=day,
        end_date=day,
        frequency="tick",
        initial_cash=100000.0,
        strict_data=True,
        initialize=lambda ctx, _af=avoid_future: (
            subscribe(code, "tick"),
            set_option("use_real_price", True),
            set_option("avoid_future_data", _af),
        ),
        handle_tick=on_tick,
    ).run()

    # 1. 引擎内部预取与四帧真实回放分发完全不受影响
    assert delivered == [(hms, pytest.approx(px)) for hms, px in frames]
    # 2. tick 回放内 get_current_tick 原行为保持不动（回放缓冲语义不变）
    assert obs["cur_tick_unchanged"] is None
    # 3. 已到达历史帧正常可读，15:00 到达时四帧全部可见
    assert obs["t093003_arrived"] == [pytest.approx(9.91), pytest.approx(9.95)]
    assert obs["t1500_all"] == [pytest.approx(9.91), pytest.approx(9.95), pytest.approx(10.04), pytest.approx(10.30)]
    # 4. 09:30:00 显式查 15:00：宽松截到回放时钟且全未来区间返空，严格抛 FutureDataError
    if avoid_future:
        assert obs["t0930_future_end"] == "FUTURE_BLOCKED"
        assert obs["t0930_future_range"] == "FUTURE_BLOCKED"
    else:
        assert obs["t0930_future_end"] == [pytest.approx(9.91)]
        assert obs["t0930_future_range"] == (True, True)
        assert obs["t093003_future_clamped"] == [pytest.approx(9.91), pytest.approx(9.95)]
