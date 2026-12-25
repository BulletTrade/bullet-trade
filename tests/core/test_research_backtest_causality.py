"""M1 研究回测引擎四项因果与隔离修复定向离线测试。

作者: BruceLee
职责:
    围绕 OpenSpec `fix-research-backtest-causality` 冻结的四个最小反例（CE-1 至 CE-4）
    提供纯离线、合成数据的简洁回归验证：
    1. CE-1: 同进程先后运行异常中止后不串单，且不误清外层/默认队列订单；
    2. CE-2: 纯日线开盘近似仅使用当日 open/paused 与严格前一交易日原始成交量，
       不泄露全日 low/volume，区分成功查询无上一日（方案 A）与日历/取量读取失败；
    3. CE-3: 纯原生 5m（无 1m 表）零量 K 线不查询 1m，strict_data=True 正常成交；
    4. CE-4: Tick 五档 T+0 强平同时间戳另一标的先到不抢跑，零买盘拒单不吃旧价，
       新帧恢复后仅平仓一次，且不改变无关调度回调顺序。
主要输入:
    pytest tmp_path 临时离线 bullet-data Parquet 合成夹具与最小策略回调。
主要输出:
    因果隔离、数据读取边界、成交价量与强平顺序断言。
上下游关系:
    可选依赖 bullet_data（未安装时通过 pytest.importorskip 跳过本模块，不影响其他测试收集）；
    下游检验 core.orders、core.engine 与 core.equity_matching。
关键环境或配置约定:
    全程 monkeypatch socket.socket.connect 禁网；用例前后重置全局设置、上下文与默认队列。
"""

from __future__ import annotations

import datetime as dt_mod
import socket
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import pandas as pd
import pytest

pytest.importorskip("bullet_data")
from bullet_data.publisher import DatasetPublisher, PublishRequest  # noqa: E402

from bullet_trade.core.api import (  # noqa: E402
    FixedSlippage,
    LimitOrderStyle,
    OrderCost,
    OrderStatus,
    get_current_data,
    order,
    run_daily,
    set_option,
    set_order_cost,
    set_slippage,
    subscribe,
)
from bullet_trade.core.engine import BacktestEngine  # noqa: E402
from bullet_trade.core.exceptions import BacktestDataError  # noqa: E402
from bullet_trade.core.models import Order  # noqa: E402
from bullet_trade.core.orders import _enqueue_order, clear_order_queue, get_order_queue  # noqa: E402
from bullet_trade.core.settings import reset_settings  # noqa: E402
from bullet_trade.data.api import (  # noqa: E402
    reload_data_provider_from_env,
    set_current_context,
    set_data_provider,
    set_security_tplus_resolver,
)
from bullet_trade.data.providers.local import LocalBulletDataProvider  # noqa: E402


class _SpyLocalProvider(LocalBulletDataProvider):
    """记录 get_price 调用并支持按条件覆盖 get_trade_days / 注入读取异常的本地 provider。

    协作对象:
        继承 LocalBulletDataProvider，供离线单元测试核验实际读取频率、字段及异常分支。
    关键状态:
        price_calls: get_price 调用参数记录列表。
    """

    def __init__(
        self,
        config: Dict[str, Any],
        *,
        price_fail: Optional[Callable[[Any, Dict[str, Any]], Optional[Exception]]] = None,
        trade_days_override: Optional[Callable[..., Any]] = None,
    ) -> None:
        """初始化只读探针与可选故障注入钩子。

        Args:
            config: 透传给 LocalBulletDataProvider 的配置字典。
            price_fail: 可选回调，返回异常对象时在 get_price 抛出。
            trade_days_override: 可选回调，覆写 get_trade_days 行为（如模拟确认无前日或抛错）。
        """
        super().__init__(config)
        self.price_calls: List[Dict[str, Any]] = []
        self._price_fail = price_fail
        self._trade_days_override = trade_days_override

    def get_price(self, security: Any, *args: Any, **kwargs: Any) -> pd.DataFrame:
        """记录 get_price 读取参数，命中故障注入时抛出异常。

        Args:
            security: 证券代码或列表。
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
                "fields": kwargs.get("fields"),
            }
        )
        if self._price_fail is not None:
            exc = self._price_fail(security, kwargs)
            if exc is not None:
                raise exc
        return super().get_price(security, *args, **kwargs)

    def get_trade_days(self, start_date: Any = None, end_date: Any = None, count: Any = None) -> List[dt_mod.datetime]:
        """支持按测试场景覆写交易日查询，默认透传父类实现。

        Args:
            start_date: 起始日期。
            end_date: 结束日期。
            count: 返回条数。

        Returns:
            List[datetime]: 开市日列表。
        """
        if self._trade_days_override is not None:
            return self._trade_days_override(super().get_trade_days, start_date=start_date, end_date=end_date, count=count)
        return super().get_trade_days(start_date=start_date, end_date=end_date, count=count)


def _pub(pub: DatasetPublisher, name: str, rows: Sequence[Dict[str, Any]]) -> None:
    """将记录序列发布到临时本地 bullet-data 工作区。

    Args:
        pub: DatasetPublisher 实例。
        name: canonical 对象名。
        rows: 行字典序列。
    """
    pub.publish(PublishRequest(object_name=name, source_name="m1", sync_run_id=f"m1_{name}"), pd.DataFrame(rows))


def _bar_1d(code: str, day: str, *, open_p: float = 10.0, low: float = 9.9, close: float = 10.1, vol: float = 20000.0, paused: bool = False, hi_lim: Optional[float] = 11.0, lo_lim: Optional[float] = 9.0) -> Dict[str, Any]:
    """构造单条合成日线记录。

    Args:
        code: 标的代码。
        day: 交易日。
        open_p: 开盘价。
        low: 最低价。
        close: 收盘价。
        vol: 成交量。
        paused: 是否停牌。
        hi_lim: 涨停价。
        lo_lim: 跌停价。

    Returns:
        Dict[str, Any]: 符合 price_bars_1d schema 的字典。
    """
    return {
        "canonical_code": code,
        "trade_date": day,
        "open": open_p,
        "high": max(open_p, close, 10.2 if open_p == 10.0 else open_p),
        "low": low,
        "close": close,
        "volume": vol,
        "money": round(open_p * vol, 2),
        "paused": paused,
        "high_limit": hi_lim,
        "low_limit": lo_lim,
    }


def _seed_workspace(
    wdir: Any,
    days: List[str],
    instruments: List[Tuple[str, str, str, str]],
    bars_1d: List[Dict[str, Any]],
    *,
    bars_5m: Optional[List[Dict[str, Any]]] = None,
    ticks: Optional[List[Dict[str, Any]]] = None,
) -> None:
    """一键发布测试所需的最小基础表与可选行情表。

    Args:
        wdir: 临时目录。
        days: 交易日列表。
        instruments: (code, security_type, exchange, list_date) 列表。
        bars_1d: 日线记录列表。
        bars_5m: 可选 5m 记录列表。
        ticks: 可选 tick 记录列表。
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
        [{"canonical_code": c, "trade_date": d, "factor": 1.0, "source_name": "m1"} for c, _, _, _ in instruments for d in days],
    )
    _pub(pub, "price_bars_1d", bars_1d)
    if bars_5m is not None:
        _pub(pub, "price_bars_5m", bars_5m)
    if ticks is not None:
        _pub(pub, "ticks", ticks)


def _full_day_5m(code: str, day: str, overrides: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
    """生成单日 48 根合成 5m K 线，并按 HH:MM:SS 覆写关键 bar。

    Args:
        code: 标的代码。
        day: 交易日。
        overrides: 按 HH:MM:SS 覆写字段的字典。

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
                "volume": 5000.0,
                "money": 20000.0,
                "paused": False,
            }
            if hms in overrides:
                rec.update(overrides[hms])
            rows.append(rec)
            cursor += pd.Timedelta(minutes=5)
    return rows


@pytest.fixture(autouse=True)
def _strict_offline_isolation(monkeypatch):
    """全程禁网并在用例前后清理全局设置、上下文、T+0 解析器与默认队列。"""

    def _deny(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("M1 离线测试禁止任何网络连接")

    monkeypatch.setattr(socket.socket, "connect", _deny)
    clear_order_queue()
    set_security_tplus_resolver(None)
    reset_settings()
    try:
        yield
    finally:
        clear_order_queue()
        set_security_tplus_resolver(None)
        set_current_context(None)
        reset_settings()
        reload_data_provider_from_env()


def test_ce1_aborted_backtest_does_not_leak_and_preserves_outer_queue(tmp_path):
    """CE-1: 同进程先后运行异常中止后不串单，且不误清外层/默认全局队列订单。"""
    day, code = "2025-01-02", "000001.XSHE"
    _seed_workspace(tmp_path, [day], [(code, "stock", "XSHE", "2015-01-01")], [_bar_1d(code, day, vol=100000.0)])
    set_data_provider(LocalBulletDataProvider({"workspace_root": str(tmp_path)}))

    outer_order = Order(
        order_id="outer-keep-001",
        security=code,
        amount=300,
        price=10.0,
        status=OrderStatus.open,
        add_time=dt_mod.datetime(2025, 1, 2, 9, 20, 0),
        is_buy=True,
    )
    assert _enqueue_order(outer_order) is True

    eng1 = BacktestEngine(
        start_date=day,
        end_date=day,
        frequency="day",
        initial_cash=100000.0,
        strict_data=True,
        initialize=lambda ctx: set_option("use_real_price", True),
        handle_data=lambda ctx, data: order(code, 500),
    )
    with pytest.raises(BacktestDataError):
        eng1.run()
    assert len(eng1.trades) == 0
    assert [o.order_id for o in get_order_queue()] == ["outer-keep-001"]
    assert outer_order.status == OrderStatus.open

    eng2 = BacktestEngine(
        start_date=day,
        end_date=day,
        frequency="day",
        initial_cash=100000.0,
        strict_data=False,
        initialize=lambda ctx: (set_option("use_real_price", True), set_option("daily_open_fallback", True)),
        handle_data=lambda ctx, data: None,
    )
    eng2.run()
    assert len(eng2.trades) == 0
    assert eng2.context.portfolio.positions == {}
    assert [o.order_id for o in get_order_queue()] == ["outer-keep-001"]


@pytest.mark.parametrize("strict_flag", [False, True])
def test_ce2_daily_open_fallback_causal_prior_volume_and_no_future_low(tmp_path, strict_flag):
    """CE-2 正例与因果反事实: 宽松/严格模式下均按严格前一交易日量限量，不泄露全日 low/volume。"""
    days, code = ["2025-01-02", "2025-01-03", "2025-01-06"], "000001.XSHE"
    outcomes: Dict[str, Any] = {}

    for tag, low_0106, vol_0106 in (("A", 9.90, 10000.0), ("B", 9.50, 100000.0)):
        wdir = tmp_path / f"{tag}_{strict_flag}"
        _seed_workspace(
            wdir,
            days,
            [(code, "stock", "XSHE", "2015-01-01")],
            [
                _bar_1d(code, "2025-01-02", vol=50000.0),  # 更早日，不得借用
                _bar_1d(code, "2025-01-03", vol=20000.0),  # 严格前一交易日 -> 20000*0.1=2000
                _bar_1d(code, "2025-01-06", low=low_0106, vol=vol_0106),
            ],
        )
        spy = _SpyLocalProvider({"workspace_root": str(wdir)})
        set_data_provider(spy)
        rec: Dict[str, Any] = {}

        def init(ctx: Any) -> None:
            set_option("use_real_price", True)
            set_option("daily_open_fallback", True)
            set_option("order_volume_ratio", 0.1)
            set_slippage(FixedSlippage(0.0))
            if not strict_flag:
                run_daily(
                    lambda c: (
                        rec.__setitem__("lmt_0925", order(code, 1000, style=LimitOrderStyle(9.80))),
                        rec.__setitem__("lmt_cross_0925", order(code, 3000, style=LimitOrderStyle(10.20))),
                    ),
                    time="09:25",
                )
                run_daily(
                    lambda c: (
                        rec.__setitem__("q_1450", float(get_current_data()[code].last_price)),
                        rec.__setitem__("o_1450", order(code, 500)),
                    ),
                    time="14:50",
                )

        def on_data(ctx: Any, data: Any) -> None:
            rec["mkt_0930"] = order(code, 5000)
            # strict_data=True 下纯日线无 1m，测全额可成交限价新单(1500<=2000)避免留盘中 pending 触发 09:31 缺 1m 报错
            rec["lmt_new_0930"] = order(code, 1500 if strict_flag else 3000, style=LimitOrderStyle(10.10))

        eng = BacktestEngine(
            start_date="2025-01-06",
            end_date="2025-01-06",
            frequency="day",
            initial_cash=200000.0,
            strict_data=strict_flag,
            initialize=init,
            handle_data=on_data,
        )
        eng.run()
        outcomes[tag] = {"rec": rec, "trades": [(t.time, t.amount, t.price) for t in eng.trades], "calls": spy.price_calls}

    assert outcomes["A"]["trades"] == outcomes["B"]["trades"]
    for tag in ("A", "B"):
        rec = outcomes[tag]["rec"]
        assert rec["mkt_0930"].filled == 2000
        assert rec["mkt_0930"].extra.get("volume_cap_source") == "prior_daily_volume"
        assert rec["lmt_new_0930"].filled == (1500 if strict_flag else 2000)
        assert rec["lmt_new_0930"].extra.get("volume_cap_source") == "prior_daily_volume"
        if not strict_flag:
            assert rec["lmt_0925"].filled == 0
            assert rec["lmt_cross_0925"].filled == 2000
            assert rec["q_1450"] == 0.0 and rec["o_1450"].filled == 0
        for c in outcomes[tag]["calls"]:
            if c["frequency"] == "daily" and c["start_date"] == "2025-01-06" and c["end_date"] == "2025-01-06":
                assert not set(c["fields"] or []).intersection({"high", "low", "volume"})


def test_ce2_distinguish_true_no_prior_day_vs_calendar_and_volume_read_failure(tmp_path):
    """CE-2 边界: 区分成功查询确认无上一日（方案 A）与首日前日历/前日取量失败（严禁放行）。"""
    code = "000001.XSHE"

    # 1. 成功查询确认无上一交易日（get_trade_days 返回单日且不抛错） -> 保留真无前日方案 A
    for ratio, expect_filled, key, val in (
        (1.0, 1000, "volume_cap_source", "missing_prior_daily_volume_unbounded"),
        (0.1, 0, "cancel_reason", "missing_prior_daily_volume"),
    ):
        wdir = tmp_path / f"true_no_prior_{ratio}"
        _seed_workspace(wdir, ["2025-01-02"], [(code, "stock", "XSHE", "2015-01-01")], [_bar_1d(code, "2025-01-02")])

        def _calendar_confirmed_no_prior(orig, *, start_date=None, end_date=None, count=None):
            if count == 2 and end_date is not None:
                return [dt_mod.datetime(2025, 1, 2)]  # 成功返回且确认之前无交易日
            return orig(start_date=start_date, end_date=end_date, count=count)

        set_data_provider(_SpyLocalProvider({"workspace_root": str(wdir)}, trade_days_override=_calendar_confirmed_no_prior))
        holder: Dict[str, Any] = {}
        BacktestEngine(
            start_date="2025-01-02",
            end_date="2025-01-02",
            frequency="day",
            initial_cash=100000.0,
            strict_data=True,
            initialize=lambda ctx, _r=ratio: (
                set_option("use_real_price", True),
                set_option("daily_open_fallback", True),
                set_option("order_volume_ratio", _r),
                set_slippage(FixedSlippage(0.0)),
            ),
            handle_data=lambda ctx, data: holder.__setitem__("o", order(code, 1000)),
        ).run()
        assert holder["o"].filled == expect_filled
        assert holder["o"].extra.get(key) == val

    # 2. 严格前日停牌零量（01-02 有量 50k，01-03 停牌零量） -> 不借 01-02，按无前日历史取消
    wdir_z = tmp_path / "prev_paused"
    _seed_workspace(
        wdir_z,
        ["2025-01-02", "2025-01-03", "2025-01-06"],
        [(code, "stock", "XSHE", "2015-01-01")],
        [
            _bar_1d(code, "2025-01-02", vol=50000.0),
            _bar_1d(code, "2025-01-03", vol=0.0, paused=True),
            _bar_1d(code, "2025-01-06", vol=80000.0),
        ],
    )
    set_data_provider(LocalBulletDataProvider({"workspace_root": str(wdir_z)}))
    holder_z: Dict[str, Any] = {}
    BacktestEngine(
        start_date="2025-01-06",
        end_date="2025-01-06",
        frequency="day",
        initial_cash=100000.0,
        strict_data=True,
        initialize=lambda ctx: (
            set_option("use_real_price", True),
            set_option("daily_open_fallback", True),
            set_option("order_volume_ratio", 0.1),
            set_slippage(FixedSlippage(0.0)),
        ),
        handle_data=lambda ctx, data: holder_z.__setitem__("o", order(code, 1000)),
    ).run()
    assert holder_z["o"].filled == 0 and holder_z["o"].extra.get("cancel_reason") == "missing_prior_daily_volume"

    # 3. 第一交易日前 get_trade_days 抛异常（LocalCoverageError 或 RuntimeError） -> 即使 ratio=1.0 也绝不放行
    for strict_flag in (False, True):
        wdir_cal = tmp_path / f"cal_fail_{strict_flag}"
        # 单日 trade_calendar 使 LocalBulletDataProvider.get_trade_days(count=2) 抛出 LocalCoverageError
        _seed_workspace(wdir_cal, ["2025-01-02"], [(code, "stock", "XSHE", "2015-01-01")], [_bar_1d(code, "2025-01-02")])
        set_data_provider(LocalBulletDataProvider({"workspace_root": str(wdir_cal)}))
        holder_c: Dict[str, Any] = {}
        eng_c = BacktestEngine(
            start_date="2025-01-02",
            end_date="2025-01-02",
            frequency="day",
            initial_cash=100000.0,
            strict_data=strict_flag,
            initialize=lambda ctx: (
                set_option("use_real_price", True),
                set_option("daily_open_fallback", True),
                set_option("order_volume_ratio", 1.0),
                set_slippage(FixedSlippage(0.0)),
            ),
            handle_data=lambda ctx, data: holder_c.__setitem__("o", order(code, 1000)),
        )
        if strict_flag:
            with pytest.raises(BacktestDataError, match="Required prior trade day unavailable"):
                eng_c.run()
            assert len(eng_c.trades) == 0
        else:
            eng_c.run()
            assert len(eng_c.trades) == 0
            assert holder_c["o"].extra.get("cancel_reason") == "prior_daily_volume_read_error"

    # 4. 前日日历正常但读取严格前日 volume 抛异常 -> strict 必抛 BacktestDataError，宽松取消不放行
    for strict_flag in (False, True):
        wdir_vol = tmp_path / f"vol_fail_{strict_flag}"
        _seed_workspace(
            wdir_vol,
            ["2025-01-03", "2025-01-06"],
            [(code, "stock", "XSHE", "2015-01-01")],
            [_bar_1d(code, "2025-01-03"), _bar_1d(code, "2025-01-06")],
        )
        set_data_provider(
            _SpyLocalProvider(
                {"workspace_root": str(wdir_vol)},
                price_fail=lambda sec, kw: RuntimeError("prior io error")
                if kw.get("frequency") == "daily" and str(kw.get("start_date")) == "2025-01-03"
                else None,
            )
        )
        holder_v: Dict[str, Any] = {}
        eng_v = BacktestEngine(
            start_date="2025-01-06",
            end_date="2025-01-06",
            frequency="day",
            initial_cash=100000.0,
            strict_data=strict_flag,
            initialize=lambda ctx: (
                set_option("use_real_price", True),
                set_option("daily_open_fallback", True),
                set_option("order_volume_ratio", 1.0),
                set_slippage(FixedSlippage(0.0)),
            ),
            handle_data=lambda ctx, data: holder_v.__setitem__("o", order(code, 1000)),
        )
        if strict_flag:
            with pytest.raises(BacktestDataError, match="Required prior daily volume unavailable"):
                eng_v.run()
            assert len(eng_v.trades) == 0
        else:
            eng_v.run()
            assert len(eng_v.trades) == 0
            assert holder_v["o"].extra.get("cancel_reason") == "prior_daily_volume_read_error"


def test_ce3_native_5m_zero_volume_bar_does_not_query_1m(tmp_path):
    """CE-3: 纯原生 5m（无 1m 表）零量 5m K 线不查 1m、不借全天量成交，恢复有量后限价可成交。"""
    day, code = "2025-01-02", "510300.XSHG"
    _seed_workspace(
        tmp_path,
        [day],
        [(code, "fund", "XSHG", "2015-01-01")],
        [_bar_1d(code, day, open_p=4.0, low=3.8, close=4.05, vol=500000.0, hi_lim=4.4, lo_lim=3.6)],
        bars_5m=_full_day_5m(
            code,
            day,
            {
                "09:35:00": {"open": 4.00, "high": 4.02, "low": 3.99, "close": 4.01, "volume": 10000.0},
                "09:40:00": {"open": 4.01, "high": 4.01, "low": 4.01, "close": 4.01, "volume": 0.0},
                "09:45:00": {"open": 4.00, "high": 4.03, "low": 3.98, "close": 4.01, "volume": 2000.0},
            },
        ),
    )
    spy = _SpyLocalProvider({"workspace_root": str(tmp_path)})
    set_data_provider(spy)
    orders_rec: Dict[str, Any] = {}

    def on_5m(ctx: Any, data: Any) -> None:
        hms = ctx.current_dt.strftime("%H:%M:%S")
        if hms == "09:35:00":
            orders_rec["o_0935"] = order(code, 1000)
        elif hms == "09:40:00":
            orders_rec["o_0940"] = order(code, 500)
            orders_rec["lmt_0940"] = order(code, 500, style=LimitOrderStyle(4.02))

    eng = BacktestEngine(
        start_date=day,
        end_date=day,
        frequency="5m",
        initial_cash=100000.0,
        strict_data=True,
        initialize=lambda ctx: (
            set_option("use_real_price", True),
            set_slippage(FixedSlippage(0.0)),
            set_order_cost(OrderCost(0, 0, 0.0001, 0.0001, 1.0), type="fund"),
        ),
        handle_data=on_5m,
    )
    eng.run()

    assert [c for c in spy.price_calls if c["frequency"] in ("minute", "1m")] == []
    assert orders_rec["o_0935"].status == OrderStatus.filled and orders_rec["o_0935"].filled == 1000
    # 09:40 零量 5m bar 绝不借全天量成交：市价取消，限价挂起并在 09:45 恢复有量后成交
    assert orders_rec["o_0940"].status == OrderStatus.canceled and orders_rec["o_0940"].filled == 0
    assert orders_rec["o_0940"].extra.get("cancel_reason") == "missing_or_zero_volume_minute"
    assert orders_rec["lmt_0940"].status == OrderStatus.filled and orders_rec["lmt_0940"].filled == 500
    lmt_trades = [t for t in eng.trades if t.order_id == orders_rec["lmt_0940"].order_id]
    assert len(lmt_trades) == 1 and lmt_trades[0].time == dt_mod.datetime(2025, 1, 2, 9, 45, 0)
    assert eng.context.portfolio.locked_cash == pytest.approx(0.0, abs=1e-6)


def test_ce4_t0_force_close_same_timestamp_other_symbol_and_single_recovery(tmp_path):
    """CE-4: 11:29:00 同戳另一标的先到不抢跑，零买盘拒单不吃旧价，恢复只平一次且不改无关回调顺序。"""
    day, etf, idx = "2025-01-02", "513310.XSHG", "000300.XSHG"

    def _tk(code: str, hms: str, cur: float, a1p: float, a1v: float, b1p: float, b1v: float) -> Dict[str, Any]:
        return {
            "canonical_code": code,
            "trade_time": f"{day} {hms}",
            "trade_date": day,
            "current": cur,
            "high": cur,
            "low": cur,
            "volume": 10000.0,
            "money": 10000.0 * cur,
            "a1_p": a1p,
            "a1_v": a1v,
            "b1_p": b1p,
            "b1_v": b1v,
            "high_limit": 1.1 if code == etf else 0.0,
            "low_limit": 0.9 if code == etf else 0.0,
        }

    _seed_workspace(
        tmp_path,
        [day],
        [(idx, "index", "XSHG", "2005-01-01"), (etf, "fund", "XSHG", "2022-01-01")],
        [
            _bar_1d(etf, day, open_p=1.0, low=0.98, close=1.01, vol=1000000.0, hi_lim=1.1, lo_lim=0.9),
            _bar_1d(idx, day, open_p=4000.0, low=3980.0, close=4020.0, vol=10000000.0, hi_lim=None, lo_lim=None),
        ],
        ticks=[
            _tk(etf, "09:35:00", 1.000, 1.001, 5000.0, 1.000, 5000.0),
            _tk(etf, "09:35:06", 1.004, 1.005, 5000.0, 1.004, 5000.0),
            _tk(idx, "11:29:00", 4010.0, 0.0, 0.0, 0.0, 0.0),  # 同戳先到，不得抢跑强平 ETF
            _tk(etf, "11:29:00", 1.008, 1.009, 5000.0, 0.0, 0.0),  # 零买盘，不得吃 1.004 旧价
            _tk(etf, "11:29:03", 1.007, 1.008, 5000.0, 1.007, 5000.0),  # 恢复买盘 -> 重试清仓
            _tk(etf, "11:29:06", 1.008, 1.009, 5000.0, 1.008, 5000.0),  # 已清仓不得再发强平
        ],
    )
    set_data_provider(LocalBulletDataProvider({"workspace_root": str(tmp_path)}))
    events: List[str] = []

    def init(ctx: Any) -> None:
        set_security_tplus_resolver(lambda s, d, i, p: 0 if s == etf else None)
        subscribe([idx, etf], "tick")
        set_option("use_real_price", True)
        set_option("tick_orderbook_matching", True)
        set_option("tick_orderbook_depth_ratio", 1.0)
        set_option("tick_extra_slippage", 0.0)
        set_option("t0_intraday_force_close", {"am_cutoff": "11:29:00", "pm_cutoff": "14:56:00"})
        set_order_cost(OrderCost(0, 0, 0.0, 0.0, 0.0), type="fund")
        run_daily(lambda c: events.append("sched@11:29:00"), time="11:29")

    def on_tick(ctx: Any, tick: Any) -> None:
        hms = tick.datetime.strftime("%H:%M:%S")
        events.append(f"tick:{tick.code}@{hms}")
        if tick.code == etf and hms == "09:35:00":
            order(etf, 500)

    eng = BacktestEngine(
        start_date=day,
        end_date=day,
        frequency="tick",
        initial_cash=100000.0,
        initialize=init,
        handle_tick=on_tick,
    )
    eng.run()

    assert events.index("sched@11:29:00") < events.index(f"tick:{idx}@11:29:00") < events.index(f"tick:{etf}@11:29:00")
    fc_orders = [o for o in eng.orders.values() if (o.extra or {}).get("force_close_reason") == "t0_intraday_am_cutoff"]
    assert len(fc_orders) == 2
    assert fc_orders[0].status == OrderStatus.rejected and fc_orders[0].extra.get("rejection_reason") == "missing_bbo"
    assert fc_orders[1].status == OrderStatus.filled and fc_orders[1].price == pytest.approx(1.007)
    assert eng.context.portfolio.positions == {}
    assert all(abs(t.price - 1.004) > 1e-9 for t in eng.trades)
    assert len([t for t in eng.trades if t.amount < 0]) == 1
