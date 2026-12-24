"""
作者 BruceLee
文件职责:
    验证 Tick 回放模式下 get_current_data 的涨跌停/停牌元数据补齐、
    早盘集合竞价 09:25 前 day_open 防泄露保护、volume=0 早盘竞价 tick 指示量提取，
    以及集合竞价/五档盘口相对滑点配置。
"""

from __future__ import annotations

from datetime import date, datetime, time as Time
from typing import Any, Dict, List

import pandas as pd
import pytest

from bullet_trade.core import api as core_api
from bullet_trade.core.engine import BacktestEngine
from bullet_trade.core.models import Context, OrderStatus, Portfolio, Position
from bullet_trade.core.orders import LimitOrderStyle, MarketOrderStyle, order
from bullet_trade.core.scheduler import run_daily, unschedule_all
from bullet_trade.core.settings import OrderCost, reset_settings, set_option, set_order_cost
from bullet_trade.data import api as data_api
from bullet_trade.data.tick_replay import TickDataMissingError, TickDayStream

STOCK_A = "000001.XSHE"
STOCK_B = "600000.XSHG"
DAY = date(2024, 5, 6)
TRADE_DAY = datetime(2024, 5, 6)
PERIODS = [(Time(9, 15), Time(11, 30)), (Time(13, 0), Time(15, 0))]


@pytest.fixture(autouse=True)
def _reset_env():
    reset_settings()
    unschedule_all()
    yield
    reset_settings()
    unschedule_all()


def _make_engine(cash: float = 300_000.0) -> BacktestEngine:
    engine = BacktestEngine(
        start_date=DAY.isoformat(),
        end_date=DAY.isoformat(),
        initial_cash=cash,
        frequency="tick",
    )
    engine.context = Context(
        portfolio=Portfolio(
            total_value=cash,
            available_cash=cash,
            transferable_cash=cash,
            starting_cash=cash,
        ),
        current_dt=TRADE_DAY,
    )
    return engine


def _make_stream(code: str, rows: List[Dict[str, Any]]) -> TickDayStream:
    return TickDayStream(code, DAY, pd.DataFrame(rows))


def test_tick_current_data_exposes_limits_paused_and_hides_pre_open_day_open(monkeypatch):
    """验证 09:24:45 与盘中均返回涨跌停和停牌，且 09:25 前不泄露当日开盘价。"""
    engine = _make_engine()
    set_option("tick_call_auction_queue", True)
    set_option("tick_orderbook_matching", True)
    set_option("avoid_future_data", True)

    daily_map = {
        STOCK_A: pd.DataFrame(
            {"open": [10.50], "high_limit": [11.00], "low_limit": [9.00], "paused": [0]},
            index=pd.to_datetime([DAY]),
        ),
        STOCK_B: pd.DataFrame(
            {"open": [8.00], "high_limit": [8.80], "low_limit": [7.20], "paused": [1]},
            index=pd.to_datetime([DAY]),
        ),
    }

    monkeypatch.setattr(
        "bullet_trade.core.engine.api_get_price",
        lambda security, **kwargs: daily_map[security],
    )
    streams = {
        STOCK_A: _make_stream(
            STOCK_A,
            [
                {
                    "time": 20240506092442.0,
                    "current": 0.0,
                    "volume": 0.0,
                    "b1_p": 10.45,
                    "b1_v": 120000.0,
                    "a1_p": 10.45,
                    "a1_v": 120000.0,
                },
                {
                    "time": 20240506093003.0,
                    "current": 10.60,
                    "volume": 200000.0,
                    "b1_p": 10.59,
                    "b1_v": 50000.0,
                    "a1_p": 10.60,
                    "a1_v": 50000.0,
                },
            ],
        ),
        STOCK_B: _make_stream(
            STOCK_B,
            [
                {
                    "time": 20240506093003.0,
                    "current": 0.0,
                    "volume": 0.0,
                    "b1_p": 0.0,
                    "b1_v": 0.0,
                    "a1_p": 0.0,
                    "a1_v": 0.0,
                }
            ],
        ),
    }
    monkeypatch.setattr(
        "bullet_trade.core.engine.load_tick_day",
        lambda code, day, loader=None, required=True: streams[code],
    )

    observed: Dict[str, Any] = {}

    def on_pre_auction(context):
        cd = data_api.get_current_data()
        a = cd[STOCK_A]
        b = cd[STOCK_B]
        observed["pre_a"] = (a.high_limit, a.low_limit, a.paused, a.day_open)
        observed["pre_b"] = (b.high_limit, b.low_limit, b.paused, b.day_open)

    def on_tick(context, tick):
        if tick.code == STOCK_A and context.current_dt.time() >= Time(9, 30, 0):
            a = data_api.get_current_data()[STOCK_A]
            observed["open_a"] = (a.high_limit, a.low_limit, a.paused, a.day_open)

    engine.before_trading_start_func = lambda ctx: core_api.subscribe([STOCK_A, STOCK_B], "tick")
    engine.handle_tick_func = on_tick
    run_daily(on_pre_auction, time="09:24:45")

    engine._run_trading_day(TRADE_DAY, PERIODS)

    assert observed["pre_a"] == (11.0, 9.0, False, 0.0)
    assert observed["pre_b"] == (8.8, 7.2, True, 0.0)
    assert observed["open_a"] == (11.0, 9.0, False, 10.5)
    assert engine._call_auction_indicative_volume[STOCK_A] == pytest.approx(120000.0)


def test_call_auction_extra_slippage_and_relative_orderbook_slippage(monkeypatch):
    """验证集合竞价额外相对滑点与连续五档相对滑点均按方向准确生效。"""
    engine = _make_engine(cash=200_000.0)
    set_option("use_real_price", True)
    set_option("tick_call_auction_queue", True)
    set_option("tick_call_auction_strict_crossing", True)
    set_option("tick_call_auction_extra_slippage", 0.001)  # 10 bp
    set_option("tick_call_auction_extra_slippage_mode", "relative")
    set_option("tick_orderbook_matching", True)
    set_option("tick_extra_slippage", 0.002)  # 20 bp
    set_option("tick_extra_slippage_mode", "relative")
    set_order_cost(
        OrderCost(open_tax=0.0, close_tax=0.0, open_commission=0.0, close_commission=0.0, min_commission=0.0),
        type="stock",
    )

    monkeypatch.setattr(
        "bullet_trade.core.engine.api_get_price",
        lambda security, **kwargs: pd.DataFrame(
            {"open": [10.00], "high_limit": [11.00], "low_limit": [9.00], "paused": [0]},
            index=pd.to_datetime([DAY]),
        ),
    )
    monkeypatch.setattr(
        "bullet_trade.core.engine._data_api_get_call_auction",
        lambda code, **kwargs: pd.DataFrame(
            [{"code": code, "current": 10.00, "volume": 500_000.0}]
        ),
    )
    monkeypatch.setattr("bullet_trade.core.engine.get_security_info", lambda code: {"type": "stock"})
    monkeypatch.setattr(engine, "_infer_tplus_from_info", lambda info: 0)

    stream = _make_stream(
        STOCK_A,
        [
            {
                "time": 20240506092442.0,
                "current": 0.0,
                "volume": 0.0,
                "b1_p": 10.00,
                "b1_v": 200_000.0,
                "a1_p": 10.00,
                "a1_v": 200_000.0,
            },
            {
                "time": 20240506093003.0,
                "current": 10.00,
                "volume": 600_000.0,
                "b1_p": 10.00,
                "b1_v": 100_000.0,
                "a1_p": 10.01,
                "a1_v": 100_000.0,
            },
        ],
    )
    monkeypatch.setattr(
        "bullet_trade.core.engine.load_tick_day",
        lambda code, day, loader=None, required=True: stream,
    )

    placed_orders: List[Any] = []

    def submit_buy(context):
        placed_orders.append(order(STOCK_A, 1000, LimitOrderStyle(10.20)))

    def on_tick(context, tick):
        if context.current_dt.time() >= Time(9, 30, 0) and len(placed_orders) == 1:
            placed_orders.append(order(STOCK_A, -1000, LimitOrderStyle(9.50)))

    engine.before_trading_start_func = lambda ctx: core_api.subscribe(STOCK_A, "tick")
    engine.handle_tick_func = on_tick
    run_daily(submit_buy, time="09:24:45")

    engine._run_trading_day(TRADE_DAY, PERIODS)

    assert len(engine.trades) == 2
    buy_trade, sell_trade = engine.trades
    assert buy_trade.amount == 1000
    assert buy_trade.price == pytest.approx(10.00 * 1.001)
    assert sell_trade.amount == -1000
    assert sell_trade.price == pytest.approx(10.00 * (1.0 - 0.002))
    assert placed_orders[0].status == OrderStatus.filled
    assert placed_orders[1].status == OrderStatus.filled


def test_suspended_stock_without_ticks_skips_stream_while_active_missing_raises(monkeypatch):
    """验证全天停牌标的缺 tick 时跳过流加载且保留 paused=True；非停牌缺 tick 仍严格报错。"""

    engine = _make_engine()
    set_option("tick_call_auction_queue", True)
    set_option("tick_orderbook_matching", True)

    daily_map = {
        STOCK_A: pd.DataFrame(
            {"open": [10.0], "high_limit": [10.0], "low_limit": [10.0], "paused": [1]},
            index=pd.to_datetime([DAY]),
        ),
        STOCK_B: pd.DataFrame(
            {"open": [8.0], "high_limit": [8.8], "low_limit": [7.2], "paused": [0]},
            index=pd.to_datetime([DAY]),
        ),
    }
    monkeypatch.setattr(
        "bullet_trade.core.engine.api_get_price",
        lambda security, **kwargs: daily_map[security],
    )

    def fake_missing(code, day, loader=None, required=True):
        raise TickDataMissingError(f"{code} 在 {day.isoformat()} 缺少 tick 数据")

    monkeypatch.setattr("bullet_trade.core.engine.load_tick_day", fake_missing)

    observed = {}
    engine.before_trading_start_func = lambda ctx: core_api.subscribe(STOCK_A, "tick")
    run_daily(
        lambda ctx: observed.update({"paused": data_api.get_current_data()[STOCK_A].paused}),
        time="09:24:45",
    )
    engine._run_trading_day(TRADE_DAY, PERIODS)
    assert observed["paused"] is True

    # 非停牌标的缺 tick 必须继续抛出 TickDataMissingError
    engine2 = _make_engine()
    engine2.before_trading_start_func = lambda ctx: core_api.subscribe(STOCK_B, "tick")
    with pytest.raises(TickDataMissingError, match=STOCK_B):
        engine2._run_trading_day(TRADE_DAY, PERIODS)


def test_local_provider_get_ticks_parses_mixed_second_and_millisecond_trade_time():
    """验证 LocalBulletDataProvider.get_ticks 可解析混含整秒与毫秒的 trade_time。"""
    from bullet_trade.data.providers.local import LocalBulletDataProvider

    class _DummyLocal:
        def query(self, **kwargs):
            return pd.DataFrame(
                [
                    {"canonical_code": STOCK_A, "trade_time": "2024-05-06 09:24:42", "current": 10.0},
                    {"canonical_code": STOCK_A, "trade_time": "2024-05-06 09:30:03.700", "current": 10.1},
                ]
            )

    provider = LocalBulletDataProvider.__new__(LocalBulletDataProvider)
    provider.local = _DummyLocal()
    provider.strict = False
    provider._manifest_id = "test-manifest"
    provider.manifest_id = "test-manifest"
    out = provider.get_ticks(STOCK_A, start_dt="2024-05-06 09:15:00", end_dt="2024-05-06 15:00:00", df=True)
    assert len(out) == 2
    assert list(out["current"]) == [10.0, 10.1]
    assert out["time"].iloc[1] > out["time"].iloc[0]


@pytest.mark.parametrize("style", [LimitOrderStyle, MarketOrderStyle])
@pytest.mark.parametrize("mode,slip", [("relative", 0.003), ("absolute", 0.03)])
@pytest.mark.parametrize(
    "quantity,limit,upper,lower,expected",
    [
        (1000, 10.01, 11.00, 9.00, 10.01),
        (1000, 10.20, 10.01, 9.00, 10.01),
        (-1000, 9.99, 11.00, 9.00, 9.99),
        (-1000, 9.80, 11.00, 9.99, 9.99),
        (1000, 10.00, 11.00, 9.00, None),
        (-1000, 10.00, 11.00, 9.00, None),
    ],
)
def test_auction_slippage_respects_limits_and_cash(
    monkeypatch, style, mode, slip, quantity, limit, upper, lower, expected
):
    """用限价及带保护价的市价单跑指定方向和滑点，核对成交、持仓与现金，未穿价不成交。"""
    cash = 10_010.0
    engine = _make_engine(cash=cash)
    portfolio = engine.context.portfolio
    if quantity < 0:
        portfolio.positions[STOCK_A] = Position(
            STOCK_A, total_amount=1000, closeable_amount=1000, avg_cost=10.0, price=10.0, value=10000.0
        )
    set_option("use_real_price", True)
    set_option("tick_call_auction_queue", True)
    set_option("tick_call_auction_strict_crossing", True)
    set_option("tick_call_auction_extra_slippage", slip)
    set_option("tick_call_auction_extra_slippage_mode", mode)
    set_order_cost(
        OrderCost(open_tax=0, close_tax=0, open_commission=0, close_commission=0, min_commission=0),
        type="stock",
    )
    monkeypatch.setattr("bullet_trade.core.engine.get_security_info", lambda code: {"type": "stock"})
    monkeypatch.setattr(
        "bullet_trade.core.engine.api_get_price",
        lambda **kwargs: pd.DataFrame(
            {"open": [10.0], "high_limit": [upper], "low_limit": [lower], "paused": [0]},
            index=pd.to_datetime([DAY]),
        ),
    )
    monkeypatch.setattr(
        "bullet_trade.core.engine._data_api_get_call_auction",
        lambda code, **kwargs: pd.DataFrame([{"code": code, "current": 10.0, "volume": 500_000}]),
    )
    stream = _make_stream(STOCK_A, [{"time": 20240506092442.0, "current": 10.0, "volume": 200_000}])
    monkeypatch.setattr("bullet_trade.core.engine.load_tick_day", lambda code, day: stream)
    placed = []
    engine.before_trading_start_func = lambda ctx: core_api.subscribe(STOCK_A, "tick")
    run_daily(lambda ctx: placed.append(order(STOCK_A, quantity, style(limit))), time="09:24:45")
    engine._run_trading_day(TRADE_DAY, PERIODS)

    assert len(placed) == 1
    if expected is None:
        assert not engine.trades
        assert portfolio.available_cash == cash
        assert placed[0].extra["cancel_reason"] == "limit_not_crossed"
        return
    assert placed[0].status == OrderStatus.filled
    assert len(engine.trades) == 1
    trade = engine.trades[0]
    assert placed[0].price == placed[0].extra["fill_price"] == trade.price
    assert placed[0].filled == abs(quantity)
    assert trade.amount == quantity
    assert trade.price == pytest.approx(expected)
    assert portfolio.available_cash == pytest.approx(cash - quantity * expected)
    if quantity > 0:
        assert portfolio.positions[STOCK_A].total_amount == quantity
    else:
        assert STOCK_A not in portfolio.positions


@pytest.mark.parametrize("auction", [False, True])
@pytest.mark.parametrize("raw", [True, 1, "1", " True ", "1.0"])
def test_confirmed_suspension_skips_missing_stream(monkeypatch, auction, raw):
    """按请求字段返回当日停牌证据，普通和竞价模式均保留停牌状态且不产生交易。"""
    engine = _make_engine()
    set_option("tick_call_auction_queue", auction)
    daily = pd.DataFrame(
        {"open": [10.0], "high_limit": [11.0], "low_limit": [9.0], "paused": [raw]},
        index=pd.to_datetime([DAY]),
    )
    monkeypatch.setattr("bullet_trade.core.engine.api_get_price", lambda **kw: daily[kw["fields"]])
    monkeypatch.setattr("bullet_trade.core.engine.load_tick_day", lambda code, day: None)
    engine.before_trading_start_func = lambda ctx: core_api.subscribe(STOCK_A, "tick")
    observed = []
    run_daily(lambda ctx: observed.append(data_api.get_current_data()[STOCK_A].paused), time="09:30")
    engine._run_trading_day(TRADE_DAY, PERIODS)
    assert observed == [True]
    assert not engine.trades


@pytest.mark.parametrize("raw", [False, 0, "False", "0", "unknown", "nan", -1, 2, None, pd.NA])
def test_unconfirmed_pause_never_hides_missing_ticks(monkeypatch, raw):
    """传入交易中、空值或未知标记，快照不能误报停牌，缺行情必须透传原异常。"""
    stream = _make_stream(STOCK_A, [{"time": 20240506093000.0, "current": 10.0, "paused": raw}])
    assert stream.peek().paused is False
    engine = _make_engine()
    set_option("tick_orderbook_matching", True)
    monkeypatch.setattr(
        "bullet_trade.core.engine.api_get_price",
        lambda **kw: pd.DataFrame({"open": [10.0], "paused": [raw]}, index=pd.to_datetime([DAY])),
    )

    def missing(code, day):
        """按证券和日期模拟缺少逐笔行情，抛出指定异常供上层验证。"""
        raise TickDataMissingError(f"missing {code} {day}")

    monkeypatch.setattr("bullet_trade.core.engine.load_tick_day", missing)
    with pytest.raises(TickDataMissingError, match="missing " + STOCK_A):
        engine._load_tick_stream(STOCK_A, DAY)


@pytest.mark.parametrize("proof", ["today", "yesterday", "missing", "unavailable"])
def test_intraday_suspension_check_reads_only_current_day_flag(monkeypatch, proof):
    """模拟盘中缺流，只有当日停牌可跳过，旧证据和读取失败均不得吞错或缓存价格。"""
    engine = _make_engine()
    engine._tick_delivery_started = True
    queries = []

    def daily(**kwargs):
        """记录行情请求，按样本返回可能带额外列的日线或抛出数据源异常。"""
        queries.append(kwargs)
        if proof == "unavailable":
            raise ValueError("paused unavailable")
        stamp = "2024-05-05" if proof == "yesterday" else DAY
        data = {"open": [99.0], "high_limit": [109.0]}
        if proof != "missing":
            data["paused"] = ["True"]
        return pd.DataFrame(data, index=pd.to_datetime([stamp]))

    monkeypatch.setattr("bullet_trade.core.engine.api_get_price", daily)
    monkeypatch.setattr("bullet_trade.core.engine.load_tick_day", lambda code, day: None)
    if proof == "today":
        assert engine._load_tick_stream(STOCK_A, DAY) is None
        assert engine._tick_paused_skipped == {STOCK_A}
    else:
        with pytest.raises(TickDataMissingError, match=STOCK_A):
            engine._load_tick_stream(STOCK_A, DAY)
        assert not engine._tick_paused_skipped
    assert len(queries) == 1
    assert queries[0]["fields"] == ["paused"]
    assert queries[0]["start_date"] == queries[0]["end_date"] == DAY
    assert not engine._tick_day_open_prices and not engine._tick_day_limits
