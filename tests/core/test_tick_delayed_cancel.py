"""作者: BruceLee。
文件职责: 验证 Tick 延迟订单撤销和到时撤单先于撮合的回放契约。
主要输入: 合成证券、五档盘口、定时任务和策略委托。
主要输出: 订单/成交查询、队列状态、资金和持仓守恒断言。
上下游关系: 通过策略公开 API 与 BacktestEngine 的真实 Tick 时间轴协作。
环境约定: 本地内存行情与固定费用，不访问外部数据源或券商。
"""

from datetime import date, datetime, time, timedelta

import pandas as pd
import pytest

from bullet_trade.core.api import (
    cancel_all_orders,
    cancel_order,
    get_open_orders,
    get_orders,
    get_trades,
    order,
    run_daily,
    set_option,
    unschedule_all,
)
from bullet_trade.core.engine import BacktestEngine
from bullet_trade.core.models import Context, Order, OrderStatus, Portfolio, Position
from bullet_trade.data.tick_replay import TickDayStream

CODE = "000000.XSHE"
DAY = date(2025, 1, 2)
START = datetime(2025, 1, 2, 9, 35)
CASH = 100000.0
MARKET_PERIODS = [(time(9, 30), time(11, 30)), (time(13), time(15))]


@pytest.fixture
def replay(monkeypatch):
    """输入 pytest 补丁，返回构建离线回放的函数；用例结束清理定时任务。"""
    unschedule_all()
    set_option("tick_orderbook_matching", True)
    set_option("tick_order_delay_seconds", 3)
    set_option("order_match_mode", "immediate")
    monkeypatch.setattr("bullet_trade.core.engine.api_get_price", lambda **kwargs: pd.DataFrame())
    monkeypatch.setattr("bullet_trade.core.engine.get_security_info", lambda code: {})

    def build(offsets, handle_tick):
        """输入秒偏移和策略回调，返回具有合成盘口的引擎；不启动回放。"""
        engine = BacktestEngine(frequency="tick", handle_tick=handle_tick)
        engine.context = Context(
            portfolio=Portfolio(
                total_value=CASH,
                available_cash=CASH,
                transferable_cash=CASH,
                starting_cash=CASH,
            ),
            current_dt=datetime.combine(DAY, time()),
        )
        frames = []
        for offset in offsets:
            stamp = START + timedelta(seconds=offset)
            frames.append(
                {
                    "time": float(stamp.strftime("%Y%m%d%H%M%S")),
                    "current": 10.0,
                    "a1_p": 10.0,
                    "a1_v": 10000,
                    "b1_p": 10.0,
                    "b1_v": 10000,
                    "volume": 10000,
                    "high_limit": 11.0,
                    "low_limit": 9.0,
                }
            )
        stream = TickDayStream(CODE, DAY, pd.DataFrame(frames))
        monkeypatch.setattr("bullet_trade.core.engine.load_tick_day", lambda *args: stream)
        monkeypatch.setattr(engine, "_infer_security_category", lambda *args: "stock")
        monkeypatch.setattr(engine, "_infer_tplus_from_info", lambda *args: 0)
        monkeypatch.setattr(engine, "_get_order_cost_config", lambda *args: None)
        monkeypatch.setattr(engine, "_load_corporate_actions", lambda *args, **kwargs: [])
        monkeypatch.setattr(engine, "_apply_slippage_price", lambda price, *args: price)
        engine.register_backtest_tick_subscription(CODE)
        return engine

    yield build
    unschedule_all()


@pytest.mark.parametrize(
    "cancel_at,next_tick,expected",
    [
        (START + timedelta(seconds=2), 2, OrderStatus.canceled),
        ((START + timedelta(seconds=3)).isoformat(), 3, OrderStatus.canceled),
        ("2025-01-02T01:35:03Z", 3, OrderStatus.canceled),
        (START + timedelta(seconds=4), 300, OrderStatus.canceled),
        (START + timedelta(seconds=4), 3, OrderStatus.filled),
        (None, 300, OrderStatus.filled),
        ("invalid", 3, OrderStatus.canceled),
    ],
)
def test_deadline_before_matching_and_callback(replay, cancel_at, next_tick, expected):
    """输入撤单时刻和后续 Tick，验证到时/同刻撤单、断流恢复、正常成交和回调可见性。"""
    orders = []
    seen = []

    def handle_tick(context, tick):
        """首帧下买单并设置额外字段，后续记录订单、公有查询及账本快照。"""
        if not orders:
            placed = order(CODE, 100)
            if cancel_at is not None:
                placed.extra["tick_cancel_at"] = cancel_at
            orders.append(placed)
            seen.append((placed.status, placed.order_id in get_open_orders()))
        else:
            placed = orders[0]
            seen.append((placed.status, placed.order_id in get_open_orders()))

    engine = replay([0, next_tick, next_tick + 1], handle_tick)
    engine._run_trading_day(datetime.combine(DAY, time()), MARKET_PERIODS)

    placed = orders[0]
    assert seen[0] == (OrderStatus.open, True)
    assert seen[1:] == [(expected, False), (expected, False)]
    assert placed.status == expected
    assert engine.get_orders(order_id=placed.order_id)[placed.order_id] is placed
    assert engine._delayed_tick_orders == []
    if expected == OrderStatus.canceled:
        assert placed.extra["cancel_reason"] == (
            "invalid_tick_cancel_at" if cancel_at == "invalid" else "tick_cancel_at"
        )
        assert placed.filled == 0
        assert engine.trades == []
        assert engine.context.portfolio.available_cash == CASH
        assert engine.context.portfolio.locked_cash == 0
        assert not engine.context.portfolio.positions
        assert engine.context.portfolio.total_value == CASH
    else:
        assert placed.filled == 100
        assert len(engine.trades) == 1
        trade = engine.trades[0]
        assert trade.time == START + timedelta(seconds=next_tick)
        assert engine.context.portfolio.positions[CODE].total_amount == 100
        assert engine.context.portfolio.available_cash == pytest.approx(
            CASH - trade.amount * trade.price - trade.commission - trade.tax
        )


def test_expiry_in_gap_at_scheduled_callback_and_day_end(replay):
    """无 Tick 的调度事件可见到时撤单；无指定时刻的延迟单日终照常取消。"""
    orders = []
    observed = []

    def handle_tick(context, tick):
        """首帧提交带截止时刻及不带截止时刻的委托，无返回。"""
        if not orders:
            orders.append(order(CODE, 100, extra={"tick_cancel_at": START + timedelta(seconds=10)}))
            orders.append(order(CODE, 100))

    def scheduled(context):
        """记录定时回调可见的取消状态和未到盘后截止的普通延迟单。"""
        observed.append((orders[0].status, orders[1].status, tuple(get_open_orders())))

    run_daily(scheduled, time="09:36")
    engine = replay([0], handle_tick)
    engine._run_trading_day(datetime.combine(DAY, time()), MARKET_PERIODS)

    assert observed == [(OrderStatus.canceled, OrderStatus.open, (orders[1].order_id,))]
    assert orders[0].extra["cancel_reason"] == "tick_cancel_at"
    assert orders[1].status == OrderStatus.canceled
    assert orders[1].extra["cancel_reason"] == "day_expired"
    assert engine.trades == []
    assert not engine._delayed_tick_orders
    assert engine.context.portfolio.available_cash == CASH


def test_explicit_cancel_and_cancel_all_conserve_cash_shares_and_count(replay):
    """验证对象/ID 撤单、混合队列全撤的计数、重复撤单以及资金与可卖份额。"""
    orders = []
    results = []
    snapshots = []

    def handle_tick(context, tick):
        """首帧提交在途订单，次帧先撤再提交正常单，随后核对成交单撤销失败。"""
        if tick.datetime == START:
            orders.extend([order(CODE, 100), order(CODE, -100), order(CODE, 100)])
        elif tick.datetime == START + timedelta(seconds=1):
            snapshots.append(tuple(get_open_orders()))
            results.extend([cancel_order(orders[0]), cancel_order(orders[0].order_id)])
            results.extend([cancel_order(orders[1].order_id), cancel_order(orders[1])])
            set_option("order_match_mode", "bar_end")
            orders.append(order(CODE, 100))
            results.extend([cancel_all_orders(), cancel_all_orders()])
            snapshots.append((tuple(get_open_orders()), tuple(get_orders()), len(get_trades())))
            results.append(
                (
                    context.portfolio.available_cash,
                    context.portfolio.locked_cash,
                    context.portfolio.positions[CODE].closeable_amount,
                )
            )
            set_option("order_match_mode", "immediate")
            orders.append(order(CODE, 100))
        else:
            results.append(cancel_order(orders[-1]))

    engine = replay([0, 1, 4], handle_tick)
    engine.context.portfolio.positions[CODE] = Position(
        security=CODE, total_amount=100, closeable_amount=100, price=10.0, avg_cost=10.0
    )
    engine.context.portfolio.update_value()
    engine._run_trading_day(datetime.combine(DAY, time()), MARKET_PERIODS)

    assert snapshots[0] == tuple(o.order_id for o in orders[:3])
    assert results == [True, False, True, False, 2, 0, (CASH, 0, 100), False]
    assert snapshots[1] == ((), tuple(o.order_id for o in orders[:4]), 0)
    assert all(o.status == OrderStatus.canceled and o.filled == 0 for o in orders[:4])
    assert all(o.extra["cancel_reason"] == "user_cancel" for o in orders[:3])
    assert orders[-1].status == OrderStatus.filled
    assert len(engine.trades) == 1
    assert engine.trades[0].order_id == orders[-1].order_id
    assert engine.context.portfolio.positions[CODE].total_amount == 200
    assert engine.context.portfolio.locked_cash == 0
    assert not engine._delayed_tick_orders


def test_partial_or_terminal_state_in_delay_queue_is_preserved(replay):
    """部分成交延迟单撤销保持已成交事实，终态队列脏项不会重复撤销或撮合。"""
    engine = replay([0], None)
    partial = Order("partial", CODE, 200, filled=100, status=OrderStatus.filling, price=10)
    finished = Order("filled", CODE, 100, filled=100, status=OrderStatus.filled, price=10)
    for item in (partial, finished):
        engine._register_order(item)
        engine._delayed_tick_orders.append((START + timedelta(seconds=3), item))

    assert engine.cancel_pending_orders() == 1
    assert engine.cancel_pending_orders() == 0
    assert partial.status == OrderStatus.partly_canceled
    assert partial.filled == 100 and partial.price == 10
    assert finished.status == OrderStatus.filled
    assert finished.filled == 100 and finished.price == 10
    assert not engine._delayed_tick_orders
    assert not engine.get_open_orders()
    assert engine.context.portfolio.available_cash == CASH


def test_elapsed_deadline_at_submission_and_zero_delay_unchanged(replay):
    """指定已生效撤单时间的延迟单立即撤销，关闭报单延时时仍沿用普通 Tick 撮合。"""
    orders = []
    observed = []

    def handle_tick(context, tick):
        """首帧依次提交有报单延时和无报单延时的委托，记录返回时刻状态。"""
        if not orders:
            orders.append(order(CODE, 100, extra={"tick_cancel_at": START}))
            set_option("tick_order_delay_seconds", 0)
            orders.append(order(CODE, 100, extra={"tick_cancel_at": START}))
            observed.extend(o.status for o in orders)

    engine = replay([0, 3], handle_tick)
    engine._run_trading_day(datetime.combine(DAY, time()), MARKET_PERIODS)

    assert observed == [OrderStatus.canceled, OrderStatus.filled]
    assert orders[0].extra["cancel_reason"] == "tick_cancel_at"
    assert len(engine.trades) == 1
    assert engine.trades[0].order_id == orders[1].order_id
    assert engine.trades[0].time == START
