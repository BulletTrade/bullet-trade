"""作者：BruceLee。

职责：日频回测开盘时刻（09:30）无未来函数撮合依据回归。
输入：内存日线、集合竞价与真实订单 API；输出：pytest 断言。不连网。
约定：日频开盘仅使用届时可知的官方集合竞价或当日日线 open/paused + 严格前日量，
绝不读取 09:31 首分钟高低量与当日日终量；停牌与零量集合竞价仍阻止市价成交并保留限价挂单。
"""

from datetime import date, datetime
from types import SimpleNamespace

import pandas as pd
import pytest

from bullet_trade.core.models import OrderStatus
from bullet_trade.core.orders import LimitOrderStyle, order
from bullet_trade.core.settings import reset_settings, set_option
from tests.unit.test_equity_pending_matching import CODE, market  # noqa: F401

PREV_DAY = date(2026, 9, 15)
DAY = datetime(2026, 9, 16)


def _install(
    monkeypatch,
    engine,
    *,
    day_open,
    prior_volume=500_000,
    day_paused=False,
    auction_rows=None,
    future_first_open=9.99,
    future_first_volume=999_999,
):
    """装配内存 provider：提供当日日线、前日日线、可选集合竞价与未来 09:31 扰动分钟。"""
    calls = []

    def visible(**kwargs):
        assert kwargs["end_date"] <= engine.context.current_dt
        return pd.DataFrame()

    def provider(**kwargs):
        calls.append(kwargs)
        freq = kwargs.get("frequency")
        if freq == "minute":
            first = DAY.replace(hour=9, minute=31)
            return pd.DataFrame(
                {
                    "open": [future_first_open],
                    "high": [future_first_open],
                    "low": [future_first_open],
                    "close": [future_first_open],
                    "volume": [future_first_volume],
                },
                index=[pd.Timestamp(first)],
            )
        req_day = pd.Timestamp(kwargs["end_date"]).date()
        if req_day == PREV_DAY:
            return pd.DataFrame(
                {"volume": [prior_volume], "paused": [False]},
                index=[pd.Timestamp(PREV_DAY)],
            )
        return pd.DataFrame(
            {"open": [day_open], "paused": [day_paused]},
            index=[pd.Timestamp(DAY.date())],
        )

    def get_call_auction(security, start_date=None, end_date=None):
        calls.append(
            {
                "api": "call_auction",
                "security": security,
                "start_date": start_date,
                "end_date": end_date,
            }
        )
        if not auction_rows:
            return pd.DataFrame()
        return pd.DataFrame(auction_rows)

    monkeypatch.setattr("bullet_trade.core.engine.api_get_price", visible)
    monkeypatch.setattr(
        "bullet_trade.core.engine.get_data_provider",
        lambda: SimpleNamespace(get_price=provider, get_call_auction=get_call_auction),
    )
    return calls


def _open(engine):
    engine.frequency = "day"
    engine.context.current_dt = DAY.replace(hour=9, minute=30)
    engine.context.previous_date = PREV_DAY
    engine.context.portfolio.available_cash = 1_000_000


def test_daily_open_market_order_fills_at_first_minute_open(market, monkeypatch):
    """验证日频 09:30 开盘按真实日线开盘价/集合竞价与前日量成交，未来 09:31 分钟扰动零影响。"""
    reset_settings()
    try:
        engine, quote, _ = market
        _open(engine)
        quote.last_price = 2.25
        set_option("order_volume_ratio", 0.1)
        calls = _install(
            monkeypatch,
            engine,
            day_open=2.2,
            prior_volume=10_000,
            future_first_open=9.99,
            future_first_volume=999_999,
        )
        ticket = order(CODE, 2000)
        engine._process_orders(engine.context.current_dt)
        # 按严格前日量 10000*0.1=1000 限量、按当日日线开盘价 2.2 成交，绝不读 09:31 分钟
        assert ticket.filled == 1000
        assert engine.trades[0].price == pytest.approx(2.2)
        assert engine.trades[0].time == engine.context.current_dt
        assert not any(call.get("frequency") == "minute" for call in calls)
    finally:
        reset_settings()


def test_daily_open_uses_visible_call_auction_and_ignores_same_day_1500_auction(market, monkeypatch):
    """验证官方集合竞价仅取当日 <= 当前时刻的早盘竞价，同日 15:00 尾盘竞价绝不误用。"""
    reset_settings()
    try:
        engine, quote, _ = market
        _open(engine)
        quote.last_price = 2.2
        set_option("order_volume_ratio", 0.1)
        calls = _install(
            monkeypatch,
            engine,
            day_open=2.2,
            prior_volume=500_000,
            auction_rows=[
                {
                    "canonical_code": CODE,
                    "trade_date": "2026-09-16",
                    "trade_time": "2026-09-16 09:25:00",
                    "current": 2.21,
                    "volume": 1000,
                },
                {
                    "canonical_code": CODE,
                    "trade_date": "2026-09-16",
                    "trade_time": "2026-09-16 15:00:00",
                    "current": 2.50,
                    "volume": 8000,
                },
            ],
        )
        ticket = order(CODE, 1000)
        engine._process_orders(engine.context.current_dt)
        assert ticket.filled == 100
        assert engine.trades[0].price == pytest.approx(2.21)
        assert not any(call.get("frequency") == "minute" for call in calls)
    finally:
        reset_settings()


@pytest.mark.parametrize("halt_mode", ["zero_call_auction", "daily_paused"])
def test_daily_open_halted_first_minute_cancels_market_and_keeps_limit(market, monkeypatch, halt_mode):
    """验证集合竞价零量或日线明确停牌时，开盘市价单取消且限价单保持挂起。"""
    reset_settings()
    try:
        engine, quote, _ = market
        _open(engine)
        if halt_mode == "zero_call_auction":
            _install(
                monkeypatch,
                engine,
                day_open=2.304,
                auction_rows=[
                    {
                        "canonical_code": CODE,
                        "trade_date": "2026-09-16",
                        "trade_time": "2026-09-16 09:25:00",
                        "current": 2.304,
                        "volume": 0,
                    }
                ],
            )
        else:
            quote.paused = True
            _install(monkeypatch, engine, day_open=2.304, day_paused=True)
        ticket = order(CODE, 1000)
        pending = order(CODE, 1000, style=LimitOrderStyle(2.30))
        engine._process_orders(engine.context.current_dt)
        assert not engine.trades
        assert ticket.status == OrderStatus.canceled
        assert pending.status == OrderStatus.open
    finally:
        reset_settings()


def test_minute_frequency_open_time_keeps_original_rule(market, monkeypatch):
    """验证分钟频回测 09:30 尚无已完成分钟线时沿用原规则取消且不偷读 09:31。"""
    reset_settings()
    try:
        engine, _, _ = market
        _open(engine)
        engine.frequency = "minute"
        calls = _install(monkeypatch, engine, day_open=2.2, prior_volume=500_000)
        ticket = order(CODE, 1000)
        engine._process_orders(engine.context.current_dt)
        assert not engine.trades and ticket.status == OrderStatus.canceled
        assert not any(call.get("frequency") == "minute" for call in calls)
    finally:
        reset_settings()
