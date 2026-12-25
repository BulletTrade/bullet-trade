"""
作者: BruceLee
文件职责:
    验证 LiveEngine 原生高频 Tick 实盘底座的 4 项核心能力与验收标准：
    1. LiveTick 标准化与五档/扩展字段透传（与 BacktestEngine TickSnapshot 一致）；
    2. SerialTickDispatcher 严格串行保序、零重入并发压测、队列溢出/断流重订、
       回调异常处理与无死锁/无线程泄漏退出；
    3. LiveTickOrderManager 发送前 tick_cancel_at 过期作废、在途到期自动撤单、
       部分成交后撤余、手动撤单、不阻塞行情线程以及 RemoteSubmissionUnknownError 迟到认领；
    4. recovery_mode="broker_ledger" 权威账本恢复、解耦 DataProvider + Broker 组合，
       以及同一份 Tick 策略在 BacktestEngine 与 LiveEngine 下的一致性验证。

主要输入:
    合成推送行情流、隔离模拟券商与临时策略文件（无任何真实网络或生产依赖）。

主要输出:
    pytest 断言结果。

上下游关系:
    测试 bullet_trade.core.live_tick_runtime 与 bullet_trade.core.live_engine。

环境约定:
    使用独立临时目录，严格隔离全局运行态并恢复现场。
"""

from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta
from pathlib import Path
import threading
import time
from typing import Any, Callable, Dict, List, Optional

import pandas as pd
import pytest

from bullet_trade.broker.base import BrokerBase
from bullet_trade.core.engine import BacktestEngine
from bullet_trade.core.live_engine import LiveConfig, LiveEngine
from bullet_trade.core.live_tick_runtime import (
    BrokerLedgerSnapshot,
    LiveTick,
    SerialTickDispatcher,
    normalize_live_tick,
    parse_tick_cancel_at,
)
from bullet_trade.core.models import OrderStatus
from bullet_trade.data.api import set_data_provider
from bullet_trade.data.providers.base import DataProvider
from bullet_trade.data.tick_replay import TickSnapshot
from bullet_trade.remote import RemoteSubmissionUnknownError


class _PushTickProvider(DataProvider):
    """可控推送型行情源，用于模拟独立行情服务向 LiveEngine 推送 Tick 与状态。"""

    name = "mock_push_tick"

    def __init__(self, *, trade_days: Optional[List[date]] = None) -> None:
        self._trade_days = trade_days or [date(2026, 12, 25)]
        self.tick_callback: Optional[Callable[[Any], None]] = None
        self.status_callback: Optional[Callable[[Dict[str, Any]], None]] = None
        self.subscribed_symbols: List[str] = []
        self.unsubscribed_calls: List[Any] = []
        self.closed = False
        self.subscribed_event = threading.Event()

    def get_price(self, security, start_date=None, end_date=None, frequency="daily", **kwargs):
        idx = pd.to_datetime([d.isoformat() for d in self._trade_days])
        return pd.DataFrame(
            {"open": 1.0, "high": 1.05, "low": 0.98, "close": 1.02, "volume": 100000.0},
            index=idx,
        )

    def get_trade_days(self, start_date=None, end_date=None, count=None):
        return list(self._trade_days)

    def get_all_securities(self, types="stock", date=None):
        return pd.DataFrame()

    def get_index_stocks(self, index_symbol, date=None):
        return []

    def get_split_dividend(self, security, start_date=None, end_date=None):
        return []

    def set_tick_callback(self, callback: Callable[[Any], None]) -> None:
        self.tick_callback = callback

    def set_status_callback(self, callback: Callable[[Dict[str, Any]], None]) -> None:
        self.status_callback = callback

    def subscribe_ticks(self, symbols: List[str]) -> None:
        self.subscribed_symbols = list(symbols)
        self.subscribed_event.set()

    def unsubscribe_ticks(self, symbols: Any) -> None:
        self.unsubscribed_calls.append(symbols)

    def push_tick(self, payload: Any) -> None:
        if self.tick_callback is not None:
            self.tick_callback(payload)

    def push_status(self, status: Dict[str, Any]) -> None:
        if self.status_callback is not None:
            self.status_callback(status)

    def close(self) -> None:
        self.closed = True


class _SimulatedLiveBroker(BrokerBase):
    """隔离可编程模拟券商，支持账本预置、延迟下单、部分成交、撤单与未知提交模拟。"""

    def __init__(
        self,
        *,
        available_cash: float = 100_000.0,
        positions: Optional[List[Dict[str, Any]]] = None,
        initial_orders: Optional[List[Dict[str, Any]]] = None,
        initial_trades: Optional[List[Dict[str, Any]]] = None,
        buy_delay_seconds: float = 0.0,
        raise_unknown_once: bool = False,
        fill_on_buy: bool = False,
        partial_fill_qty: int = 0,
    ) -> None:
        super().__init__(account_id="sim-ledger-01", account_type="stock")
        self.available_cash = float(available_cash)
        self._positions: Dict[str, Dict[str, Any]] = {}
        for pos in positions or []:
            self._positions[pos["security"]] = dict(pos)
        self._orders: Dict[str, Dict[str, Any]] = {}
        for row in initial_orders or []:
            self._orders[str(row["order_id"])] = dict(row)
        self._trades: List[Dict[str, Any]] = [dict(t) for t in (initial_trades or [])]
        self.buy_delay_seconds = float(buy_delay_seconds)
        self.raise_unknown_once = bool(raise_unknown_once)
        self.fill_on_buy = bool(fill_on_buy)
        self.partial_fill_qty = int(partial_fill_qty)

        self.buy_calls: List[Dict[str, Any]] = []
        self.sell_calls: List[Dict[str, Any]] = []
        self.cancel_calls: List[str] = []
        self.sync_account_calls = 0
        self._seq = 100
        self._lock = threading.RLock()
        self._unknown_delayed_order: Optional[Dict[str, Any]] = None
        self.reveal_unknown_order = False
        self.cleaned_up = False

    def connect(self) -> bool:
        self._connected = True
        return True

    def disconnect(self) -> bool:
        self._connected = False
        return True

    def cleanup(self) -> None:
        self.cleaned_up = True
        self.disconnect()

    def supports_account_sync(self) -> bool:
        return True

    def supports_orders_sync(self) -> bool:
        return True

    def get_account_info(self) -> Dict[str, Any]:
        with self._lock:
            pos_list = list(self._positions.values())
            mv = sum(float(p.get("market_value", 0.0) or 0.0) for p in pos_list)
            return {
                "account_id": self.account_id,
                "account_type": self.account_type,
                "available_cash": self.available_cash,
                "total_value": self.available_cash + mv,
                "positions": pos_list,
            }

    def sync_account(self) -> Dict[str, Any]:
        self.sync_account_calls += 1
        return self.get_account_info()

    def get_positions(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self._positions.values())

    def _next_oid(self) -> str:
        with self._lock:
            self._seq += 1
            return f"BRK-{self._seq}"

    async def buy(
        self,
        security: str,
        amount: int,
        price: Optional[float] = None,
        wait_timeout: Optional[float] = None,
        remark: Optional[str] = None,
        *,
        market: bool = False,
        extra: Optional[Dict[str, Any]] = None,
    ) -> str:
        if self.buy_delay_seconds > 0:
            await asyncio.sleep(self.buy_delay_seconds)
        self.buy_calls.append(
            {
                "security": security,
                "amount": amount,
                "price": price,
                "remark": remark,
                "market": market,
                "extra": dict(extra or {}),
            }
        )
        if self.raise_unknown_once:
            self.raise_unknown_once = False
            oid = self._next_oid()
            idem_key = f"idem-{oid}"
            self._unknown_delayed_order = {
                "order_id": oid,
                "security": security,
                "is_buy": True,
                "amount": amount,
                "filled": 0,
                "price": float(price or 1.0),
                "order_price": float(price or 1.0),
                "status": "open",
                "idempotency_key": idem_key,
                "order_remark": remark,
            }
            raise RemoteSubmissionUnknownError(
                "提交回包超时",
                idempotency_key=idem_key,
                request_payload={
                    "security": security,
                    "amount": amount,
                    "price": price,
                    "is_buy": True,
                },
            )
        oid = self._next_oid()
        px = float(price or 1.0)
        with self._lock:
            if self.fill_on_buy:
                status = "filled"
                filled = int(amount)
                cost = px * filled
                self.available_cash -= cost
                prev = self._positions.get(security)
                prev_amt = int(prev["amount"]) if prev else 0
                new_amt = prev_amt + filled
                self._positions[security] = {
                    "security": security,
                    "amount": new_amt,
                    "closeable_amount": new_amt,
                    "avg_cost": px,
                    "current_price": px,
                    "market_value": new_amt * px,
                }
                self._trades.append(
                    {
                        "trade_id": f"TRD-{oid}",
                        "order_id": oid,
                        "security": security,
                        "amount": filled,
                        "price": px,
                        "time": datetime(2026, 12, 25, 9, 30, 3),
                    }
                )
            elif self.partial_fill_qty > 0:
                status = "filling"
                filled = min(int(amount), self.partial_fill_qty)
                cost = px * filled
                self.available_cash -= cost
                self._positions[security] = {
                    "security": security,
                    "amount": filled,
                    "closeable_amount": filled,
                    "avg_cost": px,
                    "current_price": px,
                    "market_value": filled * px,
                }
                self._trades.append(
                    {
                        "trade_id": f"TRD-{oid}-P",
                        "order_id": oid,
                        "security": security,
                        "amount": filled,
                        "price": px,
                        "time": datetime(2026, 12, 25, 9, 30, 3),
                    }
                )
            else:
                status = "open"
                filled = 0
            self._orders[oid] = {
                "order_id": oid,
                "security": security,
                "is_buy": True,
                "amount": int(amount),
                "filled": filled,
                "price": px,
                "order_price": px,
                "status": status,
                "order_remark": remark,
            }
        return oid

    async def sell(
        self,
        security: str,
        amount: int,
        price: Optional[float] = None,
        wait_timeout: Optional[float] = None,
        remark: Optional[str] = None,
        *,
        market: bool = False,
        extra: Optional[Dict[str, Any]] = None,
    ) -> str:
        self.sell_calls.append(
            {
                "security": security,
                "amount": amount,
                "price": price,
                "remark": remark,
                "market": market,
                "extra": dict(extra or {}),
            }
        )
        oid = self._next_oid()
        px = float(price or 1.0)
        with self._lock:
            filled = int(amount)
            self.available_cash += px * filled
            prev = self._positions.get(security)
            if prev:
                remain = max(0, int(prev["amount"]) - filled)
                if remain == 0:
                    self._positions.pop(security, None)
                else:
                    prev["amount"] = remain
                    prev["closeable_amount"] = remain
                    prev["market_value"] = remain * px
            self._orders[oid] = {
                "order_id": oid,
                "security": security,
                "is_buy": False,
                "amount": int(amount),
                "filled": filled,
                "price": px,
                "order_price": px,
                "status": "filled",
                "order_remark": remark,
            }
            self._trades.append(
                {
                    "trade_id": f"TRD-{oid}",
                    "order_id": oid,
                    "security": security,
                    "amount": filled,
                    "price": px,
                    "time": datetime(2026, 12, 25, 9, 30, 12),
                }
            )
        return oid

    async def cancel_order(self, order_id: str) -> bool:
        self.cancel_calls.append(str(order_id))
        with self._lock:
            row = self._orders.get(str(order_id))
            if row is None:
                return False
            if row["status"] in ("filled", "canceled", "partly_canceled", "rejected"):
                return False
            row["status"] = "partly_canceled" if int(row.get("filled", 0)) > 0 else "canceled"
            return True

    async def get_order_status(self, order_id: str) -> Dict[str, Any]:
        with self._lock:
            row = self._orders.get(str(order_id))
            return dict(row) if row else {}

    def get_orders(self, order_id=None, security=None, status=None, from_broker=False):
        with self._lock:
            if self.reveal_unknown_order and self._unknown_delayed_order is not None:
                row = self._unknown_delayed_order
                self._orders[row["order_id"]] = row
                self._unknown_delayed_order = None
            rows = [dict(r) for r in self._orders.values()]
        if order_id is not None:
            rows = [r for r in rows if str(r.get("order_id")) == str(order_id)]
        return rows

    def get_trades(self, order_id=None, security=None):
        with self._lock:
            rows = [dict(t) for t in self._trades]
        if order_id is not None:
            rows = [r for r in rows if str(r.get("order_id")) == str(order_id)]
        return rows


def _make_raw_push_tick(
    symbol: str,
    dt: datetime,
    *,
    last_price: float,
    ask1: float,
    bid1: float,
    ask_vol_lots: float = 50.0,
    bid_vol_lots: float = 40.0,
    paused: bool = False,
    iopv: Optional[float] = 1.001,
) -> Dict[str, Any]:
    """构造贴近推送源原生格式的五档 Tick 字典。"""

    src_ms = int(dt.replace(tzinfo=pd.Timestamp(dt, tz="Asia/Shanghai").tzinfo).timestamp() * 1000)
    raw: Dict[str, Any] = {
        "lastPrice": last_price,
        "lastClose": 1.0,
        "high": last_price + 0.01,
        "low": last_price - 0.01,
        "pvolume": 120_000.0,
        "volume": 1200.0,
        "amount": 120_000.0 * last_price,
        "openInt": 1 if paused else 0,
        "askPrice": [ask1, ask1 + 0.001, ask1 + 0.002, ask1 + 0.003, ask1 + 0.004],
        "askVol": [ask_vol_lots, 20.0, 30.0, 40.0, 50.0],
        "bidPrice": [bid1, bid1 - 0.001, bid1 - 0.002, bid1 - 0.003, bid1 - 0.004],
        "bidVol": [bid_vol_lots, 15.0, 25.0, 35.0, 45.0],
        "upperLimit": 1.10,
        "lowerLimit": 0.90,
    }
    if iopv is not None:
        raw["pe"] = iopv
    return {
        "symbol": symbol,
        "kind": "tick",
        "source_time_ms": src_ms,
        "raw": raw,
    }


def test_normalize_live_tick_preserves_depth_timestamps_and_extensions():
    """验证原生五档载荷与 TickSnapshot 规范化为 LiveTick 时字段无损且口径一致。"""

    dt = datetime(2026, 12, 25, 9, 30, 3, 500_000)
    payload = _make_raw_push_tick("510300.SH", dt, last_price=4.123, ask1=4.124, bid1=4.122, iopv=4.121)
    tick = normalize_live_tick(payload, received_ns=123456, received_ms=payload["source_time_ms"] + 12)

    assert isinstance(tick, LiveTick)
    assert tick.code == "510300.XSHG"
    assert tick.datetime == dt
    assert tick.current == pytest.approx(4.123)
    assert tick.a1_p == pytest.approx(4.124)
    assert tick.a1_v == pytest.approx(5000.0)
    assert tick.b1_p == pytest.approx(4.122)
    assert tick.b1_v == pytest.approx(4000.0)
    assert len(tick.asks) == 5 and len(tick.bids) == 5
    assert tick.volume == pytest.approx(120_000.0)
    assert tick.paused is False
    assert tick.iopv == pytest.approx(4.121)
    assert tick.source_time_ms == payload["source_time_ms"]
    assert tick.received_ns == 123456
    assert tick.received_ms == payload["source_time_ms"] + 12
    assert tick["raw"]["lastPrice"] == pytest.approx(4.123)
    assert tick.get("kind") == "tick"

    snap = TickSnapshot(
        code="510300.XSHG",
        datetime=dt,
        time=20261225093003.5,
        current=4.123,
        high=4.13,
        low=4.10,
        volume=120_000.0,
        money=494_760.0,
        position=0.0,
        a1_p=4.124,
        a1_v=5000.0,
        b1_p=4.122,
        b1_v=4000.0,
        paused=True,
    )
    wrapped = normalize_live_tick(snap)
    assert wrapped.code == "510300.XSHG"
    assert wrapped.paused is True
    assert wrapped.asks == ((4.124, 5000.0),)
    assert wrapped.source_time_ms is not None


def test_parse_tick_cancel_at_handles_valid_and_invalid_inputs():
    """验证 tick_cancel_at 解析兼容 naive/aware datetime 与 ISO 字符串，并拒绝非法值。"""

    ref = datetime(2026, 12, 25, 9, 30, 5)
    deadline, err = parse_tick_cancel_at("2026-12-25T09:30:14", ref)
    assert err is None and deadline == datetime(2026, 12, 25, 9, 30, 14)

    aware_deadline, err2 = parse_tick_cancel_at("2026-12-25T09:30:14+08:00", ref)
    assert err2 is None and aware_deadline == datetime(2026, 12, 25, 9, 30, 14)

    bad_deadline, bad_err = parse_tick_cancel_at("not-a-timestamp", ref)
    assert bad_deadline is None and bad_err == "invalid_tick_cancel_at"


def test_live_config_validation_and_strict_checkpoint_zero_regression(tmp_path: Path):
    """验证配置校验以及严格 checkpoint 模式保持对 handle_tick 的既有硬互斥语义。"""

    with pytest.raises(ValueError, match="tick_dispatch_mode"):
        LiveConfig.load({"tick_dispatch_mode": "invalid"})
    with pytest.raises(ValueError, match="recovery_mode"):
        LiveConfig.load({"recovery_mode": "invalid"})
    with pytest.raises(ValueError, match="互斥"):
        LiveConfig.load({"recovery_mode": "broker_ledger", "checkpoint_persistence_enabled": True})

    cfg = LiveConfig.load({"recovery_mode": "broker_ledger", "tick_dispatch_mode": "serial"})
    assert cfg.g_autosave_enabled is False
    assert cfg.checkpoint_persistence_enabled is False

    strategy = tmp_path / "strict_tick_strategy.py"
    strategy.write_text(
        "def initialize(context):\n    pass\n\ndef handle_tick(context, tick):\n    pass\n",
        encoding="utf-8",
    )
    engine = LiveEngine(
        strategy_file=strategy,
        broker_factory=lambda: _SimulatedLiveBroker(),
        live_config={
            "runtime_dir": str(tmp_path / "rt"),
            "checkpoint_persistence_enabled": True,
        },
    )
    with pytest.raises(RuntimeError, match="严格 checkpoint 模式不支持 handle_tick"):
        asyncio.run(engine.start())


def test_serial_tick_dispatcher_high_concurrency_order_and_zero_reentrancy():
    """高并发注入 2000 帧验证 0 乱序、0 并发重入、延迟指标完整且退出无线程泄漏。"""

    processed: List[int] = []
    active_count = 0
    max_active = 0
    done_event = threading.Event()
    total_frames = 2000

    def on_tick(tick: LiveTick) -> None:
        nonlocal active_count, max_active
        active_count += 1
        if active_count > max_active:
            max_active = active_count
        seq = int(tick.extra["raw"]["seq"])
        processed.append(seq)
        active_count -= 1
        if len(processed) == total_frames:
            done_event.set()

    dispatcher = SerialTickDispatcher(on_tick=on_tick, maxsize=4096, reconnect_delay_seconds=0.05)
    dispatcher.start()
    try:
        base_dt = datetime(2026, 12, 25, 9, 30, 0)
        for seq in range(total_frames):
            pkt = _make_raw_push_tick("510300.SH", base_dt, last_price=4.0, ask1=4.001, bid1=3.999)
            pkt["raw"]["seq"] = seq
            assert dispatcher.enqueue(pkt) is True
        assert done_event.wait(timeout=5.0), f"仅处理 {len(processed)}/{total_frames}"
    finally:
        dispatcher.stop(timeout=2.0)

    assert processed == list(range(total_frames))
    assert max_active == 1
    snap = dispatcher.metrics.snapshot()
    assert snap["frames_received"] == total_frames
    assert snap["frames_processed"] == total_frames
    assert snap["dropped_overflow"] == 0
    assert snap["compute_ms"]["n"] > 0
    assert not dispatcher.is_running


def test_serial_tick_dispatcher_overflow_resync_and_clean_shutdown_during_backoff():
    """验证队列溢出、resync_required 断流重订以及退避等待期间可毫秒级优雅退出。"""

    gate = threading.Event()
    resync_reasons: List[str] = []
    resync_done = threading.Event()
    seen_after_resync: List[int] = []

    def on_tick(tick: LiveTick) -> None:
        seq = int(tick.extra["raw"]["seq"])
        if seq == 0:
            gate.wait(timeout=2.0)
        elif seq >= 100:
            seen_after_resync.append(seq)

    def on_resync(reason: str) -> None:
        resync_reasons.append(reason)
        resync_done.set()

    dispatcher = SerialTickDispatcher(
        on_tick=on_tick,
        on_resync=on_resync,
        maxsize=2,
        reconnect_delay_seconds=0.02,
    )
    dispatcher.start()
    try:
        base_dt = datetime(2026, 12, 25, 9, 30, 0)
        for seq in range(6):
            pkt = _make_raw_push_tick("510300.SH", base_dt, last_price=4.0, ask1=4.001, bid1=3.999)
            pkt["raw"]["seq"] = seq
            dispatcher.enqueue(pkt)
        gate.set()
        assert resync_done.wait(timeout=3.0)
        assert "queue_overflow" in resync_reasons

        # 等待重同步标志清除后注入新帧。
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            pkt = _make_raw_push_tick("510300.SH", base_dt, last_price=4.0, ask1=4.001, bid1=3.999)
            pkt["raw"]["seq"] = 101
            if dispatcher.enqueue(pkt):
                break
            time.sleep(0.01)
        deadline = time.monotonic() + 2.0
        while not seen_after_resync and time.monotonic() < deadline:
            time.sleep(0.01)
        assert seen_after_resync == [101]
    finally:
        dispatcher.stop(timeout=2.0)
    assert not dispatcher.is_running

    # 验证长退避等待期间 stop() 立即退出不卡顿。
    slow_backoff = SerialTickDispatcher(
        on_tick=lambda t: None,
        on_resync=lambda r: None,
        maxsize=16,
        reconnect_delay_seconds=30.0,
    )
    slow_backoff.start()
    slow_backoff.on_status({"connected": False, "resync_required": True, "reason": "eof"})
    time.sleep(0.05)
    t0 = time.monotonic()
    slow_backoff.stop(timeout=2.0)
    assert (time.monotonic() - t0) < 1.0
    assert not slow_backoff.is_running


def test_live_engine_broker_ledger_recovery_and_resync_lifecycle(tmp_path: Path):
    """验证 broker_ledger 账本恢复（无 g.pkl 依赖）与断流重建 provider 生命周期。"""

    events: List[str] = []
    recovered_holder: Dict[str, Any] = {}
    providers: List[_PushTickProvider] = []

    def provider_factory() -> _PushTickProvider:
        p = _PushTickProvider(trade_days=[date(2026, 12, 25)])
        providers.append(p)
        return p

    broker = _SimulatedLiveBroker(
        available_cash=88_000.0,
        positions=[
            {
                "security": "510300.XSHG",
                "amount": 2000,
                "closeable_amount": 1500,
                "avg_cost": 4.0,
                "current_price": 4.1,
                "market_value": 8200.0,
            }
        ],
        initial_orders=[
            {
                "order_id": "OPEN-1",
                "security": "510300.XSHG",
                "is_buy": True,
                "amount": 500,
                "filled": 0,
                "price": 4.05,
                "status": "open",
            },
            {
                "order_id": "UNK-1",
                "security": "510300.XSHG",
                "is_buy": True,
                "amount": 300,
                "filled": 0,
                "price": 4.06,
                "status": "new",
                "submission_state": "unknown",
            },
        ],
    )

    strategy = tmp_path / "ledger_strategy.py"
    strategy.write_text(
        """
from bullet_trade.core import api

def initialize(context):
    api.subscribe("510300.XSHG", "tick")

def on_broker_ledger_recovered(context, snapshot):
    api.g.recovered = snapshot

def on_tick_stream_resync(context, reason):
    api.g.resync_reason = reason

def handle_tick(context, tick):
    ticks = getattr(api.g, "ticks", [])
    ticks.append(tick.code)
    api.g.ticks = ticks
""",
        encoding="utf-8",
    )

    async def _run() -> None:
        engine = LiveEngine(
            strategy_file=strategy,
            broker_factory=lambda: broker,
            data_provider_factory=provider_factory,
            now_provider=lambda: datetime(2026, 12, 25, 9, 30, 5),
            live_config={
                "runtime_dir": str(tmp_path / "rt_ledger"),
                "tick_dispatch_mode": "serial",
                "recovery_mode": "broker_ledger",
                "tick_reconnect_delay_seconds": 0.05,
                "account_sync_enabled": False,
                "order_sync_enabled": False,
            },
        )
        task = asyncio.create_task(engine.start())
        try:
            # 等待首轮 provider 订阅完成
            for _ in range(100):
                if providers and providers[0].subscribed_event.is_set():
                    break
                await asyncio.sleep(0.02)
            assert providers and providers[0].subscribed_event.is_set()

            # 校验账本恢复结果且未生成 g.pkl
            snap = engine._last_ledger_recovery
            assert isinstance(snap, BrokerLedgerSnapshot)
            assert snap.available_cash == pytest.approx(88_000.0)
            assert snap.positions["510300.XSHG"]["amount"] == 2000
            assert snap.positions["510300.XSHG"]["closeable_amount"] == 1500
            assert len(snap.open_orders) == 2
            assert len(snap.unknown_orders) == 1
            assert not (tmp_path / "rt_ledger" / "g.pkl").exists()
            recovered_holder["snap"] = snap

            # 注入断流 resync_required，验证旧流关闭并新建 provider 重订
            providers[0].push_status({"resync_required": True, "reason": "peer_reset"})
            for _ in range(100):
                if len(providers) >= 2 and providers[1].subscribed_event.is_set():
                    break
                await asyncio.sleep(0.02)
            assert len(providers) >= 2
            assert providers[0].closed is True
            assert providers[1].subscribed_event.is_set()

            # 新流推送 Tick 正常消费
            pkt = _make_raw_push_tick("510300.SH", datetime(2026, 12, 25, 9, 30, 6), last_price=4.11, ask1=4.12, bid1=4.10)
            providers[1].push_tick(pkt)
            for _ in range(100):
                if engine.get_tick_runtime_metrics().get("frames_processed", 0) >= 1:
                    break
                await asyncio.sleep(0.02)
            assert engine.get_tick_runtime_metrics()["frames_processed"] >= 1
            events.append("ok")
        finally:
            engine.request_stop()
            await asyncio.wait_for(task, timeout=3.0)
        assert providers[-1].closed is True
        assert broker.cleaned_up is True

    asyncio.run(_run())
    assert events == ["ok"]
    assert recovered_holder["snap"].positions["510300.XSHG"]["closeable_amount"] == 1500


def test_live_engine_tick_cancel_at_expired_inflight_partial_unknown_and_nonblocking(tmp_path: Path):
    """覆盖发单前过期作废、在途到期自动撤单、部分成交后撤余、非阻塞行情与未知提交认领撤单。"""

    now_box = [datetime(2026, 12, 25, 9, 30, 5)]

    def clock() -> datetime:
        return now_box[0]

    # 1) 发送前已过期作废 + 在途到期自动撤单 + 不阻塞后续 Tick 消费
    provider = _PushTickProvider(trade_days=[date(2026, 12, 25)])
    broker = _SimulatedLiveBroker(available_cash=100_000.0, buy_delay_seconds=0.12)
    strategy = tmp_path / "cancel_cases.py"
    strategy.write_text(
        """
from datetime import timedelta
from bullet_trade.core import api
from bullet_trade.core.orders import LimitOrderStyle

def initialize(context):
    api.subscribe("510300.XSHG", "tick")
    api.g.orders = []
    api.g.tick_times = []

def handle_tick(context, tick):
    seq = tick.extra["raw"]["seq"]
    api.g.tick_times.append(seq)
    if seq == 1:
        # 已过期：不应发往 broker
        o = api.order("510300.XSHG", 1000, style=LimitOrderStyle(4.0))
        o.extra["tick_cancel_at"] = (context.current_dt - timedelta(seconds=1)).isoformat()
        api.g.orders.append(("expired", o))
    elif seq == 2:
        # 在途到期自动撤单
        o = api.order("510300.XSHG", 1000, style=LimitOrderStyle(4.0))
        o.extra["tick_cancel_at"] = (context.current_dt + timedelta(milliseconds=180)).isoformat()
        api.g.orders.append(("inflight", o))
""",
        encoding="utf-8",
    )

    async def _run_case_1() -> None:
        engine = LiveEngine(
            strategy_file=strategy,
            broker_factory=lambda: broker,
            data_provider=provider,
            now_provider=clock,
            live_config={
                "runtime_dir": str(tmp_path / "rt_c1"),
                "tick_dispatch_mode": "serial",
                "recovery_mode": "broker_ledger",
                "tick_cancel_poll_interval_seconds": 0.03,
                "account_sync_enabled": False,
                "order_sync_enabled": False,
            },
        )
        task = asyncio.create_task(engine.start())
        try:
            for _ in range(100):
                if provider.subscribed_event.is_set():
                    break
                await asyncio.sleep(0.02)

            # 发 1, 2, 3, 4 帧，第 2 帧触发耗时 120ms 的慢 broker.buy，第 3/4 帧必须不被阻塞
            for seq in (1, 2, 3, 4):
                pkt = _make_raw_push_tick("510300.SH", now_box[0], last_price=4.0, ask1=4.001, bid1=3.999)
                pkt["raw"]["seq"] = seq
                provider.push_tick(pkt)

            for _ in range(100):
                if engine.get_tick_runtime_metrics().get("frames_processed", 0) >= 4:
                    break
                await asyncio.sleep(0.01)
            # 确认行情线程未被 120ms 下单耗时拖慢
            assert engine.get_tick_runtime_metrics()["max_compute_ms"] < 60.0

            # 等第 2 笔订单提交到 broker
            for _ in range(100):
                if len(broker.buy_calls) == 1:
                    break
                await asyncio.sleep(0.02)
            assert len(broker.buy_calls) == 1  # 第 1 笔发单前已作废，未发往 broker

            # 推进时钟越过 tick_cancel_at，验证自动撤单至 canceled 终态
            now_box[0] = now_box[0] + timedelta(seconds=1)
            for _ in range(100):
                if len(broker.cancel_calls) >= 1 and all(
                    o.status in (OrderStatus.rejected, OrderStatus.canceled)
                    for o in engine._orders.values()
                ):
                    break
                await asyncio.sleep(0.02)

            statuses = {
                o.extra.get("reject_reason") or o.extra.get("cancel_reason"): (o.status, o.extra.get("broker_called"))
                for o in engine._orders.values()
            }
            assert statuses["tick_cancel_at_expired"] == (OrderStatus.rejected, False)
            assert statuses["tick_cancel_at"] == (OrderStatus.canceled, True)
            assert len(broker.cancel_calls) == 1
        finally:
            engine.request_stop()
            await asyncio.wait_for(task, timeout=3.0)

    asyncio.run(_run_case_1())

    # 2) 部分成交后到期撤余 -> partly_canceled，且持仓与已成交数守恒
    now_box[0] = datetime(2026, 12, 25, 9, 31, 0)
    provider2 = _PushTickProvider(trade_days=[date(2026, 12, 25)])
    broker2 = _SimulatedLiveBroker(available_cash=100_000.0, partial_fill_qty=300)
    strategy2 = tmp_path / "partial_cancel.py"
    strategy2.write_text(
        """
from datetime import timedelta
from bullet_trade.core import api
from bullet_trade.core.orders import LimitOrderStyle

def initialize(context):
    api.subscribe("510300.XSHG", "tick")

def handle_tick(context, tick):
    if not getattr(api.g, "sent", False):
        api.g.sent = True
        o = api.order("510300.XSHG", 1000, style=LimitOrderStyle(4.0))
        o.extra["tick_cancel_at"] = (context.current_dt + timedelta(milliseconds=100)).isoformat()
""",
        encoding="utf-8",
    )

    async def _run_case_2() -> None:
        engine = LiveEngine(
            strategy_file=strategy2,
            broker_factory=lambda: broker2,
            data_provider=provider2,
            now_provider=clock,
            live_config={
                "runtime_dir": str(tmp_path / "rt_c2"),
                "tick_dispatch_mode": "serial",
                "recovery_mode": "broker_ledger",
                "tick_cancel_poll_interval_seconds": 0.03,
                "account_sync_enabled": False,
                "order_sync_enabled": False,
            },
        )
        task = asyncio.create_task(engine.start())
        try:
            for _ in range(100):
                if provider2.subscribed_event.is_set():
                    break
                await asyncio.sleep(0.02)
            provider2.push_tick(
                _make_raw_push_tick("510300.SH", now_box[0], last_price=4.0, ask1=4.001, bid1=3.999)
            )
            for _ in range(100):
                if len(broker2.buy_calls) == 1:
                    break
                await asyncio.sleep(0.02)
            now_box[0] = now_box[0] + timedelta(seconds=1)
            for _ in range(100):
                orders = list(engine._orders.values())
                if orders and orders[0].status == OrderStatus.partly_canceled:
                    break
                await asyncio.sleep(0.02)
            order = list(engine._orders.values())[0]
            assert order.status == OrderStatus.partly_canceled
            assert order.filled == 300
            assert order.extra.get("cancel_reason") == "tick_cancel_at"
            assert engine._portfolio.positions["510300.XSHG"].total_amount == 300
        finally:
            engine.request_stop()
            await asyncio.wait_for(task, timeout=3.0)

    asyncio.run(_run_case_2())

    # 3) RemoteSubmissionUnknownError 迟到认领：绝不重发，认领出柜台号后再到期撤单
    now_box[0] = datetime(2026, 12, 25, 9, 32, 0)
    provider3 = _PushTickProvider(trade_days=[date(2026, 12, 25)])
    broker3 = _SimulatedLiveBroker(available_cash=100_000.0, raise_unknown_once=True)

    async def _run_case_3() -> None:
        engine = LiveEngine(
            strategy_file=strategy2,
            broker_factory=lambda: broker3,
            data_provider=provider3,
            now_provider=clock,
            live_config={
                "runtime_dir": str(tmp_path / "rt_c3"),
                "tick_dispatch_mode": "serial",
                "recovery_mode": "broker_ledger",
                "tick_cancel_poll_interval_seconds": 0.03,
                "account_sync_enabled": False,
                "order_sync_enabled": False,
            },
        )
        task = asyncio.create_task(engine.start())
        try:
            for _ in range(100):
                if provider3.subscribed_event.is_set():
                    break
                await asyncio.sleep(0.02)
            provider3.push_tick(
                _make_raw_push_tick("510300.SH", now_box[0], last_price=4.0, ask1=4.001, bid1=3.999)
            )
            for _ in range(100):
                orders = list(engine._orders.values())
                if orders and orders[0].extra.get("submission_state") == "unknown":
                    break
                await asyncio.sleep(0.02)

            # 超过到期时间但柜台尚未可见：绝不重发、绝不伪造撤单
            now_box[0] = now_box[0] + timedelta(seconds=1)
            await asyncio.sleep(0.08)
            assert len(broker3.buy_calls) == 1
            assert len(broker3.cancel_calls) == 0

            # 柜台迟到可见后：自动认回真实柜台号并完成撤单
            broker3.reveal_unknown_order = True
            for _ in range(100):
                orders = list(engine._orders.values())
                if orders and orders[0].status == OrderStatus.canceled:
                    break
                await asyncio.sleep(0.02)
            order = list(engine._orders.values())[0]
            assert len(broker3.buy_calls) == 1
            assert len(broker3.cancel_calls) == 1
            assert order.status == OrderStatus.canceled
            assert order.extra.get("submission_state") == "accepted"
        finally:
            engine.request_stop()
            await asyncio.wait_for(task, timeout=3.0)

    asyncio.run(_run_case_3())


def test_live_engine_fail_on_tick_error_propagates_without_deadlock(tmp_path: Path):
    """验证 fail_on_tick_error=True 时策略回调异常安全上抛、无死锁、无残留线程。"""

    provider = _PushTickProvider(trade_days=[date(2026, 12, 25)])
    broker = _SimulatedLiveBroker()
    strategy = tmp_path / "error_tick.py"
    strategy.write_text(
        """
from bullet_trade.core import api

def initialize(context):
    api.subscribe("510300.XSHG", "tick")

def handle_tick(context, tick):
    raise RuntimeError("boom_in_tick")
""",
        encoding="utf-8",
    )

    async def _run() -> None:
        engine = LiveEngine(
            strategy_file=strategy,
            broker_factory=lambda: broker,
            data_provider=provider,
            now_provider=lambda: datetime(2026, 12, 25, 9, 30, 5),
            live_config={
                "runtime_dir": str(tmp_path / "rt_err"),
                "tick_dispatch_mode": "serial",
                "recovery_mode": "broker_ledger",
                "fail_on_tick_error": True,
                "account_sync_enabled": False,
                "order_sync_enabled": False,
            },
        )
        task = asyncio.create_task(engine.start())
        for _ in range(100):
            if provider.subscribed_event.is_set():
                break
            await asyncio.sleep(0.02)
        provider.push_tick(
            _make_raw_push_tick("510300.SH", datetime(2026, 12, 25, 9, 30, 5), last_price=4.0, ask1=4.001, bid1=3.999)
        )
        with pytest.raises(RuntimeError, match="boom_in_tick"):
            await asyncio.wait_for(task, timeout=3.0)
        assert not engine._serial_tick_dispatcher.is_running

    asyncio.run(_run())


class _BacktestParityProvider(DataProvider):
    """提供给 BacktestEngine 的离线五档 Tick 数据源，与 LiveEngine 推送流共享完全相同的帧序列。"""

    name = "mock_bt_parity"

    def __init__(self, ticks_df: pd.DataFrame) -> None:
        self._ticks_df = ticks_df

    def get_price(self, security, start_date=None, end_date=None, frequency="daily", **kwargs):
        idx = pd.to_datetime(["2026-12-24", "2026-12-25"])
        return pd.DataFrame(
            {
                "open": [4.0, 4.0],
                "high": [4.05, 4.10],
                "low": [3.95, 3.98],
                "close": [4.0, 4.08],
                "volume": [100_000.0, 120_000.0],
                "money": [400_000.0, 480_000.0],
                "high_limit": [4.40, 4.40],
                "low_limit": [3.60, 3.60],
                "paused": [0.0, 0.0],
            },
            index=idx,
        )

    def get_trade_days(self, start_date=None, end_date=None, count=None):
        return [date(2026, 12, 24), date(2026, 12, 25)]

    def get_all_securities(self, types="stock", date=None):
        return pd.DataFrame(
            {"display_name": ["测试ETF"], "type": ["etf"], "start_date": [date(2020, 1, 1)]},
            index=["510300.XSHG"],
        )

    def get_index_stocks(self, index_symbol, date=None):
        return []

    def get_split_dividend(self, security, start_date=None, end_date=None):
        return []

    def get_security_info(self, security, date=None):
        return {"type": "etf", "subtype": "etf", "tplus": 0, "start_date": "2020-01-01"}

    def get_ticks(self, security, end_dt, start_dt=None, count=None, fields=None, skip=False, df=False):
        return self._ticks_df.copy()


def test_unified_tick_strategy_parity_between_backtest_and_live_engine(tmp_path: Path):
    """同一份含五档判断 + tick_cancel_at 限价单的策略，在 BacktestEngine 与 LiveEngine 下状态转移一致。"""

    strategy = tmp_path / "unified_tick_strategy.py"
    strategy.write_text(
        """
from datetime import timedelta
from bullet_trade.core import api
from bullet_trade.core.orders import LimitOrderStyle
from bullet_trade.data.api import set_security_tplus_resolver

def initialize(context):
    api.set_option("use_real_price", True)
    api.set_option("tick_orderbook_matching", True)
    api.set_option("tick_order_delay_seconds", 0.0)
    set_security_tplus_resolver(lambda sec, *a, **kw: 0 if sec == "510300.XSHG" else None)
    api.subscribe("510300.XSHG", "tick")
    api.g.stage = "idle"
    api.g.trace = []

def handle_tick(context, tick):
    if tick.code != "510300.XSHG" or tick.paused or not tick.asks or not tick.bids:
        return
    ask1_p, ask1_v = tick.asks[0]
    bid1_p, bid1_v = tick.bids[0]
    pos = context.portfolio.positions.get("510300.XSHG")
    qty = int(pos.total_amount) if pos else 0
    if api.g.stage == "idle" and ask1_p <= 4.00 and ask1_v >= 2000:
        o = api.order("510300.XSHG", 1000, style=LimitOrderStyle(ask1_p))
        o.extra["tick_cancel_at"] = (tick.datetime + timedelta(seconds=9)).isoformat()
        api.g.stage = "bought"
        api.g.trace.append(("BUY", ask1_p, 1000))
    elif api.g.stage == "bought" and qty >= 1000 and bid1_p >= 4.05 and bid1_v >= 2000:
        o = api.order("510300.XSHG", -1000, style=LimitOrderStyle(bid1_p))
        o.extra["tick_cancel_at"] = (tick.datetime + timedelta(seconds=9)).isoformat()
        api.g.stage = "sold"
        api.g.trace.append(("SELL", bid1_p, 1000))
""",
        encoding="utf-8",
    )

    # 1) BacktestEngine 执行
    ticks_df = pd.DataFrame(
        [
            {
                "time": 20261225093003.0,
                "current": 4.00,
                "high": 4.00,
                "low": 3.99,
                "volume": 50000.0,
                "money": 200000.0,
                "position": 0.0,
                "a1_p": 4.00,
                "a1_v": 5000.0,
                "b1_p": 3.99,
                "b1_v": 4000.0,
                "high_limit": 4.40,
                "low_limit": 3.60,
                "paused": 0.0,
            },
            {
                "time": 20261225093006.0,
                "current": 4.02,
                "high": 4.02,
                "low": 3.99,
                "volume": 70000.0,
                "money": 280000.0,
                "position": 0.0,
                "a1_p": 4.03,
                "a1_v": 5000.0,
                "b1_p": 4.02,
                "b1_v": 4000.0,
                "high_limit": 4.40,
                "low_limit": 3.60,
                "paused": 0.0,
            },
            {
                "time": 20261225093012.0,
                "current": 4.06,
                "high": 4.06,
                "low": 3.99,
                "volume": 90000.0,
                "money": 360000.0,
                "position": 0.0,
                "a1_p": 4.07,
                "a1_v": 5000.0,
                "b1_p": 4.06,
                "b1_v": 5000.0,
                "high_limit": 4.40,
                "low_limit": 3.60,
                "paused": 0.0,
            },
        ]
    )
    from bullet_trade.data import api as data_api_module

    prev_provider = getattr(data_api_module, "_provider", None)
    try:
        set_data_provider(_BacktestParityProvider(ticks_df))
        bt = BacktestEngine(
            strategy_file=str(strategy),
            start_date="2026-12-25",
            end_date="2026-12-25",
            initial_cash=100_000.0,
            frequency="tick",
        )
        bt_res = bt.run()
        bt_trades = bt_res.get("trades", [])
        assert len(bt_trades) == 2
        assert [t.amount for t in bt_trades] == [1000, -1000]
        assert bt.context.portfolio.positions.get("510300.XSHG") is None or (
            bt.context.portfolio.positions["510300.XSHG"].total_amount == 0
        )
    finally:
        data_api_module._provider = prev_provider

    # 2) LiveEngine（serial + broker_ledger + 解耦推送源与隔离模拟券商）执行同一份策略
    now_box = [datetime(2026, 12, 25, 9, 30, 3)]
    live_provider = _PushTickProvider(trade_days=[date(2026, 12, 25)])
    live_broker = _SimulatedLiveBroker(available_cash=100_000.0, fill_on_buy=True)

    async def _run_live() -> None:
        engine = LiveEngine(
            strategy_file=strategy,
            broker_factory=lambda: live_broker,
            data_provider=live_provider,
            now_provider=lambda: now_box[0],
            live_config={
                "runtime_dir": str(tmp_path / "rt_parity"),
                "tick_dispatch_mode": "serial",
                "recovery_mode": "broker_ledger",
                "tick_post_order_sync_enabled": True,
                "account_sync_enabled": False,
                "order_sync_enabled": False,
            },
        )
        task = asyncio.create_task(engine.start())
        try:
            for _ in range(100):
                if live_provider.subscribed_event.is_set():
                    break
                await asyncio.sleep(0.02)
            # 第 1 帧触发买入
            live_provider.push_tick(
                _make_raw_push_tick("510300.SH", datetime(2026, 12, 25, 9, 30, 3), last_price=4.00, ask1=4.00, bid1=3.99, ask_vol_lots=50.0, bid_vol_lots=40.0)
            )
            for _ in range(100):
                if len(live_broker.buy_calls) == 1 and engine._portfolio.positions.get("510300.XSHG") is not None:
                    break
                await asyncio.sleep(0.02)
            assert len(live_broker.buy_calls) == 1
            assert engine._portfolio.positions["510300.XSHG"].total_amount == 1000

            # 第 2 帧持有观望
            now_box[0] = datetime(2026, 12, 25, 9, 30, 6)
            live_provider.push_tick(
                _make_raw_push_tick("510300.SH", now_box[0], last_price=4.02, ask1=4.03, bid1=4.02, ask_vol_lots=50.0, bid_vol_lots=40.0)
            )
            await asyncio.sleep(0.05)
            assert len(live_broker.sell_calls) == 0

            # 第 3 帧触发卖出清仓
            now_box[0] = datetime(2026, 12, 25, 9, 30, 12)
            live_provider.push_tick(
                _make_raw_push_tick("510300.SH", now_box[0], last_price=4.06, ask1=4.07, bid1=4.06, ask_vol_lots=50.0, bid_vol_lots=50.0)
            )
            for _ in range(100):
                if len(live_broker.sell_calls) == 1 and "510300.XSHG" not in engine._portfolio.positions:
                    break
                await asyncio.sleep(0.02)
            assert len(live_broker.sell_calls) == 1
            assert live_broker.buy_calls[0]["price"] == pytest.approx(4.00)
            assert live_broker.sell_calls[0]["price"] == pytest.approx(4.06)
            assert "510300.XSHG" not in engine._portfolio.positions
        finally:
            engine.request_stop()
            await asyncio.wait_for(task, timeout=3.0)

    asyncio.run(_run_live())


def test_live_engine_manual_cancel_order_by_local_id_and_presubmit_queue(tmp_path: Path):
    """验证高频串行模式下策略调用 api.cancel_order(local_order_id) 可拦截本地队列单并撤回已落柜在途单。"""

    now_box = [datetime(2026, 12, 25, 9, 35, 0)]
    provider = _PushTickProvider(trade_days=[date(2026, 12, 25)])
    broker = _SimulatedLiveBroker(available_cash=100_000.0)
    strategy = tmp_path / "manual_cancel_strategy.py"
    strategy.write_text(
        """
from bullet_trade.core import api
from bullet_trade.core.orders import LimitOrderStyle

def initialize(context):
    api.subscribe("510300.XSHG", "tick")
    api.g.local_canceled = None
    api.g.inflight_oid = None

def handle_tick(context, tick):
    seq = tick.extra["raw"]["seq"]
    if seq == 1:
        # 同一帧内下单并立刻撤销：应直接从本地队列撤掉，不触达 broker
        o1 = api.order("510300.XSHG", 1000, style=LimitOrderStyle(4.0))
        api.g.local_canceled = api.cancel_order(o1.order_id)
        # 第二笔正常留待异步发往 broker
        o2 = api.order("510300.XSHG", 1000, style=LimitOrderStyle(4.0))
        api.g.inflight_oid = o2.order_id
    elif seq == 2 and api.g.inflight_oid:
        # 后续帧通过本地 UUID 撤回已在途单
        api.cancel_order(api.g.inflight_oid)
""",
        encoding="utf-8",
    )

    async def _run() -> None:
        engine = LiveEngine(
            strategy_file=strategy,
            broker_factory=lambda: broker,
            data_provider=provider,
            now_provider=lambda: now_box[0],
            live_config={
                "runtime_dir": str(tmp_path / "rt_mc"),
                "tick_dispatch_mode": "serial",
                "recovery_mode": "broker_ledger",
                "tick_cancel_poll_interval_seconds": 0.03,
                "account_sync_enabled": False,
                "order_sync_enabled": False,
            },
        )
        task = asyncio.create_task(engine.start())
        try:
            for _ in range(100):
                if provider.subscribed_event.is_set():
                    break
                await asyncio.sleep(0.02)

            p1 = _make_raw_push_tick("510300.SH", now_box[0], last_price=4.0, ask1=4.001, bid1=3.999)
            p1["raw"]["seq"] = 1
            provider.push_tick(p1)
            for _ in range(100):
                if len(broker.buy_calls) == 1:
                    break
                await asyncio.sleep(0.02)
            assert len(broker.buy_calls) == 1  # o1 被本地拦截，只有 o2 发往 broker

            p2 = _make_raw_push_tick("510300.SH", now_box[0], last_price=4.0, ask1=4.001, bid1=3.999)
            p2["raw"]["seq"] = 2
            provider.push_tick(p2)
            for _ in range(100):
                if len(broker.cancel_calls) == 1 and all(
                    o.status == OrderStatus.canceled for o in engine._orders.values()
                ):
                    break
                await asyncio.sleep(0.02)
            assert len(broker.cancel_calls) == 1
            assert broker.cancel_calls[0].startswith("BRK-")
            assert all(o.status == OrderStatus.canceled for o in engine._orders.values())
        finally:
            engine.request_stop()
            await asyncio.wait_for(task, timeout=3.0)

    asyncio.run(_run())


def test_serial_tick_dispatcher_latency_budget_under_1ms():
    """验证串行消费空载框架热路径 p99 单帧处理时延远低于 1ms。"""

    done = threading.Event()
    total = 1000
    seen = 0

    def on_tick(tick: LiveTick) -> None:
        nonlocal seen
        seen += 1
        if seen == total:
            done.set()

    dispatcher = SerialTickDispatcher(on_tick=on_tick, maxsize=2048)
    dispatcher.start()
    try:
        dt = datetime(2026, 12, 25, 9, 30, 0)
        sample = _make_raw_push_tick("510300.SH", dt, last_price=4.0, ask1=4.001, bid1=3.999)
        for _ in range(total):
            assert dispatcher.enqueue(sample) is True
        assert done.wait(timeout=3.0)
    finally:
        dispatcher.stop(timeout=2.0)

    snap = dispatcher.metrics.snapshot()
    assert snap["frames_processed"] == total
    assert snap["compute_ms"]["p99"] < 1.0


class _StreamStatusOnlyProvider(_PushTickProvider):
    """仅提供 set_stream_status_callback 且首包带 SUBSCRIBED+resync_required 的行情源。"""

    set_status_callback = None  # 屏蔽基类名称，强制走 set_stream_status_callback 兼容路径

    def __init__(self, trade_days: Optional[List[date]] = None) -> None:
        super().__init__(trade_days=trade_days)
        self.stream_status_bound = False
        self.subscribe_count = 0

    def set_stream_status_callback(self, callback: Any) -> None:
        self.stream_status_bound = True
        self.status_callback = callback

    def subscribe_ticks(self, symbols: List[str]) -> None:
        self.subscribe_count += 1
        super().subscribe_ticks(symbols)
        # 模拟首包建连确认自带 resync_required=True，不应触发自重订死循环。
        if self.status_callback:
            self.status_callback({"code": "SUBSCRIBED", "resync_required": True})


def test_live_engine_stream_status_callback_fallback_and_initial_subscribed_filter(tmp_path: Path):
    """验证串行模式兼容 set_stream_status_callback，过滤首包 SUBSCRIBED 且后续断流仍触发重同步。"""

    provider = _StreamStatusOnlyProvider(trade_days=[date(2026, 12, 25)])
    broker = _SimulatedLiveBroker(available_cash=100_000.0)
    resync_reasons: List[str] = []
    strategy = tmp_path / "stream_status_fallback.py"
    strategy.write_text(
        """
from bullet_trade.core import api

def initialize(context):
    api.subscribe("510300.XSHG", "tick")
    api.g.reasons = []

def handle_tick(context, tick):
    api.g.last_px = tick.current

def on_tick_stream_resync(context, reason):
    api.g.reasons.append(reason)
""",
        encoding="utf-8",
    )

    async def _run() -> None:
        engine = LiveEngine(
            strategy_file=strategy,
            broker_factory=lambda: broker,
            data_provider=provider,
            now_provider=lambda: datetime(2026, 12, 25, 9, 30, 5),
            live_config={
                "runtime_dir": str(tmp_path / "rt_stream_cb"),
                "tick_dispatch_mode": "serial",
                "recovery_mode": "broker_ledger",
                "tick_reconnect_delay_seconds": 0.02,
                "account_sync_enabled": False,
                "order_sync_enabled": False,
            },
        )
        task = asyncio.create_task(engine.start())
        try:
            for _ in range(100):
                if provider.subscribed_event.is_set():
                    break
                await asyncio.sleep(0.02)
            assert provider.stream_status_bound is True
            # 首包 SUBSCRIBED+resync_required 不应触发任何重订
            await asyncio.sleep(0.06)
            assert engine.get_tick_runtime_metrics()["resync_count"] == 0
            assert provider.subscribe_count == 1

            # 后续真实断流事件必须正常触发重订
            provider.push_status({"code": "SUBSCRIBED", "resync_required": True, "reason": "mid_session_gap"})
            for _ in range(100):
                if engine.get_tick_runtime_metrics()["resync_count"] >= 1 and provider.subscribe_count >= 2:
                    break
                await asyncio.sleep(0.02)
            assert engine.get_tick_runtime_metrics()["resync_count"] >= 1
            assert provider.subscribe_count >= 2
            from bullet_trade.core import api as _api

            resync_reasons.extend(getattr(_api.g, "reasons", None) or [])
        finally:
            engine.request_stop()
            await asyncio.wait_for(task, timeout=3.0)

    asyncio.run(_run())
    assert "mid_session_gap" in resync_reasons


def test_live_tick_order_manager_syncs_settlement_without_cancel_at_and_on_immediate_fill(
    tmp_path: Path,
):
    """验证无 tick_cancel_at 的在途单及提交瞬间即成交的订单均会触发终态账本与持仓同步。"""

    now_box = [datetime(2026, 12, 25, 9, 36, 0)]
    provider = _PushTickProvider(trade_days=[date(2026, 12, 25)])
    broker = _SimulatedLiveBroker(available_cash=100_000.0)
    strategy = tmp_path / "no_cancel_at_settlement.py"
    strategy.write_text(
        """
from bullet_trade.core import api
from bullet_trade.core.orders import LimitOrderStyle

def initialize(context):
    api.subscribe("510300.XSHG", "tick")

def handle_tick(context, tick):
    seq = tick.extra["raw"]["seq"]
    if seq == 1:
        # 不设置 tick_cancel_at 的普通限价单，稍后在柜台成交
        api.order("510300.XSHG", 1000, style=LimitOrderStyle(4.0))
    elif seq == 2:
        # 第二笔在提交瞬间立即终态成交
        api.order("510300.XSHG", 500, style=LimitOrderStyle(4.0))
""",
        encoding="utf-8",
    )

    def _manual_fill_open_order(oid: str, price: float) -> None:
        with broker._lock:
            row = broker._orders[oid]
            amt = int(row["amount"])
            row["status"] = "filled"
            row["filled"] = amt
            broker.available_cash -= amt * price
            prev = broker._positions.get(row["security"])
            new_amt = (int(prev["amount"]) if prev else 0) + amt
            broker._positions[row["security"]] = {
                "security": row["security"],
                "amount": new_amt,
                "closeable_amount": new_amt,
                "avg_cost": price,
                "current_price": price,
                "market_value": new_amt * price,
            }
            broker._trades.append(
                {
                    "trade_id": f"TRD-{oid}",
                    "order_id": oid,
                    "security": row["security"],
                    "amount": amt,
                    "price": price,
                    "time": now_box[0],
                }
            )

    async def _run() -> None:
        engine = LiveEngine(
            strategy_file=strategy,
            broker_factory=lambda: broker,
            data_provider=provider,
            now_provider=lambda: now_box[0],
            live_config={
                "runtime_dir": str(tmp_path / "rt_settle"),
                "tick_dispatch_mode": "serial",
                "recovery_mode": "broker_ledger",
                "tick_cancel_poll_interval_seconds": 0.02,
                "tick_post_order_sync_enabled": False,
                "account_sync_enabled": False,
                "order_sync_enabled": False,
            },
        )
        task = asyncio.create_task(engine.start())
        try:
            for _ in range(100):
                if provider.subscribed_event.is_set():
                    break
                await asyncio.sleep(0.02)

            # 1) 无 tick_cancel_at 在途单成交后，必须自动触发终态账本同步
            p1 = _make_raw_push_tick("510300.SH", now_box[0], last_price=4.0, ask1=4.0, bid1=3.999)
            p1["raw"]["seq"] = 1
            provider.push_tick(p1)
            for _ in range(100):
                if len(broker._orders) == 1:
                    break
                await asyncio.sleep(0.02)
            first_oid = next(iter(broker._orders.keys()))
            _manual_fill_open_order(first_oid, price=4.0)
            for _ in range(100):
                pos = engine._portfolio.positions.get("510300.XSHG")
                if pos is not None and pos.total_amount == 1000:
                    break
                await asyncio.sleep(0.02)
            assert engine._portfolio.positions["510300.XSHG"].total_amount == 1000
            assert engine._portfolio.available_cash == pytest.approx(96_000.0)

            # 2) 提交返回时订单已立即可见为 filled 终态，也必须立刻同步账本
            orig_buy = broker.buy

            async def _instant_fill_buy(security, amount, price=None, **kwargs):
                oid = await orig_buy(security, amount, price=price, **kwargs)
                _manual_fill_open_order(oid, price=4.0)
                with engine._state_lock:
                    for ord_obj in engine._orders.values():
                        if ord_obj.security == security and ord_obj.amount == amount:
                            ord_obj.status = OrderStatus.filled
                            ord_obj.filled = amount
                return oid

            broker.buy = _instant_fill_buy  # type: ignore[assignment]
            p2 = _make_raw_push_tick("510300.SH", now_box[0], last_price=4.0, ask1=4.0, bid1=3.999)
            p2["raw"]["seq"] = 2
            provider.push_tick(p2)
            for _ in range(100):
                pos = engine._portfolio.positions.get("510300.XSHG")
                if pos is not None and pos.total_amount == 1500:
                    break
                await asyncio.sleep(0.02)
            assert engine._portfolio.positions["510300.XSHG"].total_amount == 1500
            assert engine._portfolio.available_cash == pytest.approx(94_000.0)
        finally:
            engine.request_stop()
            await asyncio.wait_for(task, timeout=3.0)

    asyncio.run(_run())


def test_serial_tick_dispatch_isolates_order_queue_from_global_thread(tmp_path: Path):
    """验证串行 Tick 线程使用 _order_queue_scope 隔离下单，不会吞走主线程全局队列订单。"""

    from bullet_trade.core.orders import LimitOrderStyle as _LimitOrderStyle
    from bullet_trade.core.orders import _drain_order_queue, order as _create_order

    provider = _PushTickProvider(trade_days=[date(2026, 12, 25)])
    broker = _SimulatedLiveBroker(available_cash=100_000.0)
    strategy = tmp_path / "isolated_queue.py"
    strategy.write_text(
        """
from bullet_trade.core import api
from bullet_trade.core.orders import LimitOrderStyle

def initialize(context):
    api.subscribe("510300.XSHG", "tick")

def handle_tick(context, tick):
    api.order("510300.XSHG", 200, style=LimitOrderStyle(4.0))
""",
        encoding="utf-8",
    )

    _drain_order_queue()
    try:
        engine = LiveEngine(
            strategy_file=strategy,
            broker_factory=lambda: broker,
            data_provider=provider,
            now_provider=lambda: datetime(2026, 12, 25, 9, 37, 0),
            live_config={
                "runtime_dir": str(tmp_path / "rt_iso"),
                "tick_dispatch_mode": "serial",
                "recovery_mode": "broker_ledger",
                "account_sync_enabled": False,
                "order_sync_enabled": False,
            },
        )
        enqueued: List[Any] = []

        class _CaptureManager:
            def enqueue_orders(self, orders: Any) -> None:
                enqueued.extend(orders)

        engine._market_callbacks_enabled = True
        engine._tick_order_manager = _CaptureManager()  # type: ignore[assignment]
        engine.handle_tick_func = lambda ctx, tick: _create_order(
            "510300.XSHG", 200, style=_LimitOrderStyle(4.0)
        )

        # 模拟主线程调度回调在全局队列留有一笔订单，Tick 线程串行派发绝不得误抽走它
        main_order = _create_order("510500.XSHG", 300, style=_LimitOrderStyle(5.0))
        assert main_order is not None

        tick = normalize_live_tick(
            _make_raw_push_tick("510300.SH", datetime(2026, 12, 25, 9, 37, 0), last_price=4.0, ask1=4.0, bid1=3.999)
        )
        worker = threading.Thread(target=engine._dispatch_serial_tick, args=(tick,))
        worker.start()
        worker.join(timeout=3.0)
        assert not worker.is_alive()

        assert [o.security for o in enqueued] == ["510300.XSHG"]
        remained = _drain_order_queue()
        assert [o.security for o in remained] == ["510500.XSHG"]
    finally:
        _drain_order_queue()


def test_live_tick_cancel_retries_with_backoff_beyond_three_failures(tmp_path: Path):
    """验证撤单前 3 次失败后按指数退避继续重试直至成功，避免静默悬单至收盘。"""

    now_box = [datetime(2026, 12, 25, 9, 38, 0)]
    provider = _PushTickProvider(trade_days=[date(2026, 12, 25)])
    broker = _SimulatedLiveBroker(available_cash=100_000.0)
    cancel_tries = [0]
    orig_cancel = broker.cancel_order

    async def _flaky_cancel(order_id: str) -> bool:
        cancel_tries[0] += 1
        if cancel_tries[0] <= 3:
            raise ConnectionError("transient_gateway_blip")
        return await orig_cancel(order_id)

    broker.cancel_order = _flaky_cancel  # type: ignore[assignment]
    strategy = tmp_path / "retry_cancel.py"
    strategy.write_text(
        """
from datetime import timedelta
from bullet_trade.core import api
from bullet_trade.core.orders import LimitOrderStyle

def initialize(context):
    api.subscribe("510300.XSHG", "tick")

def handle_tick(context, tick):
    if not getattr(api.g, "sent", False):
        api.g.sent = True
        o = api.order("510300.XSHG", 1000, style=LimitOrderStyle(4.0))
        o.extra["tick_cancel_at"] = (context.current_dt + timedelta(milliseconds=60)).isoformat()
""",
        encoding="utf-8",
    )

    async def _run() -> None:
        engine = LiveEngine(
            strategy_file=strategy,
            broker_factory=lambda: broker,
            data_provider=provider,
            now_provider=lambda: now_box[0],
            live_config={
                "runtime_dir": str(tmp_path / "rt_retry"),
                "tick_dispatch_mode": "serial",
                "recovery_mode": "broker_ledger",
                "tick_cancel_poll_interval_seconds": 0.02,
                "account_sync_enabled": False,
                "order_sync_enabled": False,
            },
        )
        task = asyncio.create_task(engine.start())
        try:
            for _ in range(100):
                if provider.subscribed_event.is_set():
                    break
                await asyncio.sleep(0.02)
            # 缩短测试退避基准以便快速验证第 4 次成功撤单
            engine._tick_order_manager._cancel_retry_base = 0.02
            engine._tick_order_manager._cancel_retry_max = 0.05

            provider.push_tick(
                _make_raw_push_tick("510300.SH", now_box[0], last_price=4.0, ask1=4.0, bid1=3.999)
            )
            for _ in range(100):
                if len(broker.buy_calls) == 1:
                    break
                await asyncio.sleep(0.02)

            now_box[0] = now_box[0] + timedelta(seconds=1)
            for _ in range(150):
                orders = list(engine._orders.values())
                if orders and orders[0].status == OrderStatus.canceled:
                    break
                await asyncio.sleep(0.02)

            order = list(engine._orders.values())[0]
            assert cancel_tries[0] == 4
            assert order.status == OrderStatus.canceled
            assert order.extra.get("cancel_attempts") == 4
        finally:
            engine.request_stop()
            await asyncio.wait_for(task, timeout=3.0)

    asyncio.run(_run())


def test_serial_status_handler_filters_initial_subscribed_after_connected_and_keeps_disconnect(
    tmp_path: Path,
):
    """验证建连先收 CONNECTED 再收首包 SUBSCRIBED 仍正确过滤，且首包前断线立即触发重同步。"""

    strategy = tmp_path / "status_seq.py"
    strategy.write_text("def initialize(context):\n    pass\n", encoding="utf-8")
    engine = LiveEngine(
        strategy_file=strategy,
        broker_factory=lambda: _SimulatedLiveBroker(),
        live_config={
            "runtime_dir": str(tmp_path / "rt_status_seq"),
            "tick_dispatch_mode": "serial",
            "recovery_mode": "broker_ledger",
        },
    )

    events_seen: List[Dict[str, Any]] = []

    class _StubDispatcher:
        def on_status(self, info: Any) -> None:
            events_seen.append(dict(info))

    engine._serial_tick_dispatcher = _StubDispatcher()  # type: ignore[assignment]

    # 场景 1: CONNECTED -> 首包 SUBSCRIBED(resync=True) -> 中盘 SUBSCRIBED(resync=True)
    h1 = engine._build_serial_status_handler()
    h1({"code": "CONNECTED", "connected": True, "resync_required": False})
    h1({"code": "SUBSCRIBED", "connected": True, "resync_required": True})
    h1({"code": "SUBSCRIBED", "connected": True, "resync_required": True, "reason": "gap"})
    assert [e["resync_required"] for e in events_seen] == [False, False, True]

    # 场景 2: 首包 SUBSCRIBED 之前先遇断线，必须立刻放行且后续 SUBSCRIBED 不再误过滤
    events_seen.clear()
    h2 = engine._build_serial_status_handler()
    h2({"code": "DISCONNECTED", "connected": False, "resync_required": True})
    h2({"code": "SUBSCRIBED", "connected": True, "resync_required": True})
    assert [e["resync_required"] for e in events_seen] == [True, True]


def test_serial_tick_exception_rejects_unsubmitted_orders_without_ghost_open_orders(
    tmp_path: Path,
):
    """验证 handle_tick 下单后抛异常时：绝不发往 Broker 且订单显式置为 rejected，不留幽灵在途单。"""

    provider = _PushTickProvider(trade_days=[date(2026, 12, 25)])
    broker = _SimulatedLiveBroker(available_cash=100_000.0)
    strategy = tmp_path / "order_then_boom.py"
    strategy.write_text(
        """
from bullet_trade.core import api
from bullet_trade.core.orders import LimitOrderStyle

def initialize(context):
    api.subscribe("510300.XSHG", "tick")

def handle_tick(context, tick):
    api.order("510300.XSHG", 1000, style=LimitOrderStyle(4.0))
    raise RuntimeError("crash_before_setting_cancel_at")
""",
        encoding="utf-8",
    )

    async def _run() -> None:
        engine = LiveEngine(
            strategy_file=strategy,
            broker_factory=lambda: broker,
            data_provider=provider,
            now_provider=lambda: datetime(2026, 12, 25, 9, 39, 0),
            live_config={
                "runtime_dir": str(tmp_path / "rt_ghost"),
                "tick_dispatch_mode": "serial",
                "recovery_mode": "broker_ledger",
                "fail_on_tick_error": False,
                "account_sync_enabled": False,
                "order_sync_enabled": False,
            },
        )
        task = asyncio.create_task(engine.start())
        try:
            for _ in range(100):
                if provider.subscribed_event.is_set():
                    break
                await asyncio.sleep(0.02)
            provider.push_tick(
                _make_raw_push_tick("510300.SH", datetime(2026, 12, 25, 9, 39, 0), last_price=4.0, ask1=4.0, bid1=3.999)
            )
            for _ in range(100):
                if engine.get_tick_runtime_metrics().get("callback_errors", 0) >= 1:
                    break
                await asyncio.sleep(0.02)
            await asyncio.sleep(0.05)
            assert len(broker.buy_calls) == 0
            assert len(engine._orders) == 1
            aborted = next(iter(engine._orders.values()))
            assert aborted.status == OrderStatus.rejected
            assert aborted.extra.get("reject_reason") == "handle_tick_exception"
            assert aborted.extra.get("broker_called") is False
            assert engine.get_open_orders() == {}
        finally:
            engine.request_stop()
            await asyncio.wait_for(task, timeout=3.0)

    asyncio.run(_run())



