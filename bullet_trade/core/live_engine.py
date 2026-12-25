"""
LiveEngine

异步实盘引擎：
- 结合 AsyncScheduler + EventBus 驱动策略 run_daily/handle_data 钩子
- 感知交易时段并记录延迟，自动跳过午休和收盘后
- 统一券商生命周期、后台任务、tick 订阅和运行态持久化
"""

from __future__ import annotations

import asyncio
from contextlib import nullcontext
import os
import re
import sys
import threading
from dataclasses import dataclass
from datetime import datetime, timedelta, time as Time, date
import importlib
import hashlib
import inspect
import unicodedata
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple
import pandas as pd

from .async_scheduler import AsyncScheduler, OverlapStrategy
from .event_bus import EventBus
from .events import (
    AfterTradingEndEvent,
    BeforeTradingStartEvent,
    EveryMinuteEvent,
    MarketCloseEvent,
    MarketOpenEvent,
    SystemStartEvent,
    SystemStopEvent,
    TradingDayEndEvent,
    TradingDayStartEvent,
)
from .globals import g, log
from .models import (
    Context, Portfolio, Position, Order, Trade, OrderStyle, OrderStatus, security_code_aliases,
)
from .runtime import set_current_engine
from .scheduler import (
    get_market_periods,
    parse_market_periods_string,
    get_tasks,
    get_trade_calendar,
    run_daily,
    run_weekly,
    run_monthly,
    set_trade_calendar,
    unschedule_all,
)
from . import scheduler as sync_scheduler
from .settings import (
    get_settings,
    set_option,
    reset_settings,
    set_benchmark,
    set_order_cost,
    set_slippage,
    OrderCost,
    FixedSlippage,
    PriceRelatedSlippage,
    StepRelatedSlippage,
)
from ..data.api import (
    get_current_data,
    set_current_context,
    get_security_info,
    get_data_provider,
    set_data_provider,
)
from ..data.providers.base import DataProvider
from .live_tick_runtime import (
    BrokerLedgerSnapshot,
    LiveTick,
    LiveTickOrderManager,
    SerialTickDispatcher,
    TERMINAL_ORDER_STATUSES,
    parse_tick_cancel_at,
)
from ..utils.env_loader import (
    get_broker_config,
    get_live_trade_config,
    parse_bool,
)
from ..broker import BrokerBase, create_broker
from ..remote import RemoteSubmissionUnknownError
from ..remote.submission import find_submission_order
from ..market_data import (
    CapabilityRequest,
    DataCapabilityUnavailableError,
    DataSourceRouter,
    RouteDecision,
    StrategyCapabilityPreflight,
    StrategyCapabilityProfile,
    StrategyCapabilityRequirements,
)
from .live_runtime import (
    LiveRuntimePersistenceError,
    assert_live_runtime_healthy,
    init_live_runtime,
    start_g_autosave,
    stop_g_autosave,
    save_g,
    load_scheduler_cursor,
    persist_scheduler_cursor,
    load_subscription_state,
    persist_subscription_state,
    runtime_restored,
    load_strategy_metadata,
    persist_strategy_metadata,
)
from .orders import (
    get_order_queue,
    MarketOrderStyle,
    LimitOrderStyle,
    _complete_order_batch,
    _drain_order_queue,
    _order_batch_scope,
    _order_queue_scope,
    _OrderBatchContext,
    _reject_order_batch,
)
from .live_lock import (
    ManagedLiveLock,
    build_lock_metadata,
    get_live_lock_dir,
)
from .risk_control import get_global_risk_controller
from .engine import PRE_MARKET_OFFSET, BacktestEngine
from . import pricing

POST_MARKET_OFFSET = timedelta(minutes=31)


@dataclass
class LiveConfig:
    order_max_volume: int
    trade_max_wait_time: int
    event_time_out: int
    strategy_name: Optional[str]
    scheduler_market_periods: Optional[str]
    account_sync_interval: int
    account_sync_enabled: bool
    order_sync_interval: int
    order_sync_enabled: bool
    g_autosave_interval: int
    g_autosave_enabled: bool
    tick_subscription_limit: int
    tick_sync_interval: int
    tick_sync_enabled: bool
    risk_check_interval: int
    risk_check_enabled: bool
    broker_heartbeat_interval: int
    runtime_dir: str
    buy_price_percent: float
    sell_price_percent: float
    calendar_skip_weekend: bool = True
    calendar_retry_minutes: int = 1
    portfolio_refresh_throttle_ms: int = 200
    fail_on_schedule_error: bool = False
    checkpoint_persistence_enabled: bool = False
    tick_dispatch_mode: str = "legacy"
    tick_queue_maxsize: int = 4096
    tick_reconnect_delay_seconds: float = 5.0
    tick_order_async_dispatch: bool = True
    tick_post_order_sync_enabled: bool = False
    tick_cancel_poll_interval_seconds: float = 0.25
    tick_depth_size_unit: str = "lots"
    fail_on_tick_error: bool = False
    recovery_mode: str = "checkpoint"

    @classmethod
    def load(cls, overrides: Optional[Dict[str, Any]] = None) -> "LiveConfig":
        raw = get_live_trade_config()
        if overrides:
            raw.update(overrides)
        checkpoint_persistence_enabled = parse_bool(
            raw.get(
                "checkpoint_persistence_enabled",
                raw.get("enforce_checkpoint_persistence"),
            ),
            default=False,
        )
        tick_dispatch_mode = str(raw.get("tick_dispatch_mode", "legacy") or "legacy").strip().lower()
        if tick_dispatch_mode not in {"legacy", "serial"}:
            raise ValueError(f"不支持的 tick_dispatch_mode: {tick_dispatch_mode}")
        recovery_mode = str(raw.get("recovery_mode", "checkpoint") or "checkpoint").strip().lower()
        if recovery_mode not in {"checkpoint", "broker_ledger"}:
            raise ValueError(f"不支持的 recovery_mode: {recovery_mode}")
        if recovery_mode == "broker_ledger" and checkpoint_persistence_enabled:
            raise ValueError("broker_ledger 恢复模式与严格 checkpoint_persistence_enabled 互斥")
        tick_depth_size_unit = (
            str(raw.get("tick_depth_size_unit", "lots") or "lots").strip().lower()
        )
        if tick_depth_size_unit not in {"lots", "shares"}:
            raise ValueError(f"不支持的 tick_depth_size_unit: {tick_depth_size_unit}")
        tick_queue_maxsize = int(raw.get("tick_queue_maxsize", 4096))
        if tick_queue_maxsize <= 0:
            raise ValueError("tick_queue_maxsize 必须大于 0")
        return cls(
            order_max_volume=int(raw.get("order_max_volume", 1_000_000)),
            trade_max_wait_time=int(raw.get("trade_max_wait_time", 16)),
            event_time_out=int(raw.get("event_time_out", 60)),
            strategy_name=raw.get("strategy_name"),
            scheduler_market_periods=raw.get("scheduler_market_periods"),
            account_sync_interval=int(raw.get("account_sync_interval", 60)),
            account_sync_enabled=parse_bool(raw.get("account_sync_enabled"), default=True),
            order_sync_interval=int(raw.get("order_sync_interval", 10)),
            order_sync_enabled=parse_bool(raw.get("order_sync_enabled"), default=True),
            g_autosave_interval=int(raw.get("g_autosave_interval", 60)),
            g_autosave_enabled=(
                False
                if (checkpoint_persistence_enabled or recovery_mode == "broker_ledger")
                else parse_bool(raw.get("g_autosave_enabled"), default=True)
            ),
            tick_subscription_limit=int(raw.get("tick_subscription_limit", 100)),
            tick_sync_interval=int(raw.get("tick_sync_interval", 2)),
            tick_sync_enabled=parse_bool(raw.get("tick_sync_enabled"), default=True),
            risk_check_interval=int(raw.get("risk_check_interval", 300)),
            risk_check_enabled=parse_bool(raw.get("risk_check_enabled"), default=False),
            broker_heartbeat_interval=int(raw.get("broker_heartbeat_interval", 30)),
            runtime_dir=str(raw.get("runtime_dir", "./runtime")),
            buy_price_percent=float(raw.get("market_buy_price_percent", 0.015)),
            sell_price_percent=float(raw.get("market_sell_price_percent", -0.015)),
            calendar_skip_weekend=parse_bool(raw.get("calendar_skip_weekend"), default=True),
            calendar_retry_minutes=int(raw.get("calendar_retry_minutes", 1)),
            portfolio_refresh_throttle_ms=int(raw.get("portfolio_refresh_throttle_ms", 200)),
            fail_on_schedule_error=parse_bool(raw.get("fail_on_schedule_error"), default=False),
            checkpoint_persistence_enabled=checkpoint_persistence_enabled,
            tick_dispatch_mode=tick_dispatch_mode,
            tick_queue_maxsize=tick_queue_maxsize,
            tick_reconnect_delay_seconds=float(raw.get("tick_reconnect_delay_seconds", 5.0)),
            tick_order_async_dispatch=parse_bool(
                raw.get("tick_order_async_dispatch"), default=True
            ),
            tick_post_order_sync_enabled=parse_bool(
                raw.get("tick_post_order_sync_enabled"), default=False
            ),
            tick_cancel_poll_interval_seconds=float(
                raw.get("tick_cancel_poll_interval_seconds", 0.25)
            ),
            tick_depth_size_unit=tick_depth_size_unit,
            fail_on_tick_error=parse_bool(raw.get("fail_on_tick_error"), default=False),
            recovery_mode=recovery_mode,
        )


@dataclass
class _ResolvedOrder:
    security: str
    amount: int
    is_buy: bool
    price: Optional[float]
    last_price: float
    wait_timeout: Optional[float]
    is_market: bool


class LiveEngine:
    """
    实盘事件引擎。

    - run(): 同步入口，封装 asyncio 事件循环
    - start(): 异步入口，便于测试
    """

    is_live: bool = True

    def __init__(
        self,
        strategy_file: Path | str,
        *,
        broker_name: Optional[str] = None,
        live_config: Optional[Dict[str, Any]] = None,
        broker_factory: Optional[Callable[[], BrokerBase]] = None,
        data_provider: Optional[Any] = None,
        data_provider_factory: Optional[Callable[[], Any]] = None,
        now_provider: Optional[Callable[[], datetime]] = None,
        sleep_provider: Optional[Callable[[float], Awaitable[None]]] = None,
        data_source_router: Optional[DataSourceRouter] = None,
        strategy_capability_requirements: Optional[StrategyCapabilityRequirements] = None,
    ):
        self.strategy_path = Path(strategy_file).resolve()
        self.broker_name = broker_name
        self.config = LiveConfig.load(live_config)
        self._broker_factory = broker_factory
        self._data_provider = data_provider
        self._data_provider_factory = data_provider_factory
        self._owns_data_provider = data_provider_factory is not None
        self._previous_global_provider: Optional[Any] = None
        self._global_provider_overridden: bool = False
        self._now = now_provider or datetime.now
        self._sleep = sleep_provider
        self.data_source_router = data_source_router
        self.strategy_capability_requirements = strategy_capability_requirements
        self.strategy_capability_preflight: Optional[StrategyCapabilityPreflight] = None
        self._dynamic_capability_decisions: Dict[str, RouteDecision] = {}
        self._startup_phase = "created"
        self._market_callbacks_enabled = False
        self._schedule_batch_active = False
        self._schedule_batch_failed_reason: Optional[str] = None
        self._state_lock = threading.RLock()
        self._in_serial_tick_callback: bool = False
        self._serial_tick_dispatcher: Optional[SerialTickDispatcher] = None
        self._tick_order_manager: Optional[LiveTickOrderManager] = None
        self._last_ledger_recovery: Optional[BrokerLedgerSnapshot] = None

        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._stop_event: Optional[asyncio.Event] = None
        self._background_tasks: List[asyncio.Task] = []

        self.event_bus: Optional[EventBus] = None
        self.async_scheduler: Optional[AsyncScheduler] = None
        self.broker: Optional[BrokerBase] = None

        self._portfolio = Portfolio()
        self.portfolio_proxy = LivePortfolioProxy(self, self._portfolio)
        self.context = Context(portfolio=self.portfolio_proxy, current_dt=self._now())

        self._strategy_loader: Optional[BacktestEngine] = None
        self.initialize_func: Optional[Callable] = None
        self.before_trading_start_func: Optional[Callable] = None
        self.handle_data_func: Optional[Callable] = None
        self.after_trading_end_func: Optional[Callable] = None
        self.process_initialize_func: Optional[Callable] = None
        self.after_code_changed_func: Optional[Callable] = None
        self.handle_tick_func: Optional[Callable] = None
        self.on_broker_ledger_recovered_func: Optional[Callable] = None
        self.on_tick_stream_resync_func: Optional[Callable] = None

        self._current_day: Optional[date] = None
        self._previous_trade_day: Optional[date] = None
        self._market_periods: List[Tuple[Time, Time]] = []
        self._open_dt: Optional[datetime] = None
        self._close_dt: Optional[datetime] = None
        self._pre_open_dt: Optional[datetime] = None
        self._post_close_dt: Optional[datetime] = None
        self._markers_fired: Set[str] = set()
        self._last_schedule_dt: Optional[datetime] = None
        self._trade_calendar: Dict[date, Dict[str, Any]] = {}
        self._strategy_start_date: Optional[date] = None

        self._tick_symbols: Set[str] = set()
        self._tick_markets: Set[str] = set()
        self._latest_ticks: Dict[str, Any] = {}
        self._security_name_cache: Dict[str, str] = {}

        self._risk = get_global_risk_controller() if self.config.risk_check_enabled else None
        self._order_lock: Optional[asyncio.Lock] = None
        self._last_account_refresh: Optional[datetime] = None
        self._orders: Dict[str, Order] = {}
        self._trades: Dict[str, Trade] = {}
        self._broker_order_index: Dict[str, str] = {}
        self._pending_submissions: Dict[str, Tuple[Order, _ResolvedOrder, Dict[str, Any]]] = {}
        self._order_snapshot_debug_signatures: Dict[str, Tuple[Any, ...]] = {}
        self._calendar_guard = TradingCalendarGuard(
            self.config,
            provider_getter=(
                self._resolve_data_provider
                if (data_provider is not None or data_provider_factory is not None)
                else None
            ),
        )
        self._initial_nav_synced: bool = False
        self._provider_tick_callback_bound: bool = False
        self._tick_subscription_updated: bool = False
        self._runtime_lock: Optional[ManagedLiveLock] = None
        self._instance_lock: Optional[ManagedLiveLock] = None
        self._g_autosave_started: bool = False
        self._runtime_ready_for_final_save: bool = False
        self.defer_order_processing: bool = self.config.checkpoint_persistence_enabled

    def request_stop(self) -> None:
        """线程安全地请求实盘引擎优雅停止。

        Side Effects:
            置位引擎停止事件；若事件循环正在运行则通过 ``call_soon_threadsafe`` 立即唤醒。
        """

        loop = self._loop
        stop_event = self._stop_event
        if stop_event is None:
            return
        if loop is not None and loop.is_running():
            try:
                running_loop = asyncio.get_running_loop()
            except RuntimeError:
                running_loop = None
            if running_loop is loop:
                stop_event.set()
            else:
                loop.call_soon_threadsafe(stop_event.set)
        else:
            stop_event.set()

    def is_serial_tick_mode(self) -> bool:
        """判断是否启用高频串行 Tick 实盘模式。

        Returns:
            bool: ``tick_dispatch_mode == "serial"`` 时返回 True。
        """

        cfg = getattr(self, "config", None)
        return getattr(cfg, "tick_dispatch_mode", "legacy") == "serial"

    def is_broker_ledger_recovery(self) -> bool:
        """判断是否启用 Broker/账本权威恢复模式。

        Returns:
            bool: ``recovery_mode == "broker_ledger"`` 时返回 True。
        """

        cfg = getattr(self, "config", None)
        return getattr(cfg, "recovery_mode", "checkpoint") == "broker_ledger"

    def get_tick_runtime_metrics(self) -> Dict[str, Any]:
        """获取串行 Tick 调度器的运行指标快照（非串行模式返回空字典）。

        Returns:
            Dict[str, Any]: 队列堆积、延迟分布与断流重连统计。
        """

        dispatcher = self._serial_tick_dispatcher
        return dispatcher.metrics.snapshot() if dispatcher is not None else {}

    def _resolve_data_provider(self) -> Any:
        """解析当前实盘使用的行情数据提供者（优先显式注入的解耦 Provider）。

        Returns:
            Any: 显式注入的行情提供者或全局默认 DataProvider。
        """

        if self._data_provider is not None:
            return self._data_provider
        return get_data_provider()

    def _ensure_data_provider_created(self) -> None:
        """按需构造显式注入的解耦行情提供者，并在兼容时同步到数据层。

        Side Effects:
            调用 ``data_provider_factory`` 创建实例；若属于 ``DataProvider`` 子类，
            同步设置全局数据源以便策略内 ``get_price``/``get_trade_days`` 复用，
            并在引擎退出时恢复原全局数据源。
        """

        if self._data_provider is None and self._data_provider_factory is not None:
            self._data_provider = self._data_provider_factory()
            self._owns_data_provider = True
        if isinstance(self._data_provider, DataProvider):
            if not self._global_provider_overridden:
                try:
                    from ..data import api as data_api_module

                    self._previous_global_provider = getattr(data_api_module, "_provider", None)
                except Exception:
                    self._previous_global_provider = None
                set_data_provider(self._data_provider)
                self._global_provider_overridden = True

    @staticmethod
    def _amount_from_value(value: float, price: float) -> int:
        """把市值按价格换算为股数，并修正浮点数贴近整数时的截断误差。

        Args:
            value: 需要换算的市值，非正数按 0 股处理。
            price: 换算价格，非正数按 0 股处理。

        Returns:
            int: 不超过目标市值的股数；若浮点计算结果极接近整数，则返回该整数。
        """

        if value <= 0 or price <= 0:
            return 0
        raw_amount = float(value) / float(price)
        nearest_amount = round(raw_amount)
        tolerance = max(1e-9, abs(raw_amount) * 1e-12)
        if abs(raw_amount - nearest_amount) <= tolerance:
            return int(nearest_amount)
        return int(raw_amount)

    # ------------------------------------------------------------------
    # 公共入口
    # ------------------------------------------------------------------

    def run(self) -> int:
        """
        启动 LiveEngine（同步封装）。
        """
        if not self.strategy_path.exists():
            print(f"策略文件不存在: {self.strategy_path}")
            return 1

        exit_code = 0
        try:
            asyncio.run(self.start())
        except KeyboardInterrupt:
            log.info("用户终止实盘运行")
        except Exception as exc:
            log.error(f"实盘引擎异常退出: {exc}", exc_info=True)
            exit_code = 2
        finally:
            if (
                getattr(self, "_runtime_ready_for_final_save", False)
                and not self.is_broker_ledger_recovery()
            ):
                try:
                    save_g()
                except Exception as exc:
                    log.error(f"实盘引擎最终状态保存失败: {exc}", exc_info=True)
                    exit_code = 2
        return exit_code

    async def start(self) -> None:
        """
        异步入口，便于测试复用。
        """
        self._loop = asyncio.get_running_loop()
        self._stop_event = asyncio.Event()
        self._order_lock = asyncio.Lock()
        self.event_bus = EventBus(self._loop)
        self.async_scheduler = AsyncScheduler()
        self._runtime_ready_for_final_save = False

        bootstrapped = False
        try:
            await self._bootstrap()
            self._runtime_ready_for_final_save = True
            bootstrapped = True
            await self.event_bus.emit(SystemStartEvent())
            await self._run_loop()
        finally:
            if bootstrapped:
                await self.event_bus.emit(SystemStopEvent())
            await self._shutdown()
        dispatcher = self._serial_tick_dispatcher
        if dispatcher is not None and dispatcher.fatal_error is not None:
            raise dispatcher.fatal_error

    # ------------------------------------------------------------------
    # 初始化 & 清理
    # ------------------------------------------------------------------

    async def _bootstrap(self) -> None:
        log.info("初始化 Live 引擎")
        self._startup_phase = "preflight"
        self._market_callbacks_enabled = False
        if not self.strategy_path.exists():
            raise FileNotFoundError(f"策略文件不存在: {self.strategy_path}")

        self._strategy_loader = BacktestEngine(strategy_file=str(self.strategy_path))
        self._strategy_loader.load_strategy()
        self.initialize_func = self._strategy_loader.initialize_func
        self.handle_data_func = self._strategy_loader.handle_data_func
        self.before_trading_start_func = self._strategy_loader.before_trading_start_func
        self.after_trading_end_func = self._strategy_loader.after_trading_end_func
        module = sys.modules.get("strategy")
        if module:
            self.handle_tick_func = getattr(module, "handle_tick", None)
            if self.process_initialize_func is None:
                self.process_initialize_func = getattr(module, "process_initialize", None)
            self.after_code_changed_func = getattr(module, "after_code_changed", None)
            self.on_broker_ledger_recovered_func = getattr(
                module,
                "on_broker_ledger_recovered",
                getattr(module, "recover_from_broker_ledger", None),
            )
            self.on_tick_stream_resync_func = getattr(module, "on_tick_stream_resync", None)
            if self.strategy_capability_requirements is None:
                self.strategy_capability_requirements = (
                    self._read_static_strategy_capability_requirements(module)
                )
        else:
            self.handle_tick_func = None
            self.after_code_changed_func = None
            self.on_broker_ledger_recovered_func = None
            self.on_tick_stream_resync_func = None

        self._ensure_data_provider_created()
        self._ensure_broker_created()
        self._acquire_live_locks()

        if not self.is_broker_ledger_recovery():
            init_live_runtime(self.config.runtime_dir)
        (
            restored_runtime,
            metadata,
            symbols,
            markets,
            restored_cursor,
        ) = self._load_and_validate_runtime_snapshot()
        self._last_schedule_dt = restored_cursor
        if self._last_schedule_dt:
            current_minute = self._now().replace(second=0, microsecond=0)
            if self._last_schedule_dt > current_minute:
                if self.config.checkpoint_persistence_enabled:
                    raise RuntimeError("严格 checkpoint 模式检测到未来调度游标，拒绝启动")
                log.warning("检测到历史调度游标晚于当前系统时间，已忽略此前的游标值。")
                self._last_schedule_dt = None
        self._preflight_live_components()
        g.live_trade = True

        reset_settings()
        set_current_engine(self)
        set_current_context(self.context)
        self.context.run_params["run_type"] = "LIVE"
        self.context.run_params["is_live"] = True
        self.context.require_data_capabilities = self.require_data_capabilities

        current_hash = self._compute_strategy_hash()
        metadata_applied = False
        if restored_runtime and metadata:
            metadata_applied = self._restore_strategy_metadata(metadata)
            if not metadata_applied:
                if self.config.checkpoint_persistence_enabled:
                    raise RuntimeError("严格 checkpoint 模式无法完整恢复策略元数据，拒绝重新执行 initialize()")
                log.warning("检测到历史 g 状态但缺少策略元数据，将重新执行 initialize()")
            elif (
                "strategy_capability_requirements" not in metadata
                and self._callable_references_capability_api(self.initialize_func)
            ):
                metadata_applied = False
                log.warning(
                    "历史策略元数据缺少能力声明，且 initialize() 引用了 "
                    "require_data_capabilities，本次将重新执行 initialize()"
                )

        log.debug(
            "LiveEngine restore status: restored_runtime=%s, metadata_applied=%s",
            restored_runtime,
            metadata_applied,
        )

        self._startup_phase = "initialize"
        if not restored_runtime or not metadata_applied:
            await self._call_hook(self.initialize_func)

        self._apply_market_period_override()

        hash_changed = (
            bool(metadata)
            and metadata.get("strategy_hash")
            and metadata.get("strategy_hash") != current_hash
        )
        if metadata:
            log.debug(
                "LiveEngine: metadata_hash=%s, current_hash=%s, restored=%s",
                metadata.get("strategy_hash"),
                current_hash,
                hash_changed,
            )
        if hash_changed and self.after_code_changed_func:
            await self._call_hook(self.after_code_changed_func)

        self._finalize_strategy_capabilities()

        self._startup_phase = "connecting"
        self._init_broker()
        if self.is_broker_ledger_recovery():
            ledger_snapshot = self._recover_from_broker_ledger()
            if self.on_broker_ledger_recovered_func:
                await self._call_hook(self.on_broker_ledger_recovered_func, ledger_snapshot)
        self._startup_phase = "ready"

        await self._call_hook(self.process_initialize_func)
        self._market_callbacks_enabled = True

        self._dedupe_scheduler_tasks()

        # 若策略已通过 run_daily/run_weekly 注册了相同函数，则避免 LiveEngine 再直接调用，防止重复触发
        try:
            tasks = get_tasks()
            if self.before_trading_start_func and any(
                t.func is self.before_trading_start_func for t in tasks
            ):
                log.debug("LiveEngine: before_market_open 已通过调度注册，跳过直接调用钩子")
                self.before_trading_start_func = None
            if self.handle_data_func and any(t.func is self.handle_data_func for t in tasks):
                log.debug("LiveEngine: market_open/handle_data 已通过调度注册，跳过直接调用钩子")
                self.handle_data_func = None
        except Exception as exc:
            log.warning(f"LiveEngine 调度重复检查失败: {exc}")

        self._migrate_scheduler_tasks()
        if not self.is_broker_ledger_recovery():
            self._snapshot_strategy_metadata(current_hash)

        if not self._tick_subscription_updated and not self.is_broker_ledger_recovery():
            self._tick_symbols = set(symbols)
            self._tick_markets = set(markets)

        if self.is_serial_tick_mode():
            self._start_serial_tick_runtime()
            if self._tick_symbols or self._tick_markets:
                self._sync_provider_subscription(initial=True)
        else:
            should_sync_initial = not self._tick_subscription_updated and (
                self._tick_symbols or self._tick_markets
            )
            if should_sync_initial:
                self._sync_provider_subscription(initial=True)

        self._start_background_jobs()
        if self.config.g_autosave_enabled:
            start_g_autosave(self.config.g_autosave_interval)
            self._g_autosave_started = True

    def _load_and_validate_runtime_snapshot(
        self,
    ) -> Tuple[bool, Dict[str, Any], Set[str], Set[str], Optional[datetime]]:
        """一次性读取并校验启动恢复所需的完整运行态配对。

        Args:
            无。

        Returns:
            Tuple[bool, Dict[str, Any], Set[str], Set[str], Optional[datetime]]:
            依次返回是否恢复 g、策略元数据、证券订阅、市场订阅和调度游标。

        Raises:
            RuntimeError: 严格 checkpoint 模式中的状态配对或 tick 约束不成立时抛出。
            LiveRuntimePersistenceError: 任一状态文件读取或解析失败时抛出。
        """

        if self.is_broker_ledger_recovery():
            return False, {}, set(), set(), None

        restored_runtime = runtime_restored()
        metadata = load_strategy_metadata()
        symbols, markets = load_subscription_state()
        cursor = load_scheduler_cursor()
        self._validate_checkpoint_runtime_constraints(
            restored_runtime=restored_runtime,
            metadata=metadata,
            cursor=cursor,
            symbols=symbols,
            markets=markets,
        )
        return restored_runtime, metadata, symbols, markets, cursor

    def _validate_checkpoint_runtime_constraints(
        self,
        *,
        restored_runtime: bool,
        metadata: Dict[str, Any],
        cursor: Optional[datetime],
        symbols: Sequence[str],
        markets: Sequence[str],
    ) -> None:
        """验证严格分钟 checkpoint 的状态配对和异步输入边界。

        Args:
            restored_runtime: 是否从已有 ``g.pkl`` 恢复。
            metadata: 原始 ``live_state.json`` 中的策略元数据。
            cursor: 原始调度游标。
            symbols: 从磁盘恢复的证券 tick 订阅。
            markets: 从磁盘恢复的市场 tick 订阅。

        Returns:
            None。非严格模式或不存在异步 tick 状态时直接返回。

        Raises:
            RuntimeError: 严格模式检测到状态配对不成立或异步 tick 输入时抛出。
        """

        if not self.config.checkpoint_persistence_enabled:
            return
        if self.handle_tick_func is not None:
            raise RuntimeError("严格 checkpoint 模式不支持 handle_tick 异步修改策略状态")
        if symbols or markets:
            raise RuntimeError("严格 checkpoint 模式不允许恢复历史 tick 订阅")
        metadata_present = bool(metadata)
        metadata_valid = metadata_present and metadata.get("version") == 1
        if cursor is not None and not metadata_present:
            raise RuntimeError("严格 checkpoint 模式检测到孤立调度游标但缺少策略元数据")
        if not restored_runtime:
            if cursor is not None:
                raise RuntimeError("严格 checkpoint 模式检测到调度游标但缺少 g.pkl")
            if metadata_present and not metadata_valid:
                raise RuntimeError("严格 checkpoint 模式的 metadata-only 状态版本无效")
            return
        if not metadata_present:
            raise RuntimeError("严格 checkpoint 模式检测到 g.pkl 但缺少策略元数据")
        if not metadata_valid:
            raise RuntimeError("严格 checkpoint 模式检测到 g.pkl 配套策略元数据无效")

    async def _shutdown(self) -> None:
        log.info("正在关闭 Live 引擎")
        self._market_callbacks_enabled = False
        self._startup_phase = "stopped"
        if self._stop_event:
            self._stop_event.set()

        # 先释放推送流再退出串行消费线程，确保流关闭不与阻塞读队列争用同一线程。
        if self._serial_tick_dispatcher is not None:
            self._close_tick_stream_quietly()
            self._serial_tick_dispatcher.stop(timeout=5.0)
        if self._tick_order_manager is not None:
            try:
                await self._tick_order_manager.shutdown()
            except Exception as exc:
                log.warning(f"高频订单管理器关闭异常: {exc}")

        for task in self._background_tasks:
            task.cancel()
        for task in self._background_tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception as exc:
                log.warning(f"后台任务退出异常: {exc}")
        self._background_tasks = []

        if self._data_provider is not None:
            if self._owns_data_provider:
                closer = getattr(self._data_provider, "close", None)
                if callable(closer):
                    try:
                        closer()
                    except Exception as exc:
                        log.warning(f"数据提供者关闭失败: {exc}")
            if self._global_provider_overridden:
                try:
                    from ..data import api as data_api_module

                    data_api_module._provider = self._previous_global_provider
                except Exception:
                    pass
                self._global_provider_overridden = False

        if self.broker:
            try:
                self.broker.cleanup()
            except Exception as exc:
                log.warning(f"券商清理失败: {exc}")

        if getattr(self, "_g_autosave_started", False):
            try:
                stop_g_autosave()
            finally:
                self._g_autosave_started = False
                self._release_live_locks()
        else:
            self._release_live_locks()

    # ------------------------------------------------------------------
    # 主循环
    # ------------------------------------------------------------------

    async def _run_loop(self) -> None:
        assert self._loop is not None
        while not self._stop_event.is_set():
            assert_live_runtime_healthy()
            now = self._now()
            if not await self._calendar_guard.ensure_trade_day(now):
                await self._sleep_until_calendar_retry(now)
                continue
            await self._ensure_trading_day(now.date())
            await self._handle_minute_tick(now)
            await self._sleep_until_next_minute(now)

    async def _sleep_until_calendar_retry(self, now: datetime) -> None:
        delay = self._calendar_guard.seconds_until_next_check(now)
        if self._sleep is not None:
            try:
                await self._sleep(delay)
            except asyncio.CancelledError:
                raise
            return
        if self._stop_event is not None:
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
            except asyncio.TimeoutError:
                return
            except asyncio.CancelledError:
                raise
            return
        try:
            await asyncio.sleep(delay)
        except asyncio.CancelledError:
            raise

    async def _sleep_until_next_minute(self, now: datetime) -> None:
        target = (now + timedelta(minutes=1)).replace(second=0, microsecond=0)
        delay = max(0.0, (target - self._now()).total_seconds())
        if self._sleep is not None:
            try:
                await self._sleep(delay)
            except asyncio.CancelledError:
                raise
            return
        if self._stop_event is not None:
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
            except asyncio.TimeoutError:
                return
            except asyncio.CancelledError:
                raise
            return
        try:
            await asyncio.sleep(delay)
        except asyncio.CancelledError:
            raise

    async def _ensure_trading_day(self, current_date: date) -> None:
        if self._current_day == current_date:
            return

        self._previous_trade_day = self._current_day
        self._current_day = current_date
        self._markers_fired.clear()

        self._market_periods = get_market_periods()
        if not self._market_periods:
            raise RuntimeError("未配置交易时段，无法运行实盘")
        if self.async_scheduler:
            self.async_scheduler.set_market_periods_resolver(lambda _ref=None: self._market_periods)
        if self._strategy_start_date is None:
            self._strategy_start_date = current_date
            if not self.is_broker_ledger_recovery():
                self._persist_strategy_start_date()
        try:
            provider = self._resolve_data_provider()
            calendar_days = (
                await asyncio.to_thread(
                    provider.get_trade_days,
                    end_date=current_date,
                    count=180,
                )
                or []
            )
            calendar_dates = [pd.to_datetime(d).date() for d in calendar_days]
            if calendar_dates:
                set_trade_calendar(calendar_dates, self._strategy_start_date)
                self._trade_calendar = get_trade_calendar()
                if self.async_scheduler:
                    self.async_scheduler.set_trade_calendar(self._trade_calendar)
        except Exception as exc:
            log.debug(f"刷新交易日序号日历失败: {exc}")

        open_dt = datetime.combine(current_date, self._market_periods[0][0])
        close_dt = datetime.combine(current_date, self._market_periods[-1][1])
        self._open_dt = open_dt
        self._close_dt = close_dt
        self._pre_open_dt = open_dt - PRE_MARKET_OFFSET
        self._post_close_dt = close_dt + POST_MARKET_OFFSET
        self.context.previous_date = self._previous_trade_day

        await self.event_bus.emit(TradingDayStartEvent(date=current_date))
        log.info(f"新交易日：{current_date}")

        if self._last_schedule_dt and self._last_schedule_dt.date() != current_date:
            self._last_schedule_dt = None

    async def _handle_minute_tick(self, wall_clock: datetime) -> None:
        current_minute = wall_clock.replace(second=0, microsecond=0)
        if self._last_schedule_dt and self._last_schedule_dt > current_minute:
            log.warning("检测到历史调度游标超前当前时间，将重置为当前分钟之前。")
            self._last_schedule_dt = current_minute - timedelta(minutes=1)
        scheduled = current_minute
        if self._last_schedule_dt and scheduled <= self._last_schedule_dt:
            scheduled = self._last_schedule_dt + timedelta(minutes=1)
        if scheduled > current_minute:
            log.debug(
                "LiveEngine: 已执行至 %s，等待下一触发分钟 %s",
                self._last_schedule_dt,
                scheduled,
            )
            return

        delay = (wall_clock - scheduled).total_seconds()
        timeout = max(0, self.config.event_time_out)

        self.context.previous_dt = self.context.current_dt
        self.context.current_dt = scheduled
        log.set_strategy_time(scheduled)

        if delay > timeout:
            log.warning(f"事件超时丢弃: scheduled={scheduled}, delay={delay:.1f}s (> {timeout}s)")
            assert_live_runtime_healthy()
            if self.config.checkpoint_persistence_enabled:
                save_g()
                assert_live_runtime_healthy()
            if not self.is_broker_ledger_recovery():
                persist_scheduler_cursor(scheduled)
            self._last_schedule_dt = scheduled
            return

        schedule_results: Dict[str, Any] = {}
        schedule_batch: Optional[_OrderBatchContext] = None
        schedule_failed = False
        guard_schedule_orders = bool(
            self.config.fail_on_schedule_error
            and self.config.checkpoint_persistence_enabled
        )
        schedule_scope = (
            _order_batch_scope() if guard_schedule_orders else nullcontext(None)
        )
        try:
            with schedule_scope as schedule_batch:
                self._schedule_batch_active = guard_schedule_orders
                try:
                    if self.async_scheduler:
                        schedule_results = await self.async_scheduler.trigger(
                            scheduled,
                            self.context,
                            is_bar=self._is_bar_time(scheduled),
                        )
                except Exception as exc:
                    log.error(f"异步调度执行失败: {exc}", exc_info=True)
                    if self.config.fail_on_schedule_error:
                        schedule_failed = True
                        if schedule_batch is not None:
                            self._reject_schedule_batch_orders(
                                schedule_batch,
                                "scheduler_trigger_failed",
                            )
                        raise RuntimeError("异步调度器触发失败，拒绝推进调度游标") from exc

                if self.config.fail_on_schedule_error:
                    schedule_errors = {
                        task_id: str(result.get("error") or "未提供错误信息")
                        for task_id, result in schedule_results.items()
                        if isinstance(result, dict) and "error" in result
                    }
                    if schedule_errors:
                        schedule_failed = True
                        if schedule_batch is not None:
                            self._reject_schedule_batch_orders(
                                schedule_batch,
                                "scheduler_task_failed",
                            )
                        raise RuntimeError("调度任务执行失败，拒绝推进调度游标: " f"{schedule_errors}")
        finally:
            self._schedule_batch_active = False
            if schedule_batch is not None and not schedule_failed:
                _complete_order_batch(schedule_batch)

        await self._maybe_emit_market_events(scheduled)
        await self._maybe_handle_data(scheduled)
        assert_live_runtime_healthy()
        if self.config.checkpoint_persistence_enabled:
            save_g()
            assert_live_runtime_healthy()
        await self._process_orders(scheduled)
        assert_live_runtime_healthy()
        if not self.is_broker_ledger_recovery():
            persist_scheduler_cursor(scheduled)
        self._last_schedule_dt = scheduled

    def should_defer_order_processing(self) -> bool:
        """判断订单入口是否应等待当前安全调度批次或串行 Tick 回调结束。

        Returns:
            bool: 调度失败保护批次未完成，或处于串行 Tick 回调内部等待批尾异步派发时返回 True。

        Side Effects:
            无；仅读取引擎的调度批次与串行 Tick 状态。
        """
        return (
            self._schedule_batch_active
            or self._schedule_batch_failed_reason is not None
            or (self._in_serial_tick_callback and self.config.tick_order_async_dispatch)
        )

    def _reject_schedule_batch_orders(
        self,
        schedule_batch: _OrderBatchContext,
        reason: str,
    ) -> None:
        """拒绝并移除本次失败调度批次中新建的订单。

        Args:
            schedule_batch: 由当前调度执行上下文传播的唯一批次状态。
            reason: 写入订单扩展信息的稳定拒绝原因。

        Returns:
            None。

        Side Effects:
            原子锁死本引擎的新订单写入，并只拒绝、移除带当前批次
            token 的订单；其他来源订单保持原状态和顺序。
        """
        rejected_count = _reject_order_batch(
            schedule_batch,
            self,
            reason,
        )
        if rejected_count:
            log.error(
                "调度批次失败，已拒绝且移除本批新增订单: count=%s reason=%s",
                rejected_count,
                reason,
            )

    def _is_bar_time(self, dt: datetime) -> bool:
        """
        `every_bar` 语义：交易时段内的每一个分钟 bar。
        这里直接复用 `_is_trading_minute`，避免只在开盘分钟触发。
        """
        return self._is_trading_minute(dt)

    def _is_trading_minute(self, dt: datetime) -> bool:
        if dt.second != 0:
            return False
        current = dt.time()
        for start, end in self._market_periods:
            if start <= current < end:
                return True
        return False

    async def _maybe_emit_market_events(self, dt: datetime) -> None:
        assert self.event_bus is not None
        if self._pre_open_dt and "pre_open" not in self._markers_fired and dt >= self._pre_open_dt:
            self._markers_fired.add("pre_open")
            await self.event_bus.emit(BeforeTradingStartEvent(date=dt.date()))
            await self._call_hook(self.before_trading_start_func)
            if not self._open_dt or dt < self._open_dt:
                await self._call_broker_lifecycle_hook("before_open")
            else:
                log.info("跳过 broker.before_open：当前时间已过开盘时间 %s", self._open_dt.strftime("%H:%M:%S"))

        if self._open_dt and "open" not in self._markers_fired and dt >= self._open_dt:
            self._markers_fired.add("open")
            await self.event_bus.emit(MarketOpenEvent(time=dt.strftime("%H:%M:%S")))

        if self._is_trading_minute(dt):
            await self.event_bus.emit(EveryMinuteEvent(time=dt.strftime("%H:%M:%S")))

        if self._close_dt and "close" not in self._markers_fired and dt >= self._close_dt:
            self._markers_fired.add("close")
            await self.event_bus.emit(MarketCloseEvent(time=dt.strftime("%H:%M:%S")))
            await self._call_hook(self.after_trading_end_func)
            await self.event_bus.emit(AfterTradingEndEvent(date=dt.date()))
            await self.event_bus.emit(
                TradingDayEndEvent(
                    date=dt.date(),
                    portfolio_value=self.context.portfolio.total_value,
                )
            )

        if (
            self._post_close_dt
            and "post_close" not in self._markers_fired
            and dt >= self._post_close_dt
        ):
            self._markers_fired.add("post_close")
            await self._call_broker_lifecycle_hook("after_close")

    async def _maybe_handle_data(self, dt: datetime) -> None:
        if not self.handle_data_func:
            return
        if not self._is_trading_minute(dt):
            return
        try:
            data = get_current_data()
        except Exception as exc:
            log.warning(f"获取当前数据失败: {exc}")
            data = None
        await self._call_hook(self.handle_data_func, data)

    # ------------------------------------------------------------------
    # 订单处理
    # ------------------------------------------------------------------

    async def _process_orders(self, current_dt: datetime) -> None:
        assert_live_runtime_healthy()
        if self.should_defer_order_processing():
            return
        lock = self._order_lock or asyncio.Lock()
        if self._order_lock is None:
            self._order_lock = lock
        async with lock:
            # 处理协程可能在批次开始前通过外层检查，
            # 随后阻塞等待订单锁。
            # 获得锁后必须复检，避免取走并提交安全批次中的订单。
            if self.should_defer_order_processing():
                return
            orders = _drain_order_queue()
            if not orders:
                return
            if not self.broker:
                log.error("暂无券商实例，无法执行订单")
                return
            eligible_orders: List[Order] = []
            for order in orders:
                try:
                    self.validate_order_request(self._order_requires_realtime_snapshot(order))
                except Exception as exc:
                    log.error(f"订单能力门禁拒绝 {order.security}: {exc}")
                    try:
                        order.status = OrderStatus.rejected
                    except Exception:
                        pass
                    continue
                eligible_orders.append(order)
            if not eligible_orders:
                return
            current_data = None
            if any(self._order_requires_realtime_snapshot(order) for order in eligible_orders):
                try:
                    current_data = get_current_data()
                except Exception as exc:
                    log.warning(f"获取 current_data 失败，需实时价订单无法执行: {exc}")
            open_position_symbols = self._get_open_position_symbols()
            pending_new_positions: Set[str] = set()
            submitted_buys: Dict[str, Dict[str, Any]] = {}
            for order in eligible_orders:
                self._register_order(order)
                raw_cancel_at = (
                    order.extra.get("tick_cancel_at")
                    if isinstance(getattr(order, "extra", None), dict)
                    else None
                )
                if raw_cancel_at is not None:
                    now_check = self._now()
                    cancel_at, cancel_err = parse_tick_cancel_at(raw_cancel_at, now_check)
                    if cancel_err is not None or (cancel_at is not None and now_check >= cancel_at):
                        reject_code = cancel_err or "tick_cancel_at_expired"
                        order.status = OrderStatus.rejected
                        if not isinstance(getattr(order, "extra", None), dict):
                            order.extra = {}
                        order.extra["reject_reason"] = reject_code
                        order.extra["cancel_reason"] = cancel_err or "tick_cancel_at"
                        order.extra["broker_called"] = False
                        log.info(
                            "订单发单前已过期或有效期非法，拒绝提交 %s: %s",
                            order.security,
                            reject_code,
                        )
                        continue
                if self._order_requires_realtime_snapshot(order) and current_data is None:
                    try:
                        order.status = OrderStatus.rejected
                    except Exception:
                        pass
                    continue
                plan = self._build_order_plan(order, current_data)
                if not plan:
                    try:
                        order.status = OrderStatus.canceled
                    except Exception:
                        pass
                    continue
                try:
                    price_basis = plan.price if plan.price and plan.price > 0 else plan.last_price
                    order_value = float(plan.amount * max(price_basis, 0.0))
                    if order_value <= 0:
                        log.warning(f"订单 {plan.security} 价值异常，忽略执行")
                        try:
                            order.status = OrderStatus.rejected
                        except Exception:
                            pass
                        continue
                    action = "buy" if plan.is_buy else "sell"
                    risk = self._risk
                    if risk:
                        positions_count = len(open_position_symbols | pending_new_positions)
                        total_value = float(
                            getattr(self.context.portfolio, "total_value", 0.0) or 0.0
                        )
                        try:
                            risk.check_order(
                                order_value=order_value,
                                current_positions_count=positions_count,
                                security=plan.security,
                                total_value=total_value,
                                action=action,
                            )
                        except ValueError as risk_exc:
                            log.error(f"风控拒绝委托[{action}] {plan.security}: {risk_exc}")
                            try:
                                order.status = OrderStatus.rejected
                            except Exception:
                                pass
                            continue
                    price_arg = plan.price if plan.price and plan.price > 0 else None
                    market_flag = bool(plan.is_market)
                    style_obj = getattr(order, "style", None)
                    style_name = style_obj.__class__.__name__ if style_obj else "MarketOrderStyle"
                    price_value = plan.price if plan.price is not None else price_arg
                    price_repr = f"{price_value:.4f}" if price_value else "未指定"
                    price_mode = "市价" if market_flag else "限价"
                    action_label = "买入" if plan.is_buy else "卖出"
                    try:
                        extra = getattr(order, "extra", None)
                        if extra is None:
                            order.extra = {}
                            extra = order.extra
                        if price_arg is not None:
                            extra.setdefault("order_price", price_arg)
                            extra.setdefault("requested_order_price", price_arg)
                    except Exception:
                        pass
                    log.info(
                        f"执行委托[{action_label}] {plan.security}: 行情价={plan.last_price:.4f}, "
                        f"委托价={price_repr}（{price_mode}），风格={style_name}, 数量={plan.amount}"
                    )
                    remark = self._prepare_order_metadata(order)
                    order_extra = self._order_extra_payload(order)
                    order_id: Optional[str] = None
                    assert_live_runtime_healthy()
                    if plan.is_buy:
                        order_kwargs = {
                            "wait_timeout": plan.wait_timeout,
                            "remark": remark,
                            "market": market_flag,
                        }
                        if order_extra and self._broker_method_accepts_extra(self.broker.buy):
                            order_kwargs["extra"] = order_extra
                        order_id = await self.broker.buy(
                            plan.security,
                            plan.amount,
                            price_arg,
                            **order_kwargs,
                        )
                    else:
                        order_kwargs = {
                            "wait_timeout": plan.wait_timeout,
                            "remark": remark,
                            "market": market_flag,
                        }
                        if order_extra and self._broker_method_accepts_extra(self.broker.sell):
                            order_kwargs["extra"] = order_extra
                        order_id = await self.broker.sell(
                            plan.security,
                            plan.amount,
                            price_arg,
                            **order_kwargs,
                        )
                    try:
                        setattr(order, "_broker_order_id", order_id)
                        if order_id:
                            self._broker_order_index[str(order_id)] = order.order_id
                    except Exception:
                        pass
                    try:
                        order.status = OrderStatus.open
                    except Exception:
                        pass
                    log.info(
                        f"委托[{action_label}] {plan.security} 已提交，订单ID={order_id or '未知'}，"
                        f"数量={plan.amount}"
                    )
                    self._order_debug(
                        "submit",
                        security=plan.security,
                        action=action,
                        broker_order_id=order_id,
                        amount=plan.amount,
                        last_price=plan.last_price,
                        order_price=price_arg,
                        is_market=market_flag,
                        wait_timeout=plan.wait_timeout,
                        style=style_name,
                        order_remark=remark,
                    )
                    if risk:
                        try:
                            risk.record_trade(order_value, action=action)
                        except Exception as record_exc:
                            log.debug(f"记录风控交易失败: {record_exc}")
                        if plan.is_buy and plan.security not in open_position_symbols:
                            pending_new_positions.add(plan.security)
                    if plan.is_buy and order_id:
                        meta = submitted_buys.setdefault(
                            plan.security,
                            {
                                "pre_amount": 0,
                                "pre_avg_cost": 0.0,
                                "broker_order_ids": [],
                            },
                        )
                        if not meta["broker_order_ids"]:
                            pre_amount, pre_avg_cost = self._current_position_state(plan.security)
                            meta["pre_amount"] = pre_amount
                            meta["pre_avg_cost"] = pre_avg_cost
                        meta["broker_order_ids"].append(str(order_id))
                except RemoteSubmissionUnknownError as exc:
                    # 原意图已从队列取出；保留待确认和原号，不假定拒绝，也不重新入队。
                    order.status = OrderStatus.new
                    order.extra = dict(order.extra or {})
                    order.extra.update(
                        submission_state="unknown", idempotency_key=exc.idempotency_key
                    )
                    request = dict(exc.request_payload, idempotency_key=exc.idempotency_key)
                    self._pending_submissions.setdefault(exc.idempotency_key, (order, plan, request))
                    log.warning("委托结果待柜台确认 %s；仅按原号查询，不重发", order.security)
                except LiveRuntimePersistenceError:
                    raise
                except Exception as exc:
                    log.error(f"委托失败 {order.security}: {exc}")
                    try:
                        order.status = OrderStatus.rejected
                    except Exception:
                        pass
            order_snapshots: List[Dict[str, Any]] = []
            trade_snapshots: List[Dict[str, Any]] = []
            try:
                order_snapshots = self._sync_orders_from_broker()
                if order_snapshots:
                    self._apply_order_snapshots(order_snapshots)
            except Exception as exc:
                log.debug(f"订单执行后同步订单快照失败: {exc}")
            try:
                trade_snapshots = self._sync_trades_from_broker()
                if trade_snapshots:
                    self._apply_trade_snapshots(trade_snapshots)
            except Exception as exc:
                log.debug(f"订单执行后同步成交快照失败: {exc}")
            self._trace_submitted_buys(
                "post_broker_sync", submitted_buys, order_snapshots, trade_snapshots
            )
            try:
                self.refresh_account_snapshot(force=True)
            except Exception as exc:
                log.debug(f"订单执行后刷新账户快照失败: {exc}")
            self._trace_submitted_buys(
                "post_account_refresh", submitted_buys, order_snapshots, trade_snapshots
            )
            try:
                self._reconcile_submitted_buy_costs(
                    submitted_buys, order_snapshots, trade_snapshots
                )
            except Exception as exc:
                log.debug(f"订单执行后修正持仓成本失败: {exc}")
            self._trace_submitted_buys(
                "post_cost_reconcile", submitted_buys, order_snapshots, trade_snapshots
            )

    async def _submit_single_live_order(
        self,
        order: Order,
        *,
        post_sync: bool = False,
    ) -> bool:
        """面向高频 Tick 实盘的解耦单笔下单执行，不阻塞行情消费线程。

        Args:
            order: 已排空待执行的 Order 实例。
            post_sync: 提交完成后是否执行全量订单/成交/账户三连同步（高频模式默认 False）。

        Returns:
            bool: 已提交柜台或进入未知待确认态返回 True；前置门禁/风控/过期拒绝或失败返回 False。

        Side Effects:
            调用 BrokerBase.buy/sell，更新引擎订单索引、未知提交登记表及可选账本同步。
        """

        assert_live_runtime_healthy()
        if not self.broker:
            log.error("暂无券商实例，无法执行订单")
            order.status = OrderStatus.rejected
            return False
        self._register_order(order)

        raw_cancel_at = (
            order.extra.get("tick_cancel_at")
            if isinstance(getattr(order, "extra", None), dict)
            else None
        )
        if raw_cancel_at is not None:
            now_check = self._now()
            cancel_at, cancel_err = parse_tick_cancel_at(raw_cancel_at, now_check)
            if cancel_err is not None or (cancel_at is not None and now_check >= cancel_at):
                reject_code = cancel_err or "tick_cancel_at_expired"
                order.status = OrderStatus.rejected
                if not isinstance(getattr(order, "extra", None), dict):
                    order.extra = {}
                order.extra["reject_reason"] = reject_code
                order.extra["cancel_reason"] = cancel_err or "tick_cancel_at"
                order.extra["broker_called"] = False
                return False

        requires_snapshot = self._order_requires_realtime_snapshot(order)
        try:
            self.validate_order_request(requires_snapshot)
        except Exception as exc:
            log.error(f"订单能力门禁拒绝 {order.security}: {exc}")
            order.status = OrderStatus.rejected
            return False

        current_data = None
        if requires_snapshot:
            try:
                current_data = get_current_data()
            except Exception as exc:
                log.warning(f"获取 current_data 失败，需实时价订单无法执行: {exc}")
                order.status = OrderStatus.rejected
                return False

        plan = self._build_order_plan(order, current_data)
        if not plan:
            order.status = OrderStatus.canceled
            return False

        price_basis = plan.price if plan.price and plan.price > 0 else plan.last_price
        order_value = float(plan.amount * max(price_basis, 0.0))
        if order_value <= 0:
            order.status = OrderStatus.rejected
            return False

        action = "buy" if plan.is_buy else "sell"
        risk = self._risk
        if risk:
            open_position_symbols = self._get_open_position_symbols()
            total_value = float(getattr(self.context.portfolio, "total_value", 0.0) or 0.0)
            try:
                risk.check_order(
                    order_value=order_value,
                    current_positions_count=len(open_position_symbols),
                    security=plan.security,
                    total_value=total_value,
                    action=action,
                )
            except ValueError as risk_exc:
                log.error(f"风控拒绝委托[{action}] {plan.security}: {risk_exc}")
                order.status = OrderStatus.rejected
                return False

        price_arg = plan.price if plan.price and plan.price > 0 else None
        market_flag = bool(plan.is_market)
        try:
            extra = getattr(order, "extra", None)
            if not isinstance(extra, dict):
                extra = {}
                order.extra = extra
            if price_arg is not None:
                extra.setdefault("order_price", price_arg)
                extra.setdefault("requested_order_price", price_arg)
        except Exception:
            pass

        remark = self._prepare_order_metadata(order)
        order_extra = self._order_extra_payload(order)
        try:
            assert_live_runtime_healthy()
            order_kwargs: Dict[str, Any] = {
                "wait_timeout": plan.wait_timeout,
                "remark": remark,
                "market": market_flag,
            }
            broker_fn = self.broker.buy if plan.is_buy else self.broker.sell
            if order_extra and self._broker_method_accepts_extra(broker_fn):
                order_kwargs["extra"] = order_extra
            order_id = await broker_fn(
                plan.security,
                plan.amount,
                price_arg,
                **order_kwargs,
            )
            with self._state_lock:
                setattr(order, "_broker_order_id", order_id)
                if order_id:
                    self._broker_order_index[str(order_id)] = order.order_id
                if isinstance(getattr(order, "extra", None), dict):
                    order.extra["broker_called"] = True
                if order.status not in TERMINAL_ORDER_STATUSES:
                    order.status = OrderStatus.open
            if risk:
                try:
                    risk.record_trade(order_value, action=action)
                except Exception:
                    pass
        except RemoteSubmissionUnknownError as exc:
            with self._state_lock:
                order.status = OrderStatus.new
                order.extra = dict(order.extra or {})
                order.extra.update(
                    submission_state="unknown",
                    idempotency_key=exc.idempotency_key,
                    broker_called=True,
                )
                request = dict(exc.request_payload, idempotency_key=exc.idempotency_key)
                self._pending_submissions.setdefault(exc.idempotency_key, (order, plan, request))
            log.warning("高频委托结果待柜台确认 %s；仅按原号查询，不重发", order.security)
            return True
        except LiveRuntimePersistenceError:
            raise
        except Exception as exc:
            log.error(f"高频委托失败 {order.security}: {exc}")
            order.status = OrderStatus.rejected
            return False

        if post_sync:
            try:
                order_snapshots = await asyncio.to_thread(self._sync_orders_from_broker)
                if order_snapshots:
                    self._apply_order_snapshots(order_snapshots)
                trade_snapshots = await asyncio.to_thread(self._sync_trades_from_broker)
                if trade_snapshots:
                    self._apply_trade_snapshots(trade_snapshots)
                await asyncio.to_thread(self.refresh_account_snapshot, True)
            except Exception as exc:
                log.debug(f"高频发单后同步异常: {exc}")
        return True

    def cancel_live_order(self, order_or_id: Any, reason: str = "manual_cancel") -> bool:
        """高频串行 Tick 模式下的非阻塞撤单入口（支持本地单号、柜台单号与未知提交态）。

        Args:
            order_or_id: Order 实例、本地 order_id 或 broker_order_id。
            reason: 撤单原因标记。

        Returns:
            bool: 本地拦截或异步撤单登记成功返回 True。
        """

        manager = self._tick_order_manager
        if manager is None:
            return False
        return manager.request_cancel(order_or_id, reason=reason)

    def _register_order(self, order: Order) -> None:
        if not order:
            return
        oid = str(getattr(order, "order_id", "") or "")
        if not oid:
            return
        with self._state_lock:
            if oid not in self._orders:
                self._orders[oid] = order
            broker_id = getattr(order, "_broker_order_id", None)
            if broker_id:
                self._broker_order_index[str(broker_id)] = oid
            # 实盘下单先置为 new，提交后再转 open
            if getattr(order, "_broker_order_id", None) is None:
                try:
                    if isinstance(order.status, OrderStatus) and order.status == OrderStatus.open:
                        order.status = OrderStatus.new
                    elif str(order.status) == OrderStatus.open.value:
                        order.status = OrderStatus.new
                except Exception:
                    pass

    def _sanitize_strategy_label(self, raw: Optional[str]) -> str:
        if not raw:
            return ""
        try:
            normalized = unicodedata.normalize("NFKD", str(raw))
        except Exception:
            normalized = str(raw)
        ascii_label = normalized.encode("ascii", "ignore").decode("ascii")
        if not ascii_label:
            return ""
        safe = re.sub(r"[^A-Za-z0-9_-]+", "_", ascii_label).strip("_")
        return safe.lower()

    def _resolve_strategy_label(self) -> str:
        label = self._sanitize_strategy_label(self.config.strategy_name)
        if not label:
            label = self._sanitize_strategy_label(self.strategy_path.stem)
        return label or "strategy"

    def _build_order_remark(self, order: Order) -> str:
        short_id = hashlib.md5(str(order.order_id).encode("utf-8")).hexdigest()[:8]
        label = self._resolve_strategy_label()
        max_len = 24 - len("bt") - len(short_id) - 2
        if max_len < 1:
            label = "s"
        else:
            label = label[:max_len]
        return f"bt:{label}:{short_id}"

    def _prepare_order_metadata(self, order: Order) -> Optional[str]:
        """输入引擎原订单，返回展示备注并附完整稳定身份；不提交交易，不用缩短备注作为幂等编号。

        扩展字段中保存引擎原 order_id，覆盖同名用户字段；不改变旧备注长度或其余审计字段。
        元数据对象异常时保留既有返回 None 行为，下游需要身份的适配器必须明确拒绝。
        """
        if not order:
            return None
        try:
            extra = getattr(order, "extra", None)
            if extra is None:
                order.extra = {}
                extra = order.extra
            remark = extra.get("order_remark") or getattr(order, "_order_remark", None)
            if not remark:
                remark = self._build_order_remark(order)
                extra["order_remark"] = remark
            if "strategy_name" not in extra:
                raw_name = self.config.strategy_name or self.strategy_path.stem
                extra["strategy_name"] = raw_name
            # 完整引擎订单身份供共同账本幂等使用；短备注只用于展示，不能充当唯一键。
            # 保留为独立元数据，既有券商仍可忽略；不允许策略扩展字段覆盖引擎原编号。
            extra["bullet_trade_order_id"] = str(order.order_id)
            return remark
        except Exception:
            return None

    def _order_extra_payload(self, order: Order) -> Dict[str, Any]:
        """读取订单扩展字段副本，供支持 extra 的 broker 透传。"""

        try:
            extra = getattr(order, "extra", None)
            return dict(extra) if isinstance(extra, dict) else {}
        except Exception:
            return {}

    def _broker_method_accepts_extra(self, method: Callable[..., Any]) -> bool:
        """判断 broker 方法是否接受 extra，兼容外部自定义 broker。"""

        try:
            parameters = inspect.signature(method).parameters
        except (TypeError, ValueError):
            return False
        if "extra" in parameters:
            return True
        return any(param.kind == inspect.Parameter.VAR_KEYWORD for param in parameters.values())

    def _normalize_status(self, status: Optional[object]) -> Optional[str]:
        if status is None:
            return None
        if isinstance(status, OrderStatus):
            return status.value
        try:
            return OrderStatus(str(status)).value
        except Exception:
            return None

    def _status_value(self, status: object) -> str:
        if isinstance(status, OrderStatus):
            return status.value
        return str(status)

    def _coerce_status(self, status: object) -> object:
        if status == "partly_filled":
            return OrderStatus.filling
        if isinstance(status, OrderStatus):
            return status
        try:
            return OrderStatus(str(status))
        except Exception:
            return str(status)

    def _order_debug_enabled(self) -> bool:
        return parse_bool(os.getenv("BT_LIVE_ORDER_DEBUG", ""), default=False)

    def _format_order_debug_value(self, value: Any, *, max_length: int = 640) -> str:
        if isinstance(value, float):
            return f"{value:.6f}"
        text = repr(value)
        if len(text) > max_length:
            return text[: max_length - 3] + "..."
        return text

    def _order_debug(self, stage: str, **fields: Any) -> None:
        if not self._order_debug_enabled():
            return
        parts = [
            f"{key}={self._format_order_debug_value(value)}"
            for key, value in fields.items()
            if value is not None
        ]
        suffix = " ".join(parts)
        message = f"[ORDER_DEBUG] live.{stage}"
        if suffix:
            message = f"{message} {suffix}"
        log.info(message)

    def _order_debug_signature_value(self, value: Any) -> Any:
        if value is None:
            return None
        try:
            if isinstance(value, (int, bool)):
                return value
            return round(float(value), 8)
        except Exception:
            return str(value)

    def _remember_order_snapshot_debug_signature(
        self,
        local_order_id: str,
        *,
        status: Any,
        filled: Any,
        price: Any,
        order_price: Any,
    ) -> bool:
        signature = (
            self._order_debug_signature_value(status),
            self._order_debug_signature_value(filled),
            self._order_debug_signature_value(price),
            self._order_debug_signature_value(order_price),
        )
        previous = self._order_snapshot_debug_signatures.get(local_order_id)
        if previous == signature:
            return False
        self._order_snapshot_debug_signatures[local_order_id] = signature
        return True

    def _compact_order_snapshot(self, snapshot: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        if not isinstance(snapshot, dict):
            return {}
        return {
            "order_id": snapshot.get("order_id") or snapshot.get("entrust_id"),
            "security": snapshot.get("security"),
            "status": snapshot.get("status") or snapshot.get("state"),
            "raw_status": snapshot.get("raw_status"),
            "amount": snapshot.get("amount") or snapshot.get("order_volume"),
            "filled": snapshot.get("filled")
            or snapshot.get("traded_volume")
            or snapshot.get("filled_amount"),
            "price": snapshot.get("price"),
            "order_price": snapshot.get("order_price"),
            "traded_price": snapshot.get("traded_price"),
            "avg_price": snapshot.get("avg_price"),
            "avg_cost": snapshot.get("avg_cost"),
        }

    def _compact_trade_snapshot(self, snapshot: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        if not isinstance(snapshot, dict):
            return {}
        return {
            "trade_id": snapshot.get("trade_id"),
            "order_id": snapshot.get("order_id") or snapshot.get("entrust_id"),
            "security": snapshot.get("security"),
            "amount": snapshot.get("amount")
            or snapshot.get("volume")
            or snapshot.get("trade_volume"),
            "price": snapshot.get("price")
            or snapshot.get("trade_price")
            or snapshot.get("traded_price"),
            "time": snapshot.get("time") or snapshot.get("trade_time"),
        }

    def _trace_submitted_buys(
        self,
        stage: str,
        submitted_buys: Dict[str, Dict[str, Any]],
        order_snapshots: List[Dict[str, Any]],
        trade_snapshots: List[Dict[str, Any]],
    ) -> None:
        if not submitted_buys or not self._order_debug_enabled():
            return

        order_by_id: Dict[str, Dict[str, Any]] = {}
        for snap in order_snapshots:
            broker_order_id = snap.get("order_id") or snap.get("entrust_id")
            if broker_order_id is None:
                continue
            order_by_id[str(broker_order_id)] = self._compact_order_snapshot(snap)

        trades_by_order_id: Dict[str, List[Dict[str, Any]]] = {}
        for snap in trade_snapshots:
            broker_order_id = snap.get("order_id") or snap.get("entrust_id")
            if broker_order_id is None:
                continue
            trades_by_order_id.setdefault(str(broker_order_id), []).append(
                self._compact_trade_snapshot(snap)
            )

        target = self._portfolio_target()
        for security, meta in submitted_buys.items():
            broker_order_ids = [str(item) for item in meta.get("broker_order_ids") or [] if item]
            position = target.positions.get(security)
            order_rows = [
                order_by_id.get(order_id)
                for order_id in broker_order_ids
                if order_id in order_by_id
            ]
            trade_rows = [
                row for order_id in broker_order_ids for row in trades_by_order_id.get(order_id, [])
            ]
            self._order_debug(
                stage,
                security=security,
                broker_order_ids=broker_order_ids,
                pre_amount=int(meta.get("pre_amount") or 0),
                pre_avg_cost=float(meta.get("pre_avg_cost") or 0.0),
                position_amount=int(position.total_amount or 0) if position else 0,
                position_avg_cost=float(position.avg_cost or 0.0) if position else 0.0,
                position_price=float(position.price or 0.0) if position else 0.0,
                position_value=float(position.value or 0.0) if position else 0.0,
                order_rows=order_rows,
                trade_rows=trade_rows,
            )

    def _sync_orders_from_broker(
        self, *, from_broker: bool = False, strict: bool = False
    ) -> List[Dict[str, Any]]:
        """从券商读取订单快照，可为资金操作启用严格异常语义。

        Args:
            from_broker: 是否要求券商返回柜台原始范围的当日订单。
            strict: 为 True 时不把连接或查询异常降级为空列表。

        Returns:
            List[Dict[str, Any]]: 券商订单快照。

        Raises:
            RuntimeError: 严格模式下券商不存在或不支持订单查询。
            Exception: 严格模式下原样传播券商查询异常。
        """
        broker = self.broker
        if not broker:
            if strict:
                raise RuntimeError("BROKER_ORDER_QUERY_UNAVAILABLE")
            return []
        getter = getattr(broker, "get_orders", None)
        if callable(getter):
            try:
                return getter(from_broker=from_broker) or []
            except TypeError:
                try:
                    return getter() or []
                except Exception:
                    if strict:
                        raise
                    return []
            except Exception:
                if strict:
                    raise
                return []
        if broker.supports_orders_sync():
            try:
                return broker.sync_orders() or []
            except Exception:
                if strict:
                    raise
                return []
        if strict:
            raise RuntimeError("BROKER_ORDER_QUERY_UNAVAILABLE")
        return []

    def _snapshot_filled_amount(self, snapshot: Dict[str, Any]) -> int:
        filled = snapshot.get("filled")
        if filled is None:
            filled = snapshot.get("traded_volume") or snapshot.get("filled_amount")
        try:
            return int(filled or 0)
        except Exception:
            return 0

    def _resolve_snapshot_fill_price(self, snapshot: Dict[str, Any]) -> Optional[float]:
        filled = self._snapshot_filled_amount(snapshot)
        candidates: List[Any] = [
            snapshot.get("traded_price"),
            snapshot.get("avg_price"),
            snapshot.get("avg_cost"),
        ]
        if filled > 0:
            candidates.append(snapshot.get("price"))
        for candidate in candidates:
            price = self._maybe_float(candidate)
            if price is not None and price > 0:
                return price
        return None

    def _portfolio_target(self) -> Portfolio:
        if isinstance(self.context.portfolio, LivePortfolioProxy):
            return self.portfolio_proxy.backing
        return self.context.portfolio

    def _current_position_state(self, security: str) -> Tuple[int, float]:
        position = self._portfolio_target().positions.get(security)
        if position is None:
            return 0, 0.0
        return int(position.total_amount or 0), float(position.avg_cost or 0.0)

    def _reconcile_submitted_buy_costs(
        self,
        submitted_buys: Dict[str, Dict[str, Any]],
        order_snapshots: List[Dict[str, Any]],
        trade_snapshots: List[Dict[str, Any]],
    ) -> None:
        if not submitted_buys:
            return

        order_by_id: Dict[str, Dict[str, Any]] = {}
        for snap in order_snapshots:
            if not isinstance(snap, dict):
                continue
            broker_order_id = snap.get("order_id") or snap.get("entrust_id")
            if broker_order_id is None:
                continue
            order_by_id[str(broker_order_id)] = snap

        trade_fill_by_id: Dict[str, Tuple[int, float]] = {}
        for snap in trade_snapshots:
            if not isinstance(snap, dict):
                continue
            broker_order_id = snap.get("order_id") or snap.get("entrust_id")
            if broker_order_id is None:
                continue
            amount = snap.get("amount") or snap.get("volume") or snap.get("trade_volume") or 0
            price = self._maybe_float(snap.get("price") or snap.get("trade_price"))
            try:
                qty = int(amount or 0)
            except Exception:
                qty = 0
            if qty <= 0 or price is None or price <= 0:
                continue
            key = str(broker_order_id)
            prev_qty, prev_avg = trade_fill_by_id.get(key, (0, 0.0))
            total_qty = prev_qty + qty
            total_value = prev_avg * prev_qty + price * qty
            trade_fill_by_id[key] = (total_qty, total_value / total_qty)

        target = self._portfolio_target()
        for security, meta in submitted_buys.items():
            broker_order_ids = [str(item) for item in meta.get("broker_order_ids") or [] if item]
            if not broker_order_ids:
                continue

            filled_qty = 0
            filled_value = 0.0
            for broker_order_id in broker_order_ids:
                trade_fill = trade_fill_by_id.get(broker_order_id)
                if trade_fill is not None:
                    qty, avg_price = trade_fill
                else:
                    order_snapshot = order_by_id.get(broker_order_id)
                    qty = self._snapshot_filled_amount(order_snapshot or {})
                    avg_price = self._resolve_snapshot_fill_price(order_snapshot or {}) or 0.0
                if qty <= 0 or avg_price <= 0:
                    continue
                filled_qty += qty
                filled_value += avg_price * qty

            if filled_qty <= 0 or filled_value <= 0:
                continue

            position = target.positions.get(security)
            if position is None or int(position.total_amount or 0) <= 0:
                continue

            pre_amount = int(meta.get("pre_amount") or 0)
            pre_avg_cost = float(meta.get("pre_avg_cost") or 0.0)
            expected_amount = pre_amount + filled_qty
            if int(position.total_amount or 0) != expected_amount:
                continue

            fill_avg_cost = filled_value / filled_qty
            if pre_amount > 0 and pre_avg_cost > 0:
                resolved_cost = ((pre_avg_cost * pre_amount) + filled_value) / expected_amount
            else:
                resolved_cost = fill_avg_cost

            previous_cost = float(position.avg_cost or 0.0)
            if abs(previous_cost - resolved_cost) <= 1e-9:
                continue
            position.avg_cost = resolved_cost
            position.acc_avg_cost = resolved_cost
            log.debug(f"成交均价修正持仓成本: {security} avg_cost {previous_cost:.4f} -> {resolved_cost:.4f}")
            self._order_debug(
                "reconcile_buy_cost",
                security=security,
                pre_amount=pre_amount,
                pre_avg_cost=pre_avg_cost,
                filled_qty=filled_qty,
                filled_value=filled_value,
                previous_cost=previous_cost,
                resolved_cost=resolved_cost,
            )

    def _reconcile_pending_submissions(self, snapshots: List[Dict[str, Any]]) -> None:
        """从原查询快照认回结果未知的委托，登记柜台号；无返回、不重发、不另查柜台。"""
        for key, (order, plan, request) in list(self._pending_submissions.items()):
            row = find_submission_order(key, snapshots)
            if not row:
                continue
            broker_id = str(row.get("order_id") or row.get("entrust_id") or "")
            if (
                not broker_id
                or broker_id.startswith("submit_unknown:")
                or broker_id in self._broker_order_index
            ):
                continue
            route = {k: request.get(k) for k in ("account_key", "sub_account_id")}
            if any(getattr(self.broker, k, v) != v for k, v in route.items()):
                continue
            if row.get("account_key") and row["account_key"] != (route["account_key"] or "default"):
                continue
            # 服务器解析“子账号@主账号”后，列表里只回显子账号。
            sub = (route["sub_account_id"] or "").partition("@")[0]
            if row.get("sub_account_id") and row["sub_account_id"] not in (sub, route["sub_account_id"]):
                continue
            if row.get("security") not in security_code_aliases(plan.security):
                continue
            if self._snapshot_is_buy(row) != plan.is_buy:
                continue
            if self._maybe_float(row.get("amount") or row.get("volume")) != plan.amount:
                continue
            # 适配器只能缩小认领范围。单笔校验失败不能打断其他订单的同步。
            matches = getattr(self.broker, "matches_recovered_order", None)
            if callable(matches):
                try:
                    if matches(dict(request), dict(row)) is not True:
                        continue
                except Exception:
                    log.warning("迟到委托身份核对异常，保留待确认状态 %s", order.security)
                    continue
            remember = getattr(self.broker, "remember_recovered_order", None)
            if callable(remember):
                remember(broker_id, row)
            order._broker_order_id = broker_id
            order.extra["submission_state"] = "accepted"
            self._register_order(order)
            del self._pending_submissions[key]

    def _apply_order_snapshots(self, snapshots: List[Dict[str, Any]]) -> None:
        if not snapshots:
            return
        with self._state_lock:
            if self._pending_submissions:
                self._reconcile_pending_submissions(snapshots)
            for snap in snapshots:
                if not isinstance(snap, dict):
                    continue
                broker_oid = snap.get("order_id") or snap.get("entrust_id")
                if not broker_oid:
                    continue
                mapped_oid = self._broker_order_index.get(str(broker_oid))
                if not mapped_oid:
                    continue
                order = self._orders.get(mapped_oid)
                if not order:
                    continue
                status = snap.get("status") or snap.get("state")
                if status is not None:
                    try:
                        order.status = self._coerce_status(status)
                    except Exception:
                        pass
                price = self._resolve_snapshot_fill_price(snap)
                if price is None:
                    price = self._maybe_float(snap.get("price"))
                if price is not None:
                    try:
                        order.price = float(price or 0)
                    except Exception:
                        pass
                amount = snap.get("amount")
                if amount is None:
                    amount = snap.get("order_volume") or snap.get("volume")
                if amount is not None:
                    try:
                        order.amount = int(amount or 0)
                    except Exception:
                        pass
                filled = self._snapshot_filled_amount(snap)
                if filled is not None:
                    try:
                        order.filled = int(filled or 0)
                    except Exception:
                        pass
                is_buy = snap.get("is_buy")
                if is_buy is None:
                    is_buy = snap.get("isBuy")
                if is_buy is not None:
                    try:
                        order.is_buy = bool(is_buy)
                    except Exception:
                        pass
                order_remark = snap.get("order_remark") or snap.get("remark")
                strategy_name = snap.get("strategy_name")
                order_price = snap.get("order_price")
                style_type = str(snap.get("style_type") or snap.get("style") or "").strip().lower()
                settlement_state = snap.get("settlement_state")
                settlement_pending_reason = snap.get("settlement_pending_reason")
                if (
                    order_remark
                    or strategy_name
                    or order_price is not None
                    or settlement_state not in (None, "")
                    or settlement_pending_reason not in (None, "")
                ):
                    try:
                        extra = getattr(order, "extra", None)
                        if extra is None:
                            order.extra = {}
                            extra = order.extra
                        if order_remark:
                            extra["order_remark"] = order_remark
                        if strategy_name:
                            extra["strategy_name"] = strategy_name
                        if order_price is not None:
                            existing_order_price = extra.get("order_price")
                            if (
                                style_type == "market"
                                and existing_order_price is not None
                                and existing_order_price != order_price
                            ):
                                extra.setdefault("requested_order_price", existing_order_price)
                                extra["broker_order_price"] = order_price
                            else:
                                extra["order_price"] = order_price
                        if settlement_state not in (None, ""):
                            extra["settlement_state"] = settlement_state
                        if settlement_pending_reason not in (None, ""):
                            extra["settlement_pending_reason"] = settlement_pending_reason
                    except Exception:
                        pass
                normalized_status = self._normalize_status(getattr(order, "status", None))
                resolved_price = getattr(order, "price", None)
                resolved_filled = getattr(order, "filled", None)
                if self._remember_order_snapshot_debug_signature(
                    mapped_oid,
                    status=normalized_status,
                    filled=resolved_filled,
                    price=resolved_price,
                    order_price=order_price,
                ):
                    self._order_debug(
                        "apply_order_snapshot",
                        local_order_id=mapped_oid,
                        broker_order_id=broker_oid,
                        status=normalized_status,
                        resolved_price=resolved_price,
                        requested_order_price=getattr(order, "extra", {}).get("requested_order_price")
                        or getattr(order, "extra", {}).get("order_price"),
                        broker_order_price=getattr(order, "extra", {}).get("broker_order_price"),
                        amount=getattr(order, "amount", None),
                        filled=resolved_filled,
                        snapshot=self._compact_order_snapshot(snap),
                    )

    def _snapshot_is_buy(self, snapshot: Dict[str, Any]) -> Optional[bool]:
        raw = snapshot.get("is_buy")
        if raw is None:
            raw = snapshot.get("isBuy")
        if isinstance(raw, str):
            value = raw.strip().lower()
            if value in {"buy", "b", "true", "1", "yes", "y"}:
                return True
            if value in {"sell", "s", "false", "0", "no", "n"}:
                return False
        if raw is not None:
            try:
                return bool(raw)
            except Exception:
                return None
        side = str(snapshot.get("order_type") or snapshot.get("side") or "").strip().lower()
        if "buy" in side:
            return True
        if "sell" in side:
            return False
        return None

    def _snapshot_order_time(self, snapshot: Dict[str, Any]) -> Optional[datetime]:
        raw_time = snapshot.get("order_time") or snapshot.get("add_time") or snapshot.get("time")
        if isinstance(raw_time, datetime):
            return raw_time
        if raw_time:
            try:
                return pd.to_datetime(raw_time).to_pydatetime()
            except Exception:
                return None
        return None

    def _build_broker_order_view(
        self,
        snapshot: Dict[str, Any],
        broker_order_id: str,
        mapped_order_id: Optional[str],
    ) -> Optional[Order]:
        mapped = self._orders.get(mapped_order_id) if mapped_order_id else None
        order_remark = snapshot.get("order_remark") or snapshot.get("remark")
        idempotency_key = snapshot.get("idempotency_key")
        strategy_name = snapshot.get("strategy_name")
        order_price = snapshot.get("order_price")
        order_sysid = snapshot.get("order_sysid")
        raw_status = snapshot.get("raw_status")
        settlement_state = snapshot.get("settlement_state")
        settlement_pending_reason = snapshot.get("settlement_pending_reason")

        if mapped is not None:
            extra = dict(getattr(mapped, "extra", {}) or {})
            extra["source"] = "broker"
            extra["is_external"] = False
            extra["engine_order_id"] = mapped_order_id
            style_type = (
                str(snapshot.get("style_type") or snapshot.get("style") or "").strip().lower()
            )
            if order_remark is not None:
                extra["order_remark"] = order_remark
            if idempotency_key is not None:
                extra["idempotency_key"] = idempotency_key
            if strategy_name is not None:
                extra["strategy_name"] = strategy_name
            if order_price is not None:
                existing_order_price = extra.get("order_price")
                if (
                    style_type == "market"
                    and existing_order_price is not None
                    and existing_order_price != order_price
                ):
                    extra.setdefault("requested_order_price", existing_order_price)
                    extra["broker_order_price"] = order_price
                else:
                    extra["order_price"] = order_price
            if order_sysid is not None:
                extra["order_sysid"] = order_sysid
            if raw_status is not None:
                extra["raw_status"] = raw_status
            if settlement_state not in (None, ""):
                extra["settlement_state"] = settlement_state
            if settlement_pending_reason not in (None, ""):
                extra["settlement_pending_reason"] = settlement_pending_reason
            return Order(
                order_id=broker_order_id,
                security=mapped.security,
                amount=int(mapped.amount or 0),
                filled=int(mapped.filled or 0),
                price=float(mapped.price or 0.0),
                status=self._coerce_status(mapped.status),
                add_time=mapped.add_time,
                is_buy=bool(mapped.is_buy),
                action=mapped.action,
                style=mapped.style,
                wait_timeout=mapped.wait_timeout,
                extra=extra,
            )

        security = snapshot.get("security") or snapshot.get("stock_code") or snapshot.get("code")
        if not security:
            return None
        amount = snapshot.get("amount")
        if amount is None:
            amount = snapshot.get("order_volume") or snapshot.get("volume")
        filled = self._snapshot_filled_amount(snapshot)
        price = self._resolve_snapshot_fill_price(snapshot)
        if price is None:
            price = self._maybe_float(snapshot.get("price"))
        status = snapshot.get("status") or snapshot.get("state") or OrderStatus.open.value
        is_buy = self._snapshot_is_buy(snapshot)

        extra: Dict[str, Any] = {
            "source": "broker",
            "is_external": True,
        }
        if order_remark is not None:
            extra["order_remark"] = order_remark
        if idempotency_key is not None:
            extra["idempotency_key"] = idempotency_key
        if strategy_name is not None:
            extra["strategy_name"] = strategy_name
        if order_price is not None:
            extra["order_price"] = order_price
        if order_sysid is not None:
            extra["order_sysid"] = order_sysid
        if raw_status is not None:
            extra["raw_status"] = raw_status
        if settlement_state not in (None, ""):
            extra["settlement_state"] = settlement_state
        if settlement_pending_reason not in (None, ""):
            extra["settlement_pending_reason"] = settlement_pending_reason
        submission_state = snapshot.get("submission_state")
        if submission_state not in (None, ""):
            extra["submission_state"] = submission_state

        return Order(
            order_id=broker_order_id,
            security=str(security),
            amount=int(amount or 0),
            filled=int(filled or 0),
            price=float(price or 0.0),
            status=self._coerce_status(status),
            add_time=self._snapshot_order_time(snapshot),
            is_buy=bool(is_buy) if is_buy is not None else True,
            action="open" if (is_buy is None or is_buy) else "close",
            style=OrderStyle.limit,
            extra=extra,
        )

    def _collect_broker_orders(
        self,
        snapshots: List[Dict[str, Any]],
        *,
        order_id: Optional[str],
        security: Optional[str],
        status_val: Optional[str],
    ) -> Dict[str, Order]:
        if not snapshots:
            return {}
        target_id = str(order_id) if order_id is not None else None
        result: Dict[str, Order] = {}
        for snap in snapshots:
            if not isinstance(snap, dict):
                continue
            broker_oid = snap.get("order_id") or snap.get("entrust_id")
            if not broker_oid:
                continue
            broker_oid_str = str(broker_oid)
            if target_id and broker_oid_str != target_id:
                continue
            mapped_oid = self._broker_order_index.get(broker_oid_str)
            order = self._build_broker_order_view(snap, broker_oid_str, mapped_oid)
            if not order:
                continue
            if security and order.security != security:
                continue
            if status_val is not None and self._status_value(order.status) != status_val:
                continue
            result[broker_oid_str] = order
        return result

    def _build_trade_from_snapshot(self, snapshot: Dict[str, Any]) -> Optional[Trade]:
        if not snapshot:
            return None
        trade_id = snapshot.get("trade_id") or snapshot.get("id") or snapshot.get("trade_no")
        order_id = snapshot.get("order_id") or snapshot.get("entrust_id")
        security = snapshot.get("security")
        if not security:
            security = snapshot.get("stock_code") or snapshot.get("code")
        if not trade_id and not order_id:
            return None
        mapped_order_id = str(order_id) if order_id is not None else ""
        if order_id is not None:
            mapped_order_id = self._broker_order_index.get(str(order_id), str(order_id))
        amount = (
            snapshot.get("amount") or snapshot.get("volume") or snapshot.get("trade_volume") or 0
        )
        price = snapshot.get("price") or snapshot.get("trade_price") or 0.0
        raw_time = snapshot.get("time") or snapshot.get("trade_time")
        trade_time = None
        if isinstance(raw_time, datetime):
            trade_time = raw_time
        elif raw_time:
            try:
                trade_time = pd.to_datetime(raw_time).to_pydatetime()
            except Exception:
                trade_time = None
        trade = Trade(
            order_id=mapped_order_id,
            security=str(security) if security else "",
            amount=int(amount or 0),
            price=float(price or 0.0),
            time=trade_time or self.context.current_dt,
            commission=float(snapshot.get("commission") or 0.0),
            tax=float(snapshot.get("tax") or 0.0),
            trade_id=str(trade_id) if trade_id else "",
        )
        if not trade.trade_id:
            trade.trade_id = f"T{hashlib.md5(f'{trade.order_id}-{trade.time}-{trade.amount}-{trade.price}'.encode('utf-8')).hexdigest()[:12]}"
        return trade

    def _sync_trades_from_broker(self, *, strict: bool = False) -> List[Dict[str, Any]]:
        """从券商读取成交快照，可选择不吞查询异常。

        Args:
            strict: 为 True 时不把连接或查询异常降级为空列表。

        Returns:
            List[Dict[str, Any]]: 券商成交快照。

        Raises:
            RuntimeError: 严格模式下券商不存在或不支持成交查询。
            Exception: 严格模式下原样传播券商查询异常。
        """
        broker = self.broker
        if not broker:
            if strict:
                raise RuntimeError("BROKER_TRADE_QUERY_UNAVAILABLE")
            return []
        getter = getattr(broker, "get_trades", None)
        if callable(getter):
            try:
                return getter() or []
            except Exception:
                if strict:
                    raise
                return []
        if strict:
            raise RuntimeError("BROKER_TRADE_QUERY_UNAVAILABLE")
        return []

    def _apply_trade_snapshots(self, snapshots: List[Dict[str, Any]]) -> None:
        if not snapshots:
            return
        with self._state_lock:
            for snap in snapshots:
                if not isinstance(snap, dict):
                    continue
                trade = self._build_trade_from_snapshot(snap)
                if not trade or not trade.trade_id:
                    continue
                self._trades[trade.trade_id] = trade

    def get_orders(
        self,
        order_id: Optional[str] = None,
        security: Optional[str] = None,
        status: Optional[object] = None,
        from_broker: bool = False,
        strict: bool = False,
    ) -> Dict[str, Order]:
        for queued in list(get_order_queue() or []):
            self._register_order(queued)
        snapshots = self._sync_orders_from_broker(
            from_broker=from_broker,
            strict=strict,
        )
        self._apply_order_snapshots(snapshots)

        status_val = self._normalize_status(status)
        if status is not None and status_val is None:
            return {}
        if from_broker:
            return self._collect_broker_orders(
                snapshots,
                order_id=order_id,
                security=security,
                status_val=status_val,
            )
        with self._state_lock:
            if not self._orders:
                return {}
            target_id = str(order_id) if order_id is not None else None
            result: Dict[str, Order] = {}
            for oid, order in list(self._orders.items()):
                if target_id and oid != target_id:
                    continue
                if security and order.security != security:
                    continue
                if status_val is not None and self._status_value(order.status) != status_val:
                    continue
                result[oid] = order
            return result

    def get_open_orders(self) -> Dict[str, Order]:
        open_states = {
            OrderStatus.new.value,
            "submitted",
            OrderStatus.open.value,
            OrderStatus.filling.value,
            OrderStatus.canceling.value,
        }
        orders = self.get_orders()
        if not orders:
            return {}
        return {
            oid: order
            for oid, order in orders.items()
            if self._status_value(order.status) in open_states
        }

    def get_trades(
        self,
        order_id: Optional[str] = None,
        security: Optional[str] = None,
        strict: bool = False,
    ) -> Dict[str, Trade]:
        snapshots = self._sync_trades_from_broker(strict=strict)
        self._apply_trade_snapshots(snapshots)
        with self._state_lock:
            if not self._trades:
                return {}
            target_id = str(order_id) if order_id is not None else None
            result: Dict[str, Trade] = {}
            for tid, trade in list(self._trades.items()):
                if target_id and trade.order_id != target_id:
                    continue
                if security and trade.security != security:
                    continue
                result[tid] = trade
            return result

    @staticmethod
    def _order_requires_realtime_snapshot(order: Order) -> bool:
        """判断订单数量或保护价是否必须使用新鲜实时快照。

        Args:
            order: 待规划的 BulletTrade 订单。

        Returns:
            bool: 价值/目标价值或非明确限价意图返回 True。
        """

        is_value_intent = hasattr(order, "_target_value")
        is_explicit_limit = isinstance(getattr(order, "style", None), LimitOrderStyle)
        return is_value_intent or not is_explicit_limit

    def _build_order_plan(self, order: Order, current_data: Any) -> Optional[_ResolvedOrder]:
        """把公共订单转换为券商可执行的数量、方向和价格计划。

        Args:
            order: 待规划的 BulletTrade 订单。
            current_data: 需实时价意图的快照集；明确股数限价时可为 None。

        Returns:
            Optional[_ResolvedOrder]: 可执行计划；停牌、缺价或无数量时为 None。

        Side Effects:
            只读取持仓和快照，不向 Broker 发送委托。
        """

        snapshot = None
        style_obj = getattr(order, "style", None)
        requires_snapshot = self._order_requires_realtime_snapshot(order)
        if requires_snapshot:
            try:
                snapshot = current_data[order.security]
            except Exception:
                log.warning(f"无法获取 {order.security} 的实时行情，忽略订单")
                return None
            if snapshot.paused:
                log.warning(f"{order.security} 停牌，取消订单")
                return None
            last_price = float(snapshot.last_price or 0.0)
            if last_price <= 0:
                fallback = snapshot.high_limit or snapshot.low_limit
                if not fallback or fallback <= 0:
                    log.warning(f"{order.security} 缺少可用价格，忽略订单")
                    return None
                last_price = float(fallback)
        elif isinstance(style_obj, LimitOrderStyle):
            last_price = float(style_obj.price)
            if last_price <= 0:
                log.warning(f"{order.security} 限价必须大于 0，忽略订单")
                return None
        else:
            log.error(f"{order.security} 订单意图缺少实时快照和明确限价")
            return None

        amount, is_buy = self._resolve_order_amount(order, last_price)
        if amount <= 0:
            log.debug(f"{order.security} 无需交易或数量不足，跳过")
            return None

        closeable = None
        if not is_buy:
            closeable = self._get_closeable_amount(order.security)
            if closeable <= 0:
                log.warning(f"{order.security} 当前无可卖数量，忽略订单")
                return None
        amount = pricing.adjust_order_amount(order.security, amount, is_buy, closeable=closeable)
        if amount <= 0:
            msg = "扣除手数后无可交易数量" if is_buy else "可卖数量不足或不足最小手数"
            log.debug(f"{order.security} {msg}")
            return None

        exec_price: Optional[float] = None
        if isinstance(style_obj, LimitOrderStyle):
            is_market = False
        elif isinstance(style_obj, MarketOrderStyle):
            is_market = True
        else:
            is_market = True
        if isinstance(style_obj, LimitOrderStyle):
            exec_price = float(style_obj.price)
        elif isinstance(style_obj, MarketOrderStyle) and style_obj.limit_price is not None:
            assert snapshot is not None
            exec_price = pricing.clamp_price_to_trade_bounds(
                order.security,
                float(style_obj.limit_price),
                last_price,
                getattr(snapshot, "high_limit", None),
                getattr(snapshot, "low_limit", None),
                is_buy,
            )
        else:
            assert snapshot is not None
            percent = self._resolve_price_percent(style_obj, is_buy)
            try:
                exec_price = pricing.compute_market_protect_price(
                    order.security,
                    snapshot.last_price,
                    getattr(snapshot, "high_limit", None),
                    getattr(snapshot, "low_limit", None),
                    percent,
                    is_buy,
                )
            except Exception as exc:
                log.error(f"{order.security} 无法计算保护价: {exc}")
                return None

        return _ResolvedOrder(
            order.security,
            amount,
            is_buy,
            exec_price,
            last_price,
            getattr(order, "wait_timeout", None),
            is_market,
        )

    def _resolve_order_amount(self, order: Order, last_price: float) -> Tuple[int, bool]:
        price = last_price if last_price > 0 else 1.0
        if getattr(order, "_is_target_amount", False):
            target = int(getattr(order, "_target_amount", 0))
            current = self._get_position_amount(order.security)
            delta = target - current
            return abs(delta), delta > 0

        if getattr(order, "_is_target_value", False):
            target_value = float(getattr(order, "_target_value", 0.0))
            current_amount = self._get_position_amount(order.security)
            target_amount = self._amount_from_value(target_value, price)
            delta_amount = target_amount - current_amount
            return abs(delta_amount), delta_amount > 0

        if hasattr(order, "_target_value") and not getattr(order, "_is_target_value", False):
            target_value = float(getattr(order, "_target_value", 0.0))
            amount = self._amount_from_value(abs(target_value), price)
            return amount, bool(order.is_buy)

        amount = int(order.amount or 0)
        return abs(amount), bool(order.is_buy)

    def _resolve_price_percent(self, style: object, is_buy: bool) -> float:
        return pricing.resolve_market_percent(
            style,
            is_buy,
            self.config.buy_price_percent,
            self.config.sell_price_percent,
        )

    def _get_position_amount(self, security: str) -> int:
        pos = self.context.portfolio.positions.get(security)
        return int(pos.total_amount) if pos else 0

    def _get_open_position_symbols(self) -> Set[str]:
        positions = getattr(self.context.portfolio, "positions", {}) or {}
        result: Set[str] = set()
        for sec, pos in positions.items():
            try:
                amount = int(getattr(pos, "total_amount", 0) or 0)
            except Exception:
                amount = 0
            if amount > 0:
                result.add(sec)
        return result

    def _get_closeable_amount(self, security: str) -> int:
        pos = self.context.portfolio.positions.get(security)
        if not pos:
            if self.broker and hasattr(self.broker, "get_positions"):
                try:
                    positions = self.broker.get_positions()
                    for p in positions:
                        if p.get("security") == security or p.get("code") == security:
                            return int(p.get("closeable_amount", p.get("amount", 0)) or 0)
                except Exception:
                    pass
            return 0
        return int(pos.closeable_amount or pos.total_amount or 0)

    # ------------------------------------------------------------------
    # 券商管理
    # ------------------------------------------------------------------

    def _create_broker(self) -> BrokerBase:
        """创建当前 LiveEngine 使用的券商实例。

        Returns:
            由显式 ``broker_factory`` 或全局券商注册表构造、尚未连接的券商实例。

        Raises:
            ValueError: 配置的券商名称尚未注册时抛出。
            RuntimeError: 已注册券商缺少必需配置时抛出。

        Side Effects:
            仅构造对象，不调用 ``connect``，因此不会在策略初始化前建立网络连接。
        """

        if self._broker_factory:
            return self._broker_factory()

        cfg = get_broker_config()
        name = (self.broker_name or cfg.get("default") or "simulator").lower()
        return create_broker(name, cfg)

    # ------------------------------------------------------------------
    # Tick 订阅
    # ------------------------------------------------------------------

    def register_tick_subscription(self, symbols: Sequence[str], markets: Sequence[str]) -> None:
        if self.config.checkpoint_persistence_enabled:
            raise RuntimeError("严格 checkpoint 模式不支持 tick 订阅")
        if not symbols and not markets:
            return
        limit = max(1, self.config.tick_subscription_limit)
        if len(self._tick_symbols.union(symbols)) > limit:
            raise ValueError(f"tick 订阅超限：最多 {limit} 个，当前 {len(self._tick_symbols)} 个")

        self._tick_subscription_updated = True
        self._tick_symbols.update(symbols)
        self._tick_markets.update(markets)
        if not self.is_broker_ledger_recovery():
            persist_subscription_state(self._tick_symbols, self._tick_markets)

        # 串行高频模式在 _bootstrap 完成账本恢复与 process_initialize 后统一开启订阅；
        # 运行中动态追加订阅则立即同步。
        if not self.is_serial_tick_mode() or self._serial_tick_dispatcher is not None:
            self._sync_provider_subscription()
        log.info(
            "已登记 tick 订阅: symbols=%s markets=%s",
            list(self._tick_symbols),
            list(self._tick_markets),
        )

    def unregister_tick_subscription(self, symbols: Sequence[str], markets: Sequence[str]) -> None:
        if self.config.checkpoint_persistence_enabled:
            raise RuntimeError("严格 checkpoint 模式不支持 tick 订阅变更")
        self._tick_subscription_updated = True
        for sym in symbols:
            self._tick_symbols.discard(sym)
        for mk in markets:
            self._tick_markets.discard(mk)
        if not self.is_broker_ledger_recovery():
            persist_subscription_state(self._tick_symbols, self._tick_markets)
        self._sync_provider_subscription(
            unsubscribe=True, symbols=list(symbols), markets=list(markets)
        )

    def unsubscribe_all_ticks(self) -> None:
        if self.config.checkpoint_persistence_enabled:
            raise RuntimeError("严格 checkpoint 模式不支持 tick 订阅变更")
        self._tick_subscription_updated = True
        self._tick_symbols.clear()
        self._tick_markets.clear()
        if not self.is_broker_ledger_recovery():
            persist_subscription_state(self._tick_symbols, self._tick_markets)
        self._sync_provider_subscription(unsubscribe=True, symbols=None, markets=None)

    def get_current_tick_snapshot(self, symbol: str) -> Optional[Any]:
        if symbol in self._latest_ticks:
            return self._latest_ticks[symbol]
        tick = self._fetch_tick_snapshot(symbol)
        if tick:
            self._latest_ticks[symbol] = tick
        return tick

    def _fetch_tick_snapshot(self, symbol: str) -> Optional[Any]:
        if self._data_provider is not None and hasattr(self._data_provider, "get_current_tick"):
            try:
                tick = self._data_provider.get_current_tick(symbol)
                if tick:
                    return tick
            except Exception:
                return None
        try:
            if self.broker and hasattr(self.broker, "get_current_tick"):
                tick = self.broker.get_current_tick(symbol)  # type: ignore[attr-defined]
                if tick:
                    return tick
        except Exception:
            return None
        try:
            provider = self._resolve_data_provider()
            if provider and hasattr(provider, "get_current_tick"):
                return provider.get_current_tick(symbol)  # type: ignore[attr-defined]
        except Exception:
            return None
        return None

    def _sync_provider_subscription(
        self,
        initial: bool = False,
        unsubscribe: bool = False,
        symbols: Optional[List[str]] = None,
        markets: Optional[List[str]] = None,
    ) -> None:
        """
        将当前订阅状态同步给数据提供者。
        """
        try:
            provider = self._resolve_data_provider()
            if not provider:
                return
            if unsubscribe:
                unsub_ticks = getattr(provider, "unsubscribe_ticks", None)
                if callable(unsub_ticks):
                    unsub_ticks(symbols)
                if markets:
                    unsub_markets = getattr(provider, "unsubscribe_markets", None)
                    if callable(unsub_markets):
                        unsub_markets(markets)
                return
            # subscribe
            if self.is_serial_tick_mode() and self._serial_tick_dispatcher is not None:
                if self.handle_tick_func and hasattr(provider, "set_tick_callback"):
                    provider.set_tick_callback(self._serial_tick_dispatcher.enqueue)
                    self._provider_tick_callback_bound = True
                status_binder = getattr(provider, "set_status_callback", None)
                if not callable(status_binder):
                    status_binder = getattr(provider, "set_stream_status_callback", None)
                if callable(status_binder):
                    status_binder(self._build_serial_status_handler())
            elif self.handle_tick_func and hasattr(provider, "set_tick_callback"):
                provider.set_tick_callback(self._provider_tick_callback)  # type: ignore[attr-defined]
                self._provider_tick_callback_bound = True
            if self._tick_symbols:
                sub_ticks = getattr(provider, "subscribe_ticks", None)
                if callable(sub_ticks):
                    sub_ticks(list(self._tick_symbols))
            if self._tick_markets:
                sub_markets = getattr(provider, "subscribe_markets", None)
                if callable(sub_markets):
                    sub_markets(list(self._tick_markets))
            if initial and (self._tick_symbols or self._tick_markets):
                log.info(
                    "已向数据源同步 tick 订阅: symbols=%s markets=%s mode=%s",
                    list(self._tick_symbols),
                    list(self._tick_markets),
                    self.config.tick_dispatch_mode,
                )
        except Exception:
            log.warning("同步数据源 tick 订阅失败", exc_info=True)

    def _build_serial_status_handler(self) -> Callable[[Any], None]:
        """构造单次订阅会话的流状态回调包装器，屏蔽首包 SUBSCRIBED 误触发重同步。

        仅过滤本会话首次 ``SUBSCRIBED``（且 ``connected`` 不为 False）自带的
        ``resync_required=True``，允许此前正常的 ``CONNECTED`` 事件不误消耗过滤机会；
        若在首包 ``SUBSCRIBED`` 前已出现真实断流或异常，则直接放行并置位。

        Returns:
            Callable[[Any], None]: 供推送型行情提供者注册的状态回调。
        """

        dispatcher = self._serial_tick_dispatcher
        seen_subscribed = False

        def _handle_status(info: Any) -> None:
            nonlocal seen_subscribed
            if dispatcher is None:
                return
            if isinstance(info, Mapping):
                code = str(info.get("code") or "").strip().upper()
                connected_false = "connected" in info and info.get("connected") is False
                disconnected = bool(info.get("disconnected")) or connected_false
                if (
                    not seen_subscribed
                    and code == "SUBSCRIBED"
                    and not disconnected
                    and info.get("resync_required")
                ):
                    seen_subscribed = True
                    normalized = dict(info)
                    normalized["resync_required"] = False
                    dispatcher.on_status(normalized)
                    return
                if code == "SUBSCRIBED" or disconnected or info.get("resync_required"):
                    seen_subscribed = True
            elif getattr(info, "resync_required", False):
                seen_subscribed = True
            dispatcher.on_status(info)

        return _handle_status

    def _start_serial_tick_runtime(self) -> None:
        """初始化并启动高频串行 Tick 调度器及解耦订单/到期撤单管理器。

        Side Effects:
            创建 LiveTickOrderManager 和 SerialTickDispatcher 并启动专属单消费者线程。
        """

        if self._tick_order_manager is None:
            self._tick_order_manager = LiveTickOrderManager(
                self,
                poll_interval_seconds=self.config.tick_cancel_poll_interval_seconds,
            )
        if self._serial_tick_dispatcher is None:
            self._serial_tick_dispatcher = SerialTickDispatcher(
                on_tick=self._dispatch_serial_tick,
                on_resync=self._handle_serial_tick_resync,
                on_fatal_error=self._on_serial_tick_fatal_error,
                maxsize=self.config.tick_queue_maxsize,
                reconnect_delay_seconds=self.config.tick_reconnect_delay_seconds,
                raw_depth_size_unit=self.config.tick_depth_size_unit,
                fail_on_tick_error=self.config.fail_on_tick_error,
            )
        self._serial_tick_dispatcher.start()

    def _on_serial_tick_fatal_error(self, exc: BaseException) -> None:
        """在串行 Tick 回调发生致命错误时安全唤醒事件循环停止引擎。

        Args:
            exc: 导致中止的异常对象。
        """

        _ = exc
        loop = self._loop
        stop_event = self._stop_event
        if loop is not None and loop.is_running() and stop_event is not None:
            loop.call_soon_threadsafe(stop_event.set)

    def _dispatch_serial_tick(self, tick: LiveTick) -> None:
        """在专属单消费者线程内同步执行一帧 handle_tick，并在返回后非阻塞派发新订单。

        Args:
            tick: 标准化后的 LiveTick 对象。

        Side Effects:
            更新最新 Tick 缓存与上下文时刻，调用策略 ``handle_tick``，
            并在回调返回后立即排空队列投递给独立异步执行通道。
        """

        if not self._market_callbacks_enabled or not self.handle_tick_func:
            return
        if tick.code:
            self._latest_ticks[tick.code] = tick
        self.context.previous_dt = self.context.current_dt
        self.context.current_dt = tick.datetime

        args = self._resolve_hook_args(self.handle_tick_func, (tick,))
        use_async_orders = bool(
            self.config.tick_order_async_dispatch and self._tick_order_manager is not None
        )
        queue_ctx = _order_queue_scope() if use_async_orders else nullcontext()
        drained: List[Order] = []
        callback_failed = False
        self._in_serial_tick_callback = True
        try:
            with queue_ctx:
                try:
                    result = self.handle_tick_func(*args)
                    if inspect.isawaitable(result):
                        loop = self._loop
                        if loop is not None and loop.is_running():
                            fut = asyncio.run_coroutine_threadsafe(result, loop)
                            fut.result()
                except BaseException:
                    callback_failed = True
                    raise
                finally:
                    if use_async_orders:
                        drained = _drain_order_queue()
        finally:
            self._in_serial_tick_callback = False
            if callback_failed and drained:
                with self._state_lock:
                    for aborted_order in drained:
                        aborted_order.status = OrderStatus.rejected
                        extra = getattr(aborted_order, "extra", None)
                        if not isinstance(extra, dict):
                            extra = {}
                            aborted_order.extra = extra
                        extra["reject_reason"] = "handle_tick_exception"
                        extra["broker_called"] = False
        if drained and self._tick_order_manager is not None:
            self._tick_order_manager.enqueue_orders(drained)

    def _close_tick_stream_quietly(self) -> None:
        """退订并关闭当前行情推送流，吞掉退出清理阶段的非致命异常。"""

        try:
            provider = self._resolve_data_provider()
        except Exception:
            provider = None
        if provider is None:
            return
        try:
            unsub_ticks = getattr(provider, "unsubscribe_ticks", None)
            if callable(unsub_ticks) and self._tick_symbols:
                unsub_ticks(list(self._tick_symbols))
        except Exception as exc:
            log.debug(f"退订 tick 标的异常: {exc}")
        try:
            unsub_markets = getattr(provider, "unsubscribe_markets", None)
            if callable(unsub_markets) and self._tick_markets:
                unsub_markets(list(self._tick_markets))
        except Exception as exc:
            log.debug(f"退订市场 tick 异常: {exc}")
        if self._owns_data_provider:
            closer = getattr(provider, "close", None)
            if callable(closer):
                try:
                    closer()
                except Exception as exc:
                    log.debug(f"关闭旧行情流异常: {exc}")

    def _handle_serial_tick_resync(self, reason: str) -> None:
        """处理断流、队满溢出或 resync_required：关闭旧流、通知策略并重新订阅。

        Args:
            reason: 触发重同步的原因。

        Side Effects:
            退订并关闭旧行情提供者；若提供 ``data_provider_factory`` 则重建新实例；
            若策略定义了 ``on_tick_stream_resync`` 则在消费线程内同步通知后重新订阅。
        """

        self._close_tick_stream_quietly()
        if self._data_provider_factory is not None:
            self._data_provider = self._data_provider_factory()
            self._owns_data_provider = True
            if isinstance(self._data_provider, DataProvider):
                set_data_provider(self._data_provider)
                self._global_provider_overridden = True
        if self.on_tick_stream_resync_func is not None:
            args = self._resolve_hook_args(self.on_tick_stream_resync_func, (reason,))
            result = self.on_tick_stream_resync_func(*args)
            if inspect.isawaitable(result) and self._loop is not None and self._loop.is_running():
                asyncio.run_coroutine_threadsafe(result, self._loop).result()
        if self._tick_symbols or self._tick_markets:
            self._sync_provider_subscription(initial=False)

    def _recover_from_broker_ledger(self) -> BrokerLedgerSnapshot:
        """从 Broker / 虚拟盘真实账本重建运行态（资金、持仓、可卖、在途与未知单、成交）。

        Returns:
            BrokerLedgerSnapshot: 包含完整权威账本事实的不可变恢复快照。

        Side Effects:
            以柜台快照原子刷新组合资金与持仓，重建 ``_orders`` / ``_broker_order_index``
            与 ``_trades``，并将恢复视图挂载到 ``context.run_params["ledger_recovery"]``。
        """

        summary = self._safe_account_info()
        if summary:
            self._apply_account_snapshot(summary)

        order_snapshots = self._sync_orders_from_broker(from_broker=True)
        trade_snapshots = self._sync_trades_from_broker()
        self._apply_trade_snapshots(trade_snapshots)

        recovered_orders: List[Order] = []
        open_orders: List[Order] = []
        unknown_orders: List[Order] = []
        open_states = {
            OrderStatus.new.value,
            "submitted",
            OrderStatus.open.value,
            OrderStatus.filling.value,
            OrderStatus.canceling.value,
        }

        with self._state_lock:
            for snap in order_snapshots or []:
                if not isinstance(snap, dict):
                    continue
                broker_oid = snap.get("order_id") or snap.get("entrust_id")
                if not broker_oid:
                    continue
                broker_oid_str = str(broker_oid)
                mapped_oid = self._broker_order_index.get(broker_oid_str)
                view = self._build_broker_order_view(snap, broker_oid_str, mapped_oid)
                if view is None:
                    continue
                if mapped_oid is None:
                    setattr(view, "_broker_order_id", broker_oid_str)
                    self._orders[view.order_id] = view
                    self._broker_order_index[broker_oid_str] = view.order_id
                    stored = view
                else:
                    self._apply_order_snapshots([snap])
                    stored = self._orders[mapped_oid]
                recovered_orders.append(stored)
                st_val = self._status_value(stored.status)
                extra = getattr(stored, "extra", {}) or {}
                if st_val in open_states:
                    open_orders.append(stored)
                if (
                    extra.get("submission_state") == "unknown"
                    or broker_oid_str.startswith("submit_unknown:")
                    or (st_val == OrderStatus.new.value and not getattr(stored, "_broker_order_id", None))
                ):
                    unknown_orders.append(stored)

            # 同时纳入尚未认领的本地未知提交委托。
            for _, (pending_order, _, _) in self._pending_submissions.items():
                if pending_order not in unknown_orders:
                    unknown_orders.append(pending_order)
                if pending_order not in open_orders:
                    open_orders.append(pending_order)

            target = self._portfolio_target()
            positions_view: Dict[str, Dict[str, Any]] = {}
            for sec, pos in target.positions.items():
                positions_view[sec] = {
                    "amount": int(getattr(pos, "total_amount", 0) or 0),
                    "closeable_amount": int(getattr(pos, "closeable_amount", 0) or 0),
                    "avg_cost": float(getattr(pos, "avg_cost", 0.0) or 0.0),
                    "market_value": float(getattr(pos, "value", 0.0) or 0.0),
                }
            snapshot = BrokerLedgerSnapshot(
                recovered_at=self._now(),
                available_cash=float(getattr(target, "available_cash", 0.0) or 0.0),
                total_value=float(getattr(target, "total_value", 0.0) or 0.0),
                positions=positions_view,
                orders=recovered_orders,
                open_orders=open_orders,
                unknown_orders=unknown_orders,
                trades=list(self._trades.values()),
            )
            self._last_ledger_recovery = snapshot
            self.context.run_params["ledger_recovery"] = snapshot
            log.info(
                "Broker 账本恢复完成: available_cash=%.2f, positions=%s, orders=%s, open=%s, unknown=%s, trades=%s",
                snapshot.available_cash,
                len(snapshot.positions),
                len(snapshot.orders),
                len(snapshot.open_orders),
                len(snapshot.unknown_orders),
                len(snapshot.trades),
            )
            return snapshot

    async def recover_from_broker_ledger(self) -> BrokerLedgerSnapshot:
        """异步触发一次 Broker 权威账本恢复，并在存在策略钩子时回调。

        Returns:
            BrokerLedgerSnapshot: 最新恢复快照。
        """

        snapshot = await asyncio.to_thread(self._recover_from_broker_ledger)
        if self.on_broker_ledger_recovered_func is not None:
            await self._call_hook(self.on_broker_ledger_recovered_func, snapshot)
        return snapshot

    def _provider_tick_callback(self, data: Any) -> None:
        """
        数据源推送 tick 时的直通回调：不拆分、不加工，直接转发给策略的 handle_tick。
        """
        if not self._market_callbacks_enabled or not self.handle_tick_func or not self._loop:
            return
        try:
            asyncio.run_coroutine_threadsafe(self._call_hook(self.handle_tick_func, data), self._loop)  # type: ignore[arg-type]
        except Exception:
            pass

    async def _tick_loop(self) -> None:
        if not self.config.tick_sync_enabled:
            return
        interval = max(1, self.config.tick_sync_interval)
        assert self._loop is not None
        while not self._stop_event.is_set():
            # provider 已绑定 tick 回调则不再轮询，避免重复采样或回落到精简快照
            if self._provider_tick_callback_bound:
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
                except asyncio.TimeoutError:
                    continue
                continue

            if self._tick_symbols:
                for sym in list(self._tick_symbols):
                    try:
                        tick = await self._loop.run_in_executor(
                            None, self._fetch_tick_snapshot, sym
                        )
                    except Exception:
                        tick = None
                    if tick:
                        self._latest_ticks[sym] = tick
                        await self._call_hook(self.handle_tick_func, tick)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
            except asyncio.TimeoutError:
                continue

    # ------------------------------------------------------------------
    # 后台任务
    # ------------------------------------------------------------------

    def _start_background_jobs(self) -> None:
        assert self._loop is not None
        if self.config.account_sync_enabled and self.broker and self.broker.supports_account_sync():
            self._background_tasks.append(
                self._loop.create_task(
                    self._periodic_task(
                        "account-sync",
                        self.config.account_sync_interval,
                        self._account_sync_step,
                    )
                )
            )
        if self.config.order_sync_enabled and self.broker and self.broker.supports_orders_sync():
            self._background_tasks.append(
                self._loop.create_task(
                    self._periodic_task(
                        "order-sync",
                        self.config.order_sync_interval,
                        self._order_sync_step,
                    )
                )
            )
        if self.config.risk_check_enabled:
            self._background_tasks.append(
                self._loop.create_task(
                    self._periodic_task(
                        "risk",
                        self.config.risk_check_interval,
                        self._risk_step,
                    )
                )
            )
        if self.config.broker_heartbeat_interval > 0 and self.broker:
            self._background_tasks.append(
                self._loop.create_task(
                    self._periodic_task(
                        "heartbeat",
                        self.config.broker_heartbeat_interval,
                        self._heartbeat_step,
                    )
                )
            )
        # Tick 轮询
        self._background_tasks.append(self._loop.create_task(self._tick_loop()))

    async def _periodic_task(
        self, name: str, interval: int, coro_func: Callable[[], Awaitable[None]]
    ) -> None:
        if interval <= 0:
            return
        assert self._loop is not None and self._stop_event is not None
        while not self._stop_event.is_set():
            try:
                await coro_func()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning(f"后台任务 {name} 执行失败: {exc}")
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
            except asyncio.TimeoutError:
                continue

    async def _account_sync_step(self) -> None:
        if not self.broker or not self.broker.supports_account_sync():
            return
        assert self._loop is not None
        snapshot = await self._loop.run_in_executor(None, self.broker.sync_account)
        if snapshot:
            try:
                self._apply_account_snapshot(snapshot)
            except Exception as exc:
                log.warning(f"账户同步数据解析失败: {exc}")
            else:
                self._last_account_refresh = datetime.now()

    async def _order_sync_step(self) -> None:
        if not self.broker or not self.broker.supports_orders_sync():
            return
        assert self._loop is not None
        try:
            snapshots = await self._loop.run_in_executor(None, self._sync_orders_from_broker)
            if snapshots:
                self._apply_order_snapshots(snapshots)
        except Exception as exc:
            log.debug(f"订单同步失败: {exc}")

    async def _risk_step(self) -> None:
        if not self._risk:
            return
        try:
            summary = self._risk.get_status_summary()
            log.info(summary)
        except Exception:
            pass

    async def _heartbeat_step(self) -> None:
        if not self.broker:
            return
        assert self._loop is not None
        try:
            await self._loop.run_in_executor(None, self.broker.heartbeat)
        except Exception as exc:
            log.warning(f"券商心跳异常: {exc}")

    # ------------------------------------------------------------------
    # 工具函数
    # ------------------------------------------------------------------

    def _init_broker(self) -> None:
        self._ensure_broker_created()
        assert self.broker is not None
        self.broker.connect()
        summary = self._safe_account_info()
        positions = summary.get("positions") or []
        log.info(
            "券商 %s 连接成功: account_id=%s, type=%s, 可用资金=%s, 总资产=%s, 持仓数=%s",
            self.broker.__class__.__name__,
            summary.get("account_id") or getattr(self.broker, "account_id", ""),
            summary.get("account_type") or getattr(self.broker, "account_type", ""),
            summary.get("available_cash"),
            summary.get("total_value"),
            len(positions),
        )
        self._log_account_positions(summary)
        if summary:
            self._apply_account_snapshot(summary)

    def _ensure_broker_created(self) -> None:
        if self.broker is None:
            self.broker = self._create_broker()

    @staticmethod
    def _normalize_strategy_capability_profile(value: Any) -> StrategyCapabilityProfile:
        """把字符串或枚举规范化为策略能力画像。

        Args:
            value: ``StrategyCapabilityProfile`` 或其字符串值。

        Returns:
            StrategyCapabilityProfile: 规范化后的画像枚举。

        Raises:
            ValueError: 画像名称不在公开枚举中时抛出。
        """

        if isinstance(value, StrategyCapabilityProfile):
            return value
        return StrategyCapabilityProfile(str(value).strip().lower())

    @staticmethod
    def _callable_references_capability_api(callback: Optional[Callable]) -> bool:
        """检查策略回调是否静态引用能力声明 API。

        Args:
            callback: 已加载的 ``initialize`` 回调，可以为 None。

        Returns:
            bool: 代码对象或其嵌套代码引用
            ``require_data_capabilities`` 时为 True。

        Side Effects:
            无；不执行策略回调，仅检查 Python 代码对象。
        """

        root_code = getattr(callback, "__code__", None)
        if root_code is None:
            return False
        pending = [root_code]
        while pending:
            code = pending.pop()
            if "require_data_capabilities" in code.co_names:
                return True
            pending.extend(item for item in code.co_consts if inspect.iscode(item))
        return False

    def _read_static_strategy_capability_requirements(
        self, module: Any
    ) -> Optional[StrategyCapabilityRequirements]:
        """从策略模块读取无副作用的静态能力声明。

        Args:
            module: 已加载但尚未执行 ``initialize`` 的策略模块。

        Returns:
            Optional[StrategyCapabilityRequirements]: 已校验声明；未声明时为 None。

        Raises:
            TypeError: 声明不是公开对象、字符串或映射时抛出。
            ValueError: 画像、版本或能力集合不合法时抛出。

        Side Effects:
            只读取模块属性，不初始化 Provider、Feed 或 Broker。
        """

        declaration = getattr(module, "STRATEGY_CAPABILITY_REQUIREMENTS", None)
        if declaration is None:
            profile_value = getattr(module, "STRATEGY_CAPABILITY_PROFILE", None)
            if profile_value is None:
                return None
            profile = self._normalize_strategy_capability_profile(profile_value)
            return StrategyCapabilityRequirements.for_profile(profile)
        if isinstance(declaration, StrategyCapabilityRequirements):
            return declaration
        if isinstance(declaration, str):
            profile = self._normalize_strategy_capability_profile(declaration)
            return StrategyCapabilityRequirements.for_profile(profile)
        if isinstance(declaration, Mapping):
            profile = self._normalize_strategy_capability_profile(
                declaration.get("profile", StrategyCapabilityProfile.EXECUTION_ONLY.value)
            )
            schema_version = str(declaration.get("schema_version", "1"))
            if "required" in declaration or "optional" in declaration:
                return StrategyCapabilityRequirements(
                    profile=profile,
                    required=tuple(declaration.get("required", ())),
                    optional=tuple(declaration.get("optional", ())),
                    schema_version=schema_version,
                )
            return StrategyCapabilityRequirements.for_profile(
                profile=profile,
                add_required=tuple(declaration.get("add_required", ())),
                add_optional=tuple(declaration.get("add_optional", ())),
                remove_required=tuple(declaration.get("remove_required", ())),
                schema_version=schema_version,
            )
        raise TypeError(
            "STRATEGY_CAPABILITY_REQUIREMENTS 必须是 " "StrategyCapabilityRequirements、profile 字符串或映射"
        )

    def require_data_capabilities(
        self,
        required: Sequence[str] = (),
        optional: Sequence[str] = (),
        profile: Optional[Any] = None,
        schema_version: Optional[str] = None,
    ) -> StrategyCapabilityRequirements:
        """在 ``initialize`` 内追加本策略的原子数据能力要求。

        Args:
            required: 缺失或未就绪时必须停止启动的 capability ID。
            optional: 缺失时只记录诊断、不阻断启动的 capability ID。
            profile: 可选画像；必须与已声明画像一致。
            schema_version: 可选声明版本；必须与已声明版本一致。

        Returns:
            StrategyCapabilityRequirements: 合并、去重后的不可变要求。

        Raises:
            RuntimeError: 在 ``initialize`` 之外尝试改变能力合同时抛出。
            ValueError: 画像或版本与已有静态声明冲突时抛出。

        Side Effects:
            只更新引擎内存中的待预检清单，不解析路由、不连网且不调用 Broker。
        """

        if self._startup_phase != "initialize":
            raise RuntimeError("数据能力要求只能在策略 initialize 阶段追加")
        current = self.strategy_capability_requirements
        requested_profile = (
            self._normalize_strategy_capability_profile(profile) if profile is not None else None
        )
        if current is None:
            current = StrategyCapabilityRequirements(
                profile=requested_profile or StrategyCapabilityProfile.EXECUTION_ONLY,
                required=(),
                optional=(),
                schema_version=schema_version or "1",
            )
        elif requested_profile is not None and requested_profile is not current.profile:
            raise ValueError(
                f"能力画像冲突: existing={current.profile.value}, " f"requested={requested_profile.value}"
            )
        if schema_version is not None and str(schema_version) != current.schema_version:
            raise ValueError(
                f"能力声明版本冲突: existing={current.schema_version}, " f"requested={schema_version}"
            )
        merged_required = set(current.required)
        merged_required.update(str(item) for item in required)
        merged_optional = set(current.optional)
        merged_optional.update(str(item) for item in optional)
        merged_optional.difference_update(merged_required)
        self.strategy_capability_requirements = StrategyCapabilityRequirements(
            profile=current.profile,
            required=tuple(merged_required),
            optional=tuple(merged_optional),
            schema_version=current.schema_version,
        )
        return self.strategy_capability_requirements

    def _preflight_strategy_capabilities(
        self,
    ) -> Optional[StrategyCapabilityPreflight]:
        """对当前策略要求解析唯一 owner 并检查 readiness。

        Returns:
            Optional[StrategyCapabilityPreflight]: 固定的路由快照；未声明时为 None。

        Raises:
            DataCapabilityUnavailableError: 存在必需能力但未配置 Router 时抛出。
            DataCapabilityError: Router 报告 owner 缺失或 readiness 不满足时原样抛出。

        Side Effects:
            只读取 manifest 和路由状态，不初始化 owner 或执行数据查询。
        """

        requirements = self.strategy_capability_requirements
        if requirements is None:
            return None
        router = self.data_source_router
        if router is None and requirements.required:
            raise DataCapabilityUnavailableError(requirements.required[0], "router_not_configured")
        return (router or DataSourceRouter()).preflight(requirements)

    def _finalize_strategy_capabilities(self) -> None:
        """在 ``initialize`` 返回后固定最终能力路由快照。

        Returns:
            None。

        Raises:
            DataCapabilityError: 新增必需能力无 owner 或未就绪时抛出。

        Side Effects:
            替换 ``strategy_capability_preflight`` 快照；不连接 Broker 或 Feed。
        """

        self.strategy_capability_preflight = self._preflight_strategy_capabilities()

    def validate_broker_write_request(self, operation: str) -> None:
        """确保一次实盘写意图不会穿过启动预检边界。

        Args:
            operation: 用于稳定错误信息的写操作名。

        Returns:
            None；引擎尚未启动的兼容测试态或已 ready 时正常返回。

        Raises:
            RuntimeError: initialize、连接、关闭或预检阶段请求写操作时抛出。
        """

        if operation == "order" and self._schedule_batch_failed_reason is not None:
            raise RuntimeError(
                "实盘写请求被拒绝: "
                f"operation={operation}, "
                "schedule_batch_state=failed, "
                f"reason={self._schedule_batch_failed_reason}"
            )
        if self._startup_phase not in {"created", "ready"}:
            raise RuntimeError(
                f"实盘写请求被拒绝: operation={operation}, " f"startup_phase={self._startup_phase}"
            )

    def validate_order_request(self, requires_realtime_snapshot: bool) -> Optional[RouteDecision]:
        """在订单入队前检查启动阶段和按需实时价能力。

        Args:
            requires_realtime_snapshot: 价值单、目标价值或市价保护价意图为 True。

        Returns:
            Optional[RouteDecision]: 能力合同已启用时的实时快照路由；
            明确股数限价或旧兼容模式下为 None。

        Raises:
            RuntimeError: 启动预检尚未完成时抛出。
            DataCapabilityError: 需要实时价但 owner 缺失、过期或未就绪时抛出。

        Side Effects:
            仅缓存 RouteDecision 供诊断，不读数据且不调用 Broker。
        """

        self.validate_broker_write_request("order")
        capability_contract_enabled = (
            self.data_source_router is not None or self.strategy_capability_requirements is not None
        )
        if not requires_realtime_snapshot or not capability_contract_enabled:
            return None
        if self.data_source_router is None:
            raise DataCapabilityUnavailableError(
                "realtime.snapshot.l1",
                "router_not_configured_for_price_dependent_order",
            )
        decision = self.data_source_router.resolve(
            CapabilityRequest(capability_id="realtime.snapshot.l1")
        )
        self._dynamic_capability_decisions[decision.capability_id] = decision
        return decision

    def _preflight_live_components(self) -> None:
        """在策略 initialize 和任何网络连接前检查实盘组件。

        Returns:
            None；全部组件的本地前置条件满足时正常返回。

        Raises:
            RuntimeError: 券商平台、依赖、bundle、ABI 或策略必需路由未就绪时抛出。

        Side Effects:
            调用 BrokerBase.preflight 并读取 capability manifest；禁止编译、监听、柜台连接和交易写操作。
        """

        self._ensure_broker_created()
        assert self.broker is not None
        self.broker.preflight()
        self.strategy_capability_preflight = self._preflight_strategy_capabilities()

    def _acquire_live_locks(self) -> None:
        if self._runtime_lock and self._instance_lock:
            return
        self._ensure_broker_created()
        assert self.broker is not None

        metadata = self._build_live_lock_metadata()
        runtime_dir = Path(self.config.runtime_dir).expanduser().resolve()
        runtime_lock = ManagedLiveLock(
            lock_path=runtime_dir / ".live.lock",
            metadata_path=runtime_dir / ".live.lock.json",
            metadata=dict(metadata, lock_kind="runtime_dir"),
            busy_message=f"实盘启动被拒绝：RUNTIME_DIR 已被其他 live 实例占用 ({runtime_dir})",
        )
        runtime_lock.acquire()
        try:
            instance_key = self._build_instance_lock_key(metadata)
            instance_dir = get_live_lock_dir()
            instance_lock = ManagedLiveLock(
                lock_path=instance_dir / f"{instance_key}.lock",
                metadata_path=instance_dir / f"{instance_key}.json",
                metadata=dict(metadata, lock_kind="logical_instance", instance_key=instance_key),
                busy_message="实盘启动被拒绝：检测到同机同策略同账号的重复 live 实例",
            )
            instance_lock.acquire()
        except Exception:
            runtime_lock.release()
            raise

        self._runtime_lock = runtime_lock
        self._instance_lock = instance_lock

    def _release_live_locks(self) -> None:
        if self._instance_lock:
            self._instance_lock.release()
            self._instance_lock = None
        if self._runtime_lock:
            self._runtime_lock.release()
            self._runtime_lock = None

    def _build_live_lock_metadata(self) -> Dict[str, Any]:
        assert self.broker is not None
        broker = self.broker
        broker_type = broker.__class__.__name__
        account_identity, account_parts = self._resolve_account_identity(broker)
        return build_lock_metadata(
            strategy_name=self.config.strategy_name or self.strategy_path.stem,
            strategy_path=str(self.strategy_path.resolve()),
            runtime_dir=str(Path(self.config.runtime_dir).expanduser().resolve()),
            broker_type=broker_type,
            broker_name=self.broker_name or broker_type,
            account_identity=account_identity,
            account_id=account_parts.get("account_id"),
            account_key=account_parts.get("account_key"),
            sub_account_id=account_parts.get("sub_account_id"),
        )

    def _resolve_account_identity(self, broker: BrokerBase) -> Tuple[str, Dict[str, str]]:
        def _text(value: Any) -> str:
            if value is None:
                return ""
            return str(value).strip()

        raw_parts = {
            "account_id": _text(getattr(broker, "account_id", "")),
            "account_key": _text(getattr(broker, "account_key", "")),
            "sub_account_id": _text(getattr(broker, "sub_account_id", "")),
        }
        cfg = getattr(broker, "config", None)
        if cfg:
            raw_parts["account_key"] = raw_parts["account_key"] or _text(
                getattr(cfg, "account_key", None)
            )
            raw_parts["sub_account_id"] = raw_parts["sub_account_id"] or _text(
                getattr(cfg, "sub_account_id", None)
            )
            raw_parts["account_id"] = raw_parts["account_id"] or _text(
                getattr(cfg, "account_id", None)
            )

        parts = {key: value for key, value in raw_parts.items() if value}
        ordered: List[str] = []
        if parts.get("account_key"):
            ordered.append(f"account_key={parts['account_key']}")
        if parts.get("sub_account_id"):
            ordered.append(f"sub_account_id={parts['sub_account_id']}")
        if parts.get("account_id"):
            ordered.append(f"account_id={parts['account_id']}")
        if not ordered:
            ordered.append(f"account_id=unknown:{broker.__class__.__name__}")
        return "|".join(ordered), parts

    def _build_instance_lock_key(self, metadata: Dict[str, Any]) -> str:
        key = "|".join(
            [
                metadata.get("host", ""),
                os.path.normcase(str(self.strategy_path.resolve())),
                metadata.get("broker_type", ""),
                metadata.get("account_identity", ""),
            ]
        )
        digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
        return f"live-instance-{digest}"

    @staticmethod
    def _task_meta_key(
        module: Optional[str],
        func_name: Optional[str],
        schedule_type: Optional[str],
        time_expr: Any,
        weekday: Any,
        monthday: Any,
        reference_security: Optional[str] = None,
        force: Any = True,
    ) -> Tuple[Any, ...]:
        return (
            module or "",
            func_name or "",
            schedule_type or "",
            str(time_expr) if time_expr is not None else "",
            None if weekday is None else int(weekday),
            None if monthday is None else int(monthday),
            reference_security or "",
            bool(force),
        )

    def _dedupe_scheduler_tasks(self) -> None:
        tasks = list(get_tasks())
        if not tasks:
            return
        seen = set()
        unique: List[Any] = []
        for task in tasks:
            module = getattr(task.func, "__module__", None)
            name = getattr(task.func, "__name__", None)
            key = self._task_meta_key(
                module,
                name,
                task.schedule_type.value,
                task.time,
                task.weekday,
                task.monthday,
                getattr(task, "reference_security", None),
                getattr(task, "force", True),
            )
            if key in seen:
                continue
            seen.add(key)
            unique.append(task)
        if len(unique) == len(tasks):
            return
        sync_scheduler._tasks = unique  # type: ignore[attr-defined]

    def _resolve_hook_args(self, func: Callable, extra_args: Tuple[Any, ...]) -> Tuple[Any, ...]:
        base_args: Tuple[Any, ...] = (self.context, *extra_args)
        try:
            sig = inspect.signature(func)
        except (ValueError, TypeError):
            return base_args

        params = list(sig.parameters.values())
        if not params:
            return ()
        if any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in params):
            return base_args

        positional = [
            p
            for p in params
            if p.kind
            in (
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
            )
        ]
        max_args = len(positional)
        if max_args <= 0:
            return ()
        if max_args >= len(base_args):
            return base_args
        return base_args[:max_args]

    async def _call_hook(self, func: Optional[Callable], *extra_args) -> None:
        if not func:
            return
        args = self._resolve_hook_args(func, extra_args)
        if asyncio.iscoroutinefunction(func):
            await func(*args)
        else:
            assert self._loop is not None
            await self._loop.run_in_executor(None, lambda: func(*args))

    async def _call_broker_lifecycle_hook(self, hook_name: str) -> None:
        if not self.broker:
            return
        hook = getattr(self.broker, hook_name, None)
        if not callable(hook):
            return
        try:
            if asyncio.iscoroutinefunction(hook):
                await hook()
            else:
                assert self._loop is not None
                await self._loop.run_in_executor(None, hook)
        except Exception as exc:
            log.warning(f"broker 生命周期钩子 {hook_name} 执行失败: {exc}")

    def _migrate_scheduler_tasks(self) -> None:
        from .scheduler import get_tasks

        tasks = get_tasks()
        if not tasks or not self.async_scheduler:
            return
        for task in tasks:
            strategy = OverlapStrategy.SKIP
            if task.schedule_type.value == "daily":
                self.async_scheduler.run_daily(task.func, task.time, strategy)
            elif task.schedule_type.value == "weekly":
                self.async_scheduler.run_weekly(
                    task.func,
                    task.weekday,
                    task.time,
                    task.reference_security,
                    task.force,
                    strategy,
                )
            elif task.schedule_type.value == "monthly":
                self.async_scheduler.run_monthly(
                    task.func,
                    task.monthday,
                    task.time,
                    task.reference_security,
                    task.force,
                    strategy,
                )

    def _serialize_strategy_capability_requirements(self) -> Optional[Dict[str, Any]]:
        """把当前最终策略能力要求转为可持久化字典。

        Returns:
            Optional[Dict[str, Any]]: 含版本、画像和能力集的字典；未声明时为 None。

        Side Effects:
            无；只读取不可变的内存声明。
        """

        requirements = self.strategy_capability_requirements
        if requirements is None:
            return None
        return {
            "schema_version": requirements.schema_version,
            "profile": requirements.profile.value,
            "required": list(requirements.required),
            "optional": list(requirements.optional),
        }

    def _snapshot_strategy_metadata(self, strategy_hash: Optional[str]) -> None:
        """收集并严格持久化策略元数据快照。

        Args:
            strategy_hash: 当前策略源码哈希；无法计算时可为 None。

        Returns:
            None。写入失败会阻断启动，不允许使用不可恢复的运行态继续执行。

        Raises:
            RuntimeError: 元数据收集或持久化失败时抛出并保留原异常链。
        """

        try:
            metadata = {
                "version": 1,
                "strategy_hash": strategy_hash,
                "settings": self._collect_settings_snapshot(),
                "tasks": self._collect_scheduler_tasks_snapshot(),
            }
            capability_requirements = self._serialize_strategy_capability_requirements()
            if capability_requirements is not None:
                metadata["strategy_capability_requirements"] = capability_requirements
            if self._strategy_start_date:
                metadata["strategy_start_date"] = self._strategy_start_date.isoformat()
            persist_strategy_metadata(metadata)
        except Exception as exc:
            log.error(f"策略元数据快照失败: {exc}", exc_info=True)
            raise RuntimeError("策略元数据快照失败，拒绝启动实盘引擎") from exc

    def _persist_strategy_start_date(self) -> None:
        """把首次实盘交易日严格写入策略元数据。

        Args:
            无。

        Returns:
            None。没有起始日或尚无元数据时不写入。

        Raises:
            RuntimeError: 元数据读取或持久化失败时抛出并保留原异常链。
        """

        if not self._strategy_start_date:
            return
        try:
            metadata = load_strategy_metadata()
            if not metadata or metadata.get("version") != 1:
                return
            if metadata.get("strategy_start_date") == self._strategy_start_date.isoformat():
                return
            metadata = dict(metadata)
            metadata["strategy_start_date"] = self._strategy_start_date.isoformat()
            persist_strategy_metadata(metadata)
        except Exception as exc:
            log.error(f"策略起始日写入失败: {exc}", exc_info=True)
            raise RuntimeError("策略起始日写入失败，拒绝推进交易日") from exc

    def _apply_market_period_override(self) -> None:
        expr = (self.config.scheduler_market_periods or "").strip()
        if not expr:
            return
        try:
            periods = parse_market_periods_string(expr)
            set_option("market_period", [(start, end) for start, end in periods])
            log.info("已应用自定义交易时段: %s", expr)
        except Exception as exc:
            log.warning("环境变量 SCHEDULER_MARKET_PERIODS 解析失败(%s): %s", expr, exc)

    def _collect_settings_snapshot(self) -> Dict[str, Any]:
        snapshot: Dict[str, Any] = {}
        settings = get_settings()
        snapshot["benchmark"] = settings.benchmark
        options = self._serialize_options(settings.options or {})
        if isinstance(options.get("market_period"), (list, tuple)):
            options["market_period"] = self._serialize_market_periods(options["market_period"])
        snapshot["options"] = options
        order_cost_snapshot: Dict[str, Dict[str, Any]] = {}
        order_cost_override_snapshot: Dict[str, Dict[str, Any]] = {}
        for asset, cost in (settings.order_cost or {}).items():
            order_cost_snapshot[str(asset)] = {
                "open_tax": cost.open_tax,
                "close_tax": cost.close_tax,
                "open_commission": cost.open_commission,
                "close_commission": cost.close_commission,
                "min_commission": cost.min_commission,
                "close_today_commission": cost.close_today_commission,
                "commission_type": getattr(cost, "commission_type", "by_money"),
            }
        snapshot["order_cost"] = order_cost_snapshot
        for asset, cost in (getattr(settings, "order_cost_overrides", {}) or {}).items():
            order_cost_override_snapshot[str(asset)] = {
                "open_tax": cost.open_tax,
                "close_tax": cost.close_tax,
                "open_commission": cost.open_commission,
                "close_commission": cost.close_commission,
                "min_commission": cost.min_commission,
                "close_today_commission": cost.close_today_commission,
                "commission_type": getattr(cost, "commission_type", "by_money"),
            }
        if order_cost_override_snapshot:
            snapshot["order_cost_overrides"] = order_cost_override_snapshot
        if settings.slippage:
            payload = {"class": settings.slippage.__class__.__name__}
            if hasattr(settings.slippage, "value"):
                payload["value"] = getattr(settings.slippage, "value", None)
            if hasattr(settings.slippage, "ratio"):
                payload["ratio"] = getattr(settings.slippage, "ratio", None)
            if hasattr(settings.slippage, "steps"):
                payload["steps"] = getattr(settings.slippage, "steps", None)
            if (
                self.config.checkpoint_persistence_enabled
                and self._deserialize_slippage_config(payload) is None
            ):
                raise RuntimeError("严格 checkpoint 模式无法快照不支持的 slippage")
            snapshot["slippage"] = payload
        sl_map = getattr(settings, "slippage_map", {}) or {}
        sl_map_snapshot: Dict[str, Any] = {}
        for key, cfg in sl_map.items():
            payload = self._serialize_slippage_config(cfg)
            if payload is not None:
                if (
                    self.config.checkpoint_persistence_enabled
                    and self._deserialize_slippage_config(payload) is None
                ):
                    raise RuntimeError(f"严格 checkpoint 模式无法快照不支持的 slippage_map: {key}")
                sl_map_snapshot[key] = payload
            elif self.config.checkpoint_persistence_enabled:
                raise RuntimeError(f"严格 checkpoint 模式无法快照不支持的 slippage_map: {key}")
        if sl_map_snapshot:
            snapshot["slippage_map"] = sl_map_snapshot
        return snapshot

    @staticmethod
    def _serialize_options(options: Dict[str, Any]) -> Dict[str, Any]:
        def _normalize(value: Any) -> Any:
            if isinstance(value, (datetime, date, Time)):
                return value.isoformat()
            if isinstance(value, dict):
                return {k: _normalize(v) for k, v in value.items()}
            if isinstance(value, (list, tuple, set)):
                return [_normalize(v) for v in value]
            return value

        return {key: _normalize(value) for key, value in dict(options).items()}

    @staticmethod
    def _parse_date_value(value: Any) -> Optional[date]:
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        if isinstance(value, str):
            try:
                return date.fromisoformat(value)
            except ValueError:
                try:
                    return datetime.fromisoformat(value).date()
                except ValueError:
                    return None
        return None

    @staticmethod
    def _parse_datetime_value(value: Any) -> Optional[datetime]:
        if isinstance(value, datetime):
            return value
        if isinstance(value, str):
            try:
                return datetime.fromisoformat(value)
            except ValueError:
                return None
        return None

    @staticmethod
    def _serialize_slippage_config(config: Any) -> Optional[Dict[str, Any]]:
        if isinstance(config, PriceRelatedSlippage):
            return {"class": "PriceRelatedSlippage", "ratio": float(config.ratio)}
        if isinstance(config, StepRelatedSlippage):
            return {"class": "StepRelatedSlippage", "steps": int(config.steps)}
        if isinstance(config, FixedSlippage):
            return {"class": "FixedSlippage", "value": float(config.value)}
        if hasattr(config, "to_dict"):
            try:
                return {"class": config.__class__.__name__, **config.to_dict()}
            except Exception:
                return None
        return None

    @staticmethod
    def _deserialize_slippage_config(payload: Dict[str, Any]) -> Optional[Any]:
        if not isinstance(payload, dict):
            return None
        cls = payload.get("class")
        try:
            if cls == "PriceRelatedSlippage":
                return PriceRelatedSlippage(payload.get("ratio", 0.0))
            if cls == "StepRelatedSlippage":
                return StepRelatedSlippage(payload.get("steps", 0))
            if cls == "FixedSlippage":
                return FixedSlippage(payload.get("value", 0.0))
        except Exception:
            return None
        return None

    def _collect_scheduler_tasks_snapshot(self) -> List[Dict[str, Any]]:
        """收集可被精确恢复的同步调度任务元数据。

        Args:
            无。

        Returns:
            List[Dict[str, Any]]: 去重后的任务快照，包含周/月任务的完整语义字段。

        Raises:
            RuntimeError: 严格 checkpoint 模式遇到无法定位的 callable 时抛出。
        """

        tasks_meta: List[Dict[str, Any]] = []
        seen = set()
        for task in get_tasks():
            func = task.func
            module = getattr(func, "__module__", None)
            name = getattr(func, "__name__", None)
            if not module or not name:
                if self.config.checkpoint_persistence_enabled:
                    raise RuntimeError("严格 checkpoint 模式无法快照无 module/name 的调度 callable")
                continue
            key = self._task_meta_key(
                module,
                name,
                task.schedule_type.value,
                task.time,
                task.weekday,
                task.monthday,
                getattr(task, "reference_security", None),
                getattr(task, "force", True),
            )
            if key in seen:
                continue
            seen.add(key)
            tasks_meta.append(
                {
                    "module": module,
                    "func": name,
                    "schedule_type": task.schedule_type.value,
                    "time": task.time,
                    "weekday": task.weekday,
                    "monthday": task.monthday,
                    "reference_security": getattr(task, "reference_security", None),
                    "force": getattr(task, "force", True),
                    "enabled": getattr(task, "enabled", True),
                }
            )
        return tasks_meta

    def _restore_strategy_metadata(self, meta: Dict[str, Any]) -> bool:
        if not meta or meta.get("version") != 1:
            return False
        try:
            raw_start_date = meta.get("strategy_start_date")
            if raw_start_date:
                parsed_start_date = self._parse_date_value(raw_start_date)
                if parsed_start_date:
                    self._strategy_start_date = parsed_start_date
                else:
                    if self.config.checkpoint_persistence_enabled:
                        raise ValueError(f"策略起始日格式无效: {raw_start_date}")
                    log.debug(f"策略起始日格式无效: {raw_start_date}")
            raw_requirements = meta.get("strategy_capability_requirements")
            if raw_requirements:
                restored = self._read_static_strategy_capability_requirements(
                    type(
                        "_RestoredCapabilityModule",
                        (),
                        {"STRATEGY_CAPABILITY_REQUIREMENTS": raw_requirements},
                    )
                )
                if restored is not None:
                    current = self.strategy_capability_requirements
                    if current is None:
                        self.strategy_capability_requirements = restored
                    else:
                        if current.profile is not restored.profile:
                            raise ValueError("持久化能力画像与当前静态声明冲突")
                        if current.schema_version != restored.schema_version:
                            raise ValueError("持久化能力版本与当前静态声明冲突")
                        required = set(current.required).union(restored.required)
                        optional = set(current.optional).union(restored.optional)
                        optional.difference_update(required)
                        self.strategy_capability_requirements = StrategyCapabilityRequirements(
                            profile=current.profile,
                            required=tuple(required),
                            optional=tuple(optional),
                            schema_version=current.schema_version,
                        )
            self._apply_settings_snapshot(meta.get("settings") or {})
            self._apply_scheduler_tasks_snapshot(meta.get("tasks") or [])
            return True
        except Exception as exc:
            if self.config.checkpoint_persistence_enabled:
                log.error(f"严格 checkpoint 恢复策略元数据失败: {exc}", exc_info=True)
                raise RuntimeError("严格 checkpoint 模式无法完整恢复策略元数据") from exc
            log.warning(f"恢复策略元数据失败: {exc}")
            return False

    def _apply_settings_snapshot(self, snapshot: Dict[str, Any]) -> None:
        """恢复设置快照，并在严格模式验证恢复结果与输入 1:1 一致。

        Args:
            snapshot: 已通过 live_state 结构校验的 settings 映射。

        Returns:
            None。非严格模式保留原有尽力恢复语义。

        Raises:
            RuntimeError: 严格模式任一设置无法恢复或结果与快照不一致时抛出。
        """

        if not snapshot:
            return
        benchmark = snapshot.get("benchmark")
        if benchmark or (self.config.checkpoint_persistence_enabled and benchmark is not None):
            try:
                set_benchmark(benchmark)
            except Exception as exc:
                if self.config.checkpoint_persistence_enabled:
                    raise RuntimeError("严格 checkpoint 模式恢复 benchmark 失败") from exc
                log.warning(f"恢复 benchmark 失败: {exc}")
        options = snapshot.get("options") or {}
        for key, value in options.items():
            try:
                if key == "market_period" and value:
                    restored_periods = self._deserialize_market_periods(value)
                    if self.config.checkpoint_persistence_enabled and len(restored_periods) != len(
                        value
                    ):
                        raise ValueError("market_period 包含无法恢复的时段")
                    value = restored_periods
                set_option(key, value)
            except Exception as exc:
                if self.config.checkpoint_persistence_enabled:
                    raise RuntimeError(f"严格 checkpoint 模式恢复 option({key}) 失败") from exc
                log.debug(f"恢复 option {key} 失败: {exc}")
        order_costs = snapshot.get("order_cost") or {}
        for asset, payload in order_costs.items():
            try:
                cost = OrderCost(**payload)
                set_order_cost(cost, type=asset)
            except Exception as exc:
                if self.config.checkpoint_persistence_enabled:
                    raise RuntimeError(f"严格 checkpoint 模式恢复 order_cost({asset}) 失败") from exc
                log.debug(f"恢复 order_cost({asset}) 失败: {exc}")
        order_cost_overrides = snapshot.get("order_cost_overrides") or {}
        for asset, payload in order_cost_overrides.items():
            try:
                cost = OrderCost(**payload)
                # asset 形如 type_code
                if "_" in asset:
                    type_prefix, ref_code = asset.split("_", 1)
                    set_order_cost(cost, type=type_prefix, ref=ref_code)
                elif self.config.checkpoint_persistence_enabled:
                    raise ValueError("order_cost_overrides 键缺少 type_ref 结构")
            except Exception as exc:
                if self.config.checkpoint_persistence_enabled:
                    raise RuntimeError(
                        f"严格 checkpoint 模式恢复 order_cost_overrides({asset}) 失败"
                    ) from exc
                log.debug(f"恢复 order_cost_overrides({asset}) 失败: {exc}")
        sl_map = snapshot.get("slippage_map") or {}
        if sl_map:
            try:
                settings = get_settings()
                settings.slippage_map = {}
                for key, payload in sl_map.items():
                    cfg = self._deserialize_slippage_config(payload)
                    if cfg:
                        settings.slippage_map[key] = cfg
                    elif self.config.checkpoint_persistence_enabled:
                        raise ValueError(f"不支持的 slippage_map payload: {key}")
                if settings.slippage is None and "all" in settings.slippage_map:
                    settings.slippage = settings.slippage_map.get("all")
            except Exception as exc:
                if self.config.checkpoint_persistence_enabled:
                    raise RuntimeError("严格 checkpoint 模式恢复 slippage_map 失败") from exc
                log.debug(f"恢复 slippage_map 失败: {exc}")
        slippage = snapshot.get("slippage")
        if slippage:
            cls = slippage.get("class")
            try:
                if cls == "FixedSlippage":
                    set_slippage(FixedSlippage(slippage.get("value", 0.0)))
                elif cls == "PriceRelatedSlippage":
                    set_slippage(PriceRelatedSlippage(slippage.get("ratio", 0.0)))
                elif cls == "StepRelatedSlippage":
                    set_slippage(StepRelatedSlippage(slippage.get("steps", 0)))
                elif self.config.checkpoint_persistence_enabled:
                    raise ValueError(f"不支持的 slippage payload: {cls}")
            except Exception as exc:
                if self.config.checkpoint_persistence_enabled:
                    raise RuntimeError("严格 checkpoint 模式恢复 slippage 失败") from exc
                log.debug(f"恢复 slippage 失败: {exc}")
        if self.config.checkpoint_persistence_enabled:
            restored_snapshot = self._collect_settings_snapshot()
            if restored_snapshot != snapshot:
                raise RuntimeError("严格 checkpoint 模式设置恢复结果与元数据不一致")

    def _apply_scheduler_tasks_snapshot(self, tasks: List[Dict[str, Any]]) -> None:
        """恢复已持久化的调度任务并保留去重语义。

        Args:
            tasks: 经过运行态结构校验的调度任务快照。

        Returns:
            None。非严格模式保持原有警告后继续语义。

        Raises:
            RuntimeError: 严格 checkpoint 模式中清理、解析或注册任务失败时抛出。
        """

        try:
            unschedule_all()
        except Exception as exc:
            if self.config.checkpoint_persistence_enabled:
                raise RuntimeError("严格 checkpoint 模式无法清理旧调度任务") from exc
        if not tasks:
            return
        normalized_tasks: List[Dict[str, Any]] = []
        expected_snapshot: List[Dict[str, Any]] = []
        seen = set()
        for task_meta in tasks:
            key = self._task_meta_key(
                task_meta.get("module"),
                task_meta.get("func"),
                task_meta.get("schedule_type"),
                task_meta.get("time"),
                task_meta.get("weekday"),
                task_meta.get("monthday"),
                task_meta.get("reference_security"),
                task_meta.get("force", True),
            )
            if key in seen:
                if self.config.checkpoint_persistence_enabled:
                    raise RuntimeError(f"严格 checkpoint 模式检测到重复调度任务: {task_meta}")
                continue
            seen.add(key)
            normalized_tasks.append(task_meta)
            expected_snapshot.append(
                {
                    "module": task_meta.get("module"),
                    "func": task_meta.get("func"),
                    "schedule_type": task_meta.get("schedule_type"),
                    "time": task_meta.get("time", "every_bar"),
                    "weekday": task_meta.get("weekday"),
                    "monthday": task_meta.get("monthday"),
                    "reference_security": task_meta.get("reference_security"),
                    "force": task_meta.get("force", True),
                    "enabled": bool(task_meta.get("enabled", True)),
                }
            )

        for task_meta in normalized_tasks:
            func = self._resolve_callable(task_meta.get("module"), task_meta.get("func"))
            if not func:
                if self.config.checkpoint_persistence_enabled:
                    raise RuntimeError(f"严格 checkpoint 模式无法解析调度任务: {task_meta}")
                log.warning(f"无法恢复调度任务: {task_meta}")
                continue
            schedule_type = task_meta.get("schedule_type")
            time_expr = task_meta.get("time", "every_bar")
            enabled = bool(task_meta.get("enabled", True))
            try:
                before_count = len(get_tasks())
                if schedule_type == "daily":
                    run_daily(func, time_expr)
                elif schedule_type == "weekly":
                    run_weekly(
                        func,
                        task_meta.get("weekday"),
                        time_expr,
                        task_meta.get("reference_security"),
                        task_meta.get("force", True),
                    )
                elif schedule_type == "monthly":
                    run_monthly(
                        func,
                        task_meta.get("monthday"),
                        time_expr,
                        task_meta.get("reference_security"),
                        task_meta.get("force", True),
                    )
                else:
                    raise ValueError(f"不支持的调度类型: {schedule_type}")
                current_tasks = get_tasks()
                if len(current_tasks) <= before_count:
                    raise RuntimeError("调度 API 未登记新任务")
                if (
                    self.config.checkpoint_persistence_enabled
                    and len(current_tasks) != before_count + 1
                ):
                    raise RuntimeError("严格 checkpoint 模式调度 API 登记了非单一任务")
                current_task = current_tasks[-1]
                current_task.enabled = bool(enabled)
            except Exception as exc:
                if self.config.checkpoint_persistence_enabled:
                    raise RuntimeError(f"严格 checkpoint 模式恢复调度任务失败: {task_meta}") from exc
                log.warning(f"恢复调度任务失败 {task_meta}: {exc}")
        if self.config.checkpoint_persistence_enabled:
            restored_snapshot = self._collect_scheduler_tasks_snapshot()
            if restored_snapshot != expected_snapshot:
                raise RuntimeError("严格 checkpoint 模式调度任务恢复数量或身份不一致")

    def _resolve_callable(
        self, module_name: Optional[str], func_name: Optional[str]
    ) -> Optional[Callable]:
        if not module_name or not func_name:
            return None
        module = sys.modules.get(module_name)
        if not module:
            try:
                module = importlib.import_module(module_name)
            except Exception:
                return None
        return getattr(module, func_name, None)

    def _compute_strategy_hash(self) -> Optional[str]:
        try:
            data = self.strategy_path.read_bytes()
            return hashlib.md5(data).hexdigest()
        except Exception:
            return None

    def _serialize_market_periods(self, periods: Sequence[Tuple[Time, Time]]) -> List[List[str]]:
        serialized: List[List[str]] = []
        for start, end in periods:
            if isinstance(start, Time) and isinstance(end, Time):
                serialized.append([start.strftime("%H:%M:%S"), end.strftime("%H:%M:%S")])
        return serialized

    def _deserialize_market_periods(self, raw: Sequence[Sequence[Any]]) -> List[Tuple[Time, Time]]:
        periods: List[Tuple[Time, Time]] = []
        for item in raw:
            if not isinstance(item, (list, tuple)) or len(item) != 2:
                continue
            try:
                start = datetime.strptime(str(item[0]), "%H:%M:%S").time()
                end = datetime.strptime(str(item[1]), "%H:%M:%S").time()
                periods.append((start, end))
            except Exception:
                continue
        return periods

    def refresh_account_snapshot(self, force: bool = False) -> None:
        if not self.broker or not self.broker.supports_account_sync():
            return
        now = datetime.now()
        if (
            not force
            and self._last_account_refresh
            and (now - self._last_account_refresh).total_seconds() < 1
        ):
            return
        try:
            snapshot = self.broker.sync_account()
        except Exception as exc:
            log.debug(f"即时账户刷新失败: {exc}")
            return
        if snapshot:
            self._apply_account_snapshot(snapshot)
            self._last_account_refresh = now

    def _apply_account_snapshot(self, snapshot: Dict[str, Any]) -> None:
        """原子地把券商账户快照应用到策略组合。

        Args:
            snapshot: 券商返回的资金与持仓联合快照。

        Returns:
            None。

        Raises:
            TypeError: 持仓列表或数值字段结构非法时抛出。
            ValueError: 数值字段无法转换时抛出。

        Side Effects:
            只有完整快照解析成功后才替换组合资金和持仓；失败时保留上一份组合，
            由上层同步任务记录失败且不得推进刷新时间。
        """

        target = (
            self.portfolio_proxy.backing
            if isinstance(self.context.portfolio, LivePortfolioProxy)
            else self.context.portfolio
        )
        raw_positions = snapshot.get("positions") or []
        if not isinstance(raw_positions, (list, tuple)):
            raise TypeError("账户快照 positions 必须为列表")

        parsed_positions: List[Tuple[str, Position]] = []
        for item in raw_positions:
            if not isinstance(item, Mapping):
                raise TypeError("账户快照持仓行必须为对象")
            security = str(item.get("security") or "").strip()
            if not security:
                continue
            amount = int(item.get("amount", item.get("total_amount", 0)) or 0)
            price = float(item.get("current_price", item.get("price", 0.0)) or 0.0)
            raw_market_value = item.get("market_value")
            market_value = (
                amount * price if raw_market_value in (None, "") else float(raw_market_value)
            )
            parsed_positions.append(
                (
                    security,
                    Position(
                        security=security,
                        total_amount=amount,
                        closeable_amount=int(item.get("closeable_amount", amount) or 0),
                        avg_cost=float(item.get("avg_cost", 0.0) or 0.0),
                        price=price,
                        value=market_value,
                        buy_time=self._parse_datetime_value(
                            item.get("buy_time", item.get("init_time"))
                        ),
                        last_buy_time=self._parse_datetime_value(
                            item.get(
                                "last_buy_time",
                                item.get(
                                    "transact_time",
                                    item.get("buy_time", item.get("init_time")),
                                ),
                            )
                        ),
                    ),
                )
            )

        cash = snapshot.get("available_cash")
        transferable = snapshot.get("transferable_cash")
        locked = snapshot.get("locked_cash")
        if locked is None:
            locked = snapshot.get("frozen_cash")
        total = snapshot.get("total_value")
        parsed_cash = float(cash) if cash is not None else None
        parsed_transferable = float(transferable) if transferable is not None else None
        parsed_locked = float(locked) if locked is not None else None
        parsed_total = float(total) if total is not None else None

        if parsed_cash is not None:
            target.available_cash = parsed_cash
        if parsed_transferable is not None:
            target.transferable_cash = parsed_transferable
        if parsed_locked is not None:
            target.locked_cash = parsed_locked
        if parsed_total is not None:
            target.total_value = parsed_total
        target.positions.clear()
        stock_subportfolio = target.subportfolios.get("stock")
        if stock_subportfolio is not None:
            stock_subportfolio.available_cash = float(getattr(target, "available_cash", 0.0) or 0.0)
            stock_subportfolio.transferable_cash = float(
                getattr(target, "transferable_cash", 0.0) or 0.0
            )
            stock_subportfolio.positions.clear()
        for security, position in parsed_positions:
            target.positions[security] = position
            if stock_subportfolio is not None:
                stock_subportfolio.positions[security] = position
        target.update_value()

        if not self._initial_nav_synced and getattr(target, "total_value", 0) > 0:
            try:
                target.starting_cash = float(target.total_value)
                self._initial_nav_synced = True
            except Exception:
                pass

    def _safe_account_info(self) -> Dict[str, Any]:
        if not self.broker:
            return {}
        try:
            info = self.broker.get_account_info() or {}
            # 如果券商返回的是自定义对象，尽量转成 dict
            if not isinstance(info, dict):
                info = getattr(info, "__dict__", {}) or {}
            if "positions" not in info and hasattr(self.broker, "get_positions"):
                try:
                    positions = self.broker.get_positions()
                    if isinstance(positions, list):
                        info["positions"] = positions
                except Exception as exc:
                    log.debug(f"获取持仓列表失败: {exc}")
            return info
        except Exception as exc:
            log.debug(f"获取账户信息失败: {exc}")
            return {}

    def _log_account_positions(self, summary: Dict[str, Any], limit: int = 8) -> None:
        """
        以 print_portfolio_info 风格输出券商账户概览，避免原始 list 噪音。
        """
        try:
            positions = list(summary.get("positions") or [])
            total_value = self._to_float(summary.get("total_value"))
            cash = self._to_float(summary.get("available_cash"))
            invested = 0.0
            entries: List[Dict[str, Any]] = []
            for item in positions:
                code = item.get("security") or item.get("code")
                if not code:
                    continue
                amount = int(item.get("amount", item.get("total_amount", 0)) or 0)
                if amount <= 0:
                    continue
                closeable = int(item.get("closeable_amount", amount) or amount)
                avg_cost = self._to_float(item.get("avg_cost"))
                price = self._to_float(item.get("current_price", item.get("price")))
                value = self._to_float(item.get("market_value"), default=price * amount)
                if value == 0.0:
                    value = price * amount
                invested += value
                pnl = value - avg_cost * amount
                pnl_pct = ((price / avg_cost - 1.0) * 100.0) if avg_cost > 0 else 0.0
                weight = ((value / total_value) * 100.0) if total_value > 0 else 0.0
                name = (
                    item.get("display_name") or item.get("name") or self._lookup_security_name(code)
                )
                entries.append(
                    {
                        "code": code,
                        "name": name,
                        "amount": amount,
                        "closeable": closeable,
                        "avg_cost": avg_cost,
                        "price": price,
                        "value": value,
                        "pnl": pnl,
                        "pnl_pct": pnl_pct,
                        "weight": weight,
                    }
                )

            position_ratio = (invested / total_value * 100.0) if total_value > 0 else 0.0
            log.info(
                "券商账户概览: 总资产 %s, 可用资金 %s, 仓位 %.2f%%",
                self._format_currency(total_value),
                self._format_currency(cash),
                position_ratio,
            )
            if not entries:
                log.info("当前持仓：无")
                return

            entries.sort(key=lambda x: x["value"], reverse=True)
            entries = entries[:limit]
            headers = ["股票代码", "名称", "持仓", "可用", "成本价", "现价", "市值", "盈亏", "盈亏%", "占比%"]
            rows = [
                [
                    entry["code"],
                    entry["name"],
                    str(entry["amount"]),
                    str(entry["closeable"]),
                    f"{entry['avg_cost']:.3f}",
                    f"{entry['price']:.3f}",
                    f"{entry['value']:,.2f}",
                    f"{entry['pnl']:,.2f}",
                    f"{entry['pnl_pct']:.2f}%",
                    f"{entry['weight']:.2f}%",
                ]
                for entry in entries
            ]
            log.info("\n" + self._render_table(headers, rows))
        except Exception as exc:
            log.debug(f"打印券商持仓失败: {exc}")

    def _lookup_security_name(self, code: str) -> str:
        if not code:
            return ""
        cached = self._security_name_cache.get(code)
        if cached is not None:
            return cached
        name = ""
        try:
            info = get_security_info(code)
            name = getattr(info, "display_name", None) or getattr(info, "name", "") if info else ""
        except Exception:
            name = ""
        self._security_name_cache[code] = name or ""
        return name or ""

    @classmethod
    def _render_table(cls, headers: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
        widths = [cls._display_width(str(h)) for h in headers]
        normalized_rows: List[List[str]] = []
        for row in rows:
            str_row = [str(cell) for cell in row]
            normalized_rows.append(str_row)
            for idx, cell in enumerate(str_row):
                widths[idx] = max(widths[idx], cls._display_width(cell))

        def _border(char: str) -> str:
            return "+" + "+".join(char * (w + 2) for w in widths) + "+"

        def _format_row(values: Sequence[str]) -> str:
            segments = [
                f" {cls._pad_cell(str(value), widths[idx])} " for idx, value in enumerate(values)
            ]
            return "|" + "|".join(segments) + "|"

        lines = [_border("-"), _format_row(headers), _border("-")]
        for row in normalized_rows:
            lines.append(_format_row(row))
        lines.append(_border("-"))
        return "\n".join(lines)

    @staticmethod
    def _maybe_float(value: Any) -> Optional[float]:
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _format_currency(value: float) -> str:
        return f"{value:,.2f}"

    @staticmethod
    def _to_float(value: Any, default: float = 0.0) -> float:
        try:
            return float(value)
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _display_width(text: str) -> int:
        width = 0
        for char in text:
            if unicodedata.combining(char):
                continue
            east_width = unicodedata.east_asian_width(char)
            width += 2 if east_width in ("F", "W") else 1
        return width

    @classmethod
    def _pad_cell(cls, text: str, target_width: int) -> str:
        current = cls._display_width(text)
        padding = max(target_width - current, 0)
        return text + (" " * padding)


class LivePortfolioProxy:
    """
    代理 Portfolio，确保访问现金/持仓时优先刷新券商快照。
    """

    __slots__ = ("_engine", "_backing", "_last_refresh", "_refresh_interval")

    def __init__(self, engine: "LiveEngine", backing: Portfolio):
        object.__setattr__(self, "_engine", engine)
        object.__setattr__(self, "_backing", backing)
        throttle_ms = getattr(engine.config, "portfolio_refresh_throttle_ms", 200)
        object.__setattr__(self, "_refresh_interval", max(float(throttle_ms) / 1000.0, 0.0))
        object.__setattr__(self, "_last_refresh", datetime.min)

    def _refresh_if_needed(self):
        engine = object.__getattribute__(self, "_engine")
        # 高频串行 Tick 回调期间直接读已同步内存视图，避免阻塞行情消费线程。
        if getattr(engine, "_in_serial_tick_callback", False):
            return
        last = object.__getattribute__(self, "_last_refresh")
        now = datetime.now()
        interval = object.__getattribute__(self, "_refresh_interval")
        if interval > 0 and (now - last).total_seconds() < interval:
            return
        engine.refresh_account_snapshot(force=True)
        object.__setattr__(self, "_last_refresh", now)

    @property
    def available_cash(self) -> float:
        self._refresh_if_needed()
        return object.__getattribute__(self, "_backing").available_cash

    @property
    def total_value(self) -> float:
        self._refresh_if_needed()
        return object.__getattribute__(self, "_backing").total_value

    @property
    def positions(self):
        self._refresh_if_needed()
        return object.__getattribute__(self, "_backing").positions

    def __getattr__(self, item):
        if item.startswith("_"):
            raise AttributeError(item)
        self._refresh_if_needed()
        return getattr(object.__getattribute__(self, "_backing"), item)

    def __setattr__(self, key, value):
        if key in LivePortfolioProxy.__slots__:
            object.__setattr__(self, key, value)
        else:
            setattr(object.__getattribute__(self, "_backing"), key, value)

    @property
    def backing(self) -> Portfolio:
        return object.__getattribute__(self, "_backing")


class TradingCalendarGuard:
    """
    控制交易日启动行为：如果今天不是交易日则等待下次检查。
    """

    def __init__(
        self,
        config: LiveConfig,
        *,
        provider_getter: Optional[Callable[[], Any]] = None,
    ):
        self.config = config
        self._provider_getter = provider_getter
        self._next_check: Optional[datetime] = None
        self._confirmed_date: Optional[date] = None
        self._last_diag_log_time: Optional[datetime] = None
        self._diag_log_interval_seconds: int = 300

    async def ensure_trade_day(self, now: datetime) -> bool:
        today = now.date()
        if self._confirmed_date == today:
            return True
        if self._next_check and now < self._next_check:
            return False
        if await self._is_trading_day(today):
            self._confirmed_date = today
            return True
        wait_minutes = max(1, int(self._config_value("calendar_retry_minutes", 1)))
        self._next_check = now + timedelta(minutes=wait_minutes)
        self._log_calendar_diag(
            now=now,
            target=today,
            reason="not_trade_day",
            extra={
                "wait_minutes": wait_minutes,
                "next_check": self._next_check.strftime("%Y-%m-%d %H:%M:%S"),
            },
        )
        log.debug("今日非交易日，下一次检查时间 %s", self._next_check.strftime("%Y-%m-%d %H:%M"))
        return False

    async def _is_trading_day(self, target: date) -> bool:
        query = f"{target}~{target}"
        try:
            provider = self._provider_getter() if callable(self._provider_getter) else None
            if provider is not None and callable(getattr(provider, "get_trade_days", None)):
                days = await asyncio.to_thread(
                    provider.get_trade_days,
                    start_date=str(target),
                    end_date=str(target),
                )
            else:
                from bullet_trade.data.api import get_trade_days

                days = await asyncio.to_thread(get_trade_days, str(target), str(target))
            if hasattr(days, "empty"):
                result = not days.empty
                if not result:
                    self._log_calendar_diag(
                        now=datetime.now(),
                        target=target,
                        reason="empty_dataframe",
                        extra={"query": query},
                    )
                return result
            if days is None:
                self._log_calendar_diag(
                    now=datetime.now(),
                    target=target,
                    reason="days_none",
                    extra={"query": query},
                )
            elif isinstance(days, (list, tuple, set)):
                if not days:
                    self._log_calendar_diag(
                        now=datetime.now(),
                        target=target,
                        reason="days_empty_fallback_to_weekday",
                        extra={"query": query},
                    )
                else:
                    for day in days:
                        try:
                            if pd.to_datetime(day).date() == target:
                                return True
                        except Exception:
                            continue
                    self._log_calendar_diag(
                        now=datetime.now(),
                        target=target,
                        reason="target_not_in_days",
                        extra={"query": query, "sample_days": self._sample_days(days)},
                    )
                    return False
            try:
                iterator = iter(days)
            except TypeError:
                self._log_calendar_diag(
                    now=datetime.now(),
                    target=target,
                    reason="days_not_iterable",
                    extra={"query": query, "days_type": type(days).__name__},
                )
                return False
            has_value = False
            sample_days: List[Any] = []
            for day in iterator:
                has_value = True
                if len(sample_days) < 5:
                    sample_days.append(day)
                try:
                    if pd.to_datetime(day).date() == target:
                        return True
                except Exception:
                    continue
            if has_value:
                self._log_calendar_diag(
                    now=datetime.now(),
                    target=target,
                    reason="target_not_in_iterable",
                    extra={"query": query, "sample_days": self._sample_days(sample_days)},
                )
                return False
        except Exception as exc:
            self._log_calendar_diag(
                now=datetime.now(),
                target=target,
                reason="get_trade_days_exception",
                extra={"query": query, "error": repr(exc)},
            )
        weekend_skip = bool(self._config_value("calendar_skip_weekend", True))
        if weekend_skip and target.weekday() >= 5:
            self._log_calendar_diag(
                now=datetime.now(),
                target=target,
                reason="weekend_skip",
                extra={"weekday": target.weekday()},
            )
            return False
        # 非周末且无法从数据源确认交易日时，严格拒绝盲目执行策略，避免节假日误扣冷静期
        self._log_calendar_diag(
            now=datetime.now(),
            target=target,
            reason="unconfirmed_trading_day_fail_closed",
            extra={"weekday": target.weekday()},
        )
        return False

    @staticmethod
    def _sample_days(days: Any, limit: int = 5) -> str:
        values: List[str] = []
        try:
            for idx, day in enumerate(days):
                if idx >= limit:
                    break
                values.append(str(day))
        except Exception:
            return "unavailable"
        return ",".join(values) if values else "empty"

    def _log_calendar_diag(
        self,
        *,
        now: datetime,
        target: date,
        reason: str,
        extra: Optional[Dict[str, Any]] = None,
    ) -> None:
        if self._last_diag_log_time:
            elapsed = (now - self._last_diag_log_time).total_seconds()
            if elapsed < self._diag_log_interval_seconds:
                return
        self._last_diag_log_time = now
        payload: Dict[str, Any] = {"target": str(target), "reason": reason}
        if extra:
            payload.update(extra)
        log.debug("TradingCalendarGuard 诊断: %s", payload)

    def _config_value(self, name: str, default: Any) -> Any:
        if hasattr(self.config, name):
            value = getattr(self.config, name)
            if value is not None:
                return value
        if isinstance(self.config, dict):
            value = self.config.get(name)
            if value is not None:
                return value
        return default

    def seconds_until_next_check(self, now: datetime) -> float:
        if not self._next_check:
            return 1.0
        return max(0.1, (self._next_check - now).total_seconds())
