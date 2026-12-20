"""
BulletTrade 核心 API 模块

提供聚宽兼容的API接口，用于策略编写
此模块会被 jqdata 兼容层导入，确保策略中的 from jqdata import * 可以正常工作
"""

# 导入全局对象
from .globals import g, log
from .notifications import send_msg, set_message_handler
from .runtime import get_current_engine

# 导入设置函数
from .settings import (
    set_benchmark, set_order_cost, set_commission, set_universe, set_slippage, set_option,
    set_subportfolios, get_subportfolio_configs,
    OrderCost, PerTrade, SubPortfolioConfig,
    FixedSlippage, PriceRelatedSlippage, StepRelatedSlippage
)

# 导入订单函数
from .orders import (
    order, order_value, order_target, order_target_value, cancel_order, cancel_all_orders,
    MarketOrderStyle, LimitOrderStyle
)

# 导入调度函数
from .scheduler import (
    run_daily, run_weekly, run_monthly, unschedule_all
)

# 导入数据模型
from .models import (
    Context, Portfolio, SubPortfolio, Position,
    Trade, Order, OrderStatus, OrderStyle, SecurityUnitData
)

# 导入数据API
from ..data.api import (
    get_price, history, attribute_history, get_bars, get_ticks, get_call_auction,
    get_current_data, get_extras, get_fundamentals, get_fundamentals_continuously,
    get_fundamentals_pit, get_valuation, get_industry_history, get_macro_series,
    get_trade_days, get_trade_day, get_all_securities, get_security_info, get_fund_info,
    get_index_stocks, get_index_weights, get_industry_stocks, get_industry,
    get_concept_stocks, get_concept, get_margincash_stocks, get_marginsec_stocks,
    get_dominant_future, get_future_contracts, get_billboard_list, get_locked_shares,
    get_split_dividend, set_data_provider, get_data_provider
)
from ..data.api import get_current_tick as _data_get_current_tick
from ..research.io import read_file, write_file

# ---- Tick 订阅占位（后续与 QMT 对接完善） ----
from datetime import datetime
from pathlib import Path, PureWindowsPath
from typing import Union, Sequence, Any, Optional, Set, Callable, Dict
import os
import threading
# 订阅注册表（占位）：记录策略声明过的订阅标的
_tick_subscribed: Set[str] = set()
_tick_lock = threading.Lock()
_tick_handler: Optional[Callable[[Any, Dict[str, Any]], None]] = None
_xt_markets: Set[str] = set()  # 'SH'/'SZ'
_remote_tick_ctx = type("RemoteContext", (), {"live_trade": True})()


def _remote_provider():
    try:
        provider = get_data_provider()
    except Exception:
        return None
    if provider and getattr(provider, "name", "").lower() == "qmt-remote":
        return provider
    return None


def _current_live_engine():
    """
    如果当前处于 LiveEngine 环境，则返回引擎实例。
    """
    try:
        engine = get_current_engine()
    except Exception:
        return None
    if engine and getattr(engine, 'is_live', False):
        return engine
    return None


def _current_backtest_engine():
    """
    如果当前处于回测引擎环境且支持 tick 回放订阅，则返回引擎实例。
    """
    try:
        engine = get_current_engine()
    except Exception:
        return None
    if engine is None or getattr(engine, 'is_live', False):
        return None
    if not callable(getattr(engine, 'register_backtest_tick_subscription', None)):
        return None
    return engine


def require_data_capabilities(
    required: Sequence[str] = (),
    optional: Sequence[str] = (),
    profile: Optional[str] = None,
    schema_version: Optional[str] = None,
) -> Any:
    """在策略 ``initialize`` 内声明新增的必需和可选数据能力。

    Args:
        required: 缺失或未就绪时必须停止启动的 capability ID。
        optional: 缺失时仅保留诊断的 capability ID。
        profile: 可选 execution_only、realtime_microstructure_signal 或 research_live。
        schema_version: 可选声明版本，必须与静态声明一致。

    Returns:
        Any: LiveEngine 合并后的不可变 ``StrategyCapabilityRequirements``。

    Raises:
        RuntimeError: 不在 LiveEngine ``initialize`` 阶段或引擎不支持时抛出。
        ValueError: 画像或版本与静态声明冲突时抛出。

    Side Effects:
        只追加内存中的待预检清单，不读数据、不连网且不触发交易。
    """

    engine = _current_live_engine()
    if engine is None:
        raise RuntimeError("require_data_capabilities 只能在 LiveEngine initialize 中使用")
    collector = getattr(engine, "require_data_capabilities", None)
    if not callable(collector):
        raise RuntimeError("当前 LiveEngine 不支持策略能力声明")
    return collector(
        required=required,
        optional=optional,
        profile=profile,
        schema_version=schema_version,
    )


def subscribe(security: Union[str, Sequence[str]], frequency: str) -> None:
    """
    订阅标的的 tick 事件。

    - LiveEngine 运行时：直接委托引擎记录订阅并由券商/xtdata 推送 handle_tick；
    - 非 live 环境：回退到本地 xtdata 订阅，占位提供最小能力。
    """
    if frequency != 'tick':
        raise ValueError("subscribe 仅支持 frequency='tick'")
    symbols = [security] if isinstance(security, str) else list(security)
    markets: Set[str] = set()
    norm_syms: Set[str] = set()
    for s in symbols:
        s = str(s).strip()
        if s in ("SH", "SZ"):
            markets.add(s)
        else:
            norm_syms.add(s)

    # 类型与数量限制
    _validate_subscriptions(norm_syms)

    engine = _current_live_engine()
    if engine:
        engine.register_tick_subscription(norm_syms, markets)
        return

    backtest_engine = _current_backtest_engine()
    if backtest_engine is not None:
        for symbol in norm_syms:
            backtest_engine.register_backtest_tick_subscription(symbol)
        if markets:
            log.debug(f"tick 回测忽略市场级订阅代码: {sorted(markets)}")
        return

    provider = _remote_provider()
    if provider:
        _auto_bind_handle_tick()
        provider.set_tick_callback(_forward_remote_tick, _remote_tick_ctx)
        provider.subscribe_ticks(list(norm_syms))
        return

    with _tick_lock:
        _tick_subscribed.update(norm_syms)
        _xt_markets.update(markets)

    # 自动绑定策略的 handle_tick（若未显式注册）
    _auto_bind_handle_tick()

    # 尝试接入 xtdata 订阅（若环境可用）；失败不抛错
    try:
        from xtquant import xtdata  # type: ignore
        # 订阅市场全量
        if markets:
            try:
                xtdata.subscribe_whole_quote(list(markets), callback=_on_xt_tick)  # type: ignore
                log.info(f"订阅全市场: {list(markets)}")
            except Exception:
                pass
        # 订阅指定标的（QMT 代码需要映射）
        mapped = [_to_qmt_code(s) for s in norm_syms]
        if mapped:
            try:
                if hasattr(xtdata, 'subscribe_quote'):
                    xtdata.subscribe_quote(mapped, callback=_on_xt_tick)  # type: ignore
                else:
                    xtdata.subscribe_whole_quote(mapped, callback=_on_xt_tick)  # type: ignore
                log.info(f"订阅标的: {mapped}")
            except Exception:
                pass
    except Exception:
        pass
    return None


def unsubscribe(security: Union[str, Sequence[str]], frequency: str) -> None:
    """
    取消订阅标的 tick 事件（占位）。
    """
    if frequency != 'tick':
        raise ValueError("unsubscribe 仅支持 frequency='tick'")
    symbols = [security] if isinstance(security, str) else list(security)
    markets: Set[str] = set()
    norm_syms: Set[str] = set()
    for s in symbols:
        s = str(s).strip()
        if s in ("SH", "SZ"):
            markets.add(s)
        else:
            norm_syms.add(s)

    engine = _current_live_engine()
    if engine:
        engine.unregister_tick_subscription(norm_syms, markets)
        return

    backtest_engine = _current_backtest_engine()
    if backtest_engine is not None:
        for symbol in norm_syms:
            backtest_engine.unregister_backtest_tick_subscription(symbol)
        return

    with _tick_lock:
        for s in norm_syms:
            _tick_subscribed.discard(str(s))
        for m in markets:
            _xt_markets.discard(m)

    try:
        from xtquant import xtdata  # type: ignore
        # 市场退订
        if markets:
            try:
                if hasattr(xtdata, 'unsubscribe_whole_quote'):
                    xtdata.unsubscribe_whole_quote(list(markets))  # type: ignore
                    log.info(f"退订全市场: {list(markets)}")
            except Exception:
                pass
        # 标的退订
        mapped = [_to_qmt_code(s) for s in norm_syms]
        if mapped:
            try:
                if hasattr(xtdata, 'unsubscribe_quote'):
                    xtdata.unsubscribe_quote(mapped)  # type: ignore
                    log.info(f"退订标的: {mapped}")
            except Exception:
                pass
    except Exception:
        pass
    return None


def unsubscribe_all() -> None:
    """取消所有 tick 订阅。"""
    engine = _current_live_engine()
    if engine:
        engine.unsubscribe_all_ticks()
        return

    backtest_engine = _current_backtest_engine()
    if backtest_engine is not None:
        backtest_engine.clear_backtest_tick_subscriptions()
        return

    with _tick_lock:
        _tick_subscribed.clear()
        _xt_markets.clear()
    try:
        from xtquant import xtdata  # type: ignore
        if hasattr(xtdata, 'unsubscribe_all'):
            xtdata.unsubscribe_all()  # type: ignore
        else:
            # 退订市场
            if hasattr(xtdata, 'unsubscribe_whole_quote'):
                xtdata.unsubscribe_whole_quote(["SH", "SZ"])  # type: ignore
            # 退订标的（无法列举已订标的则忽略）
        log.info("退订全部 tick 订阅")
    except Exception:
        pass
    return None


def get_current_tick(
    security: str,
    dt: Optional[Union[str, datetime]] = None,
    df: bool = False,
) -> Optional[dict]:
    """
    获取最新 tick 快照（聚宽风格）。
    """
    engine = _current_live_engine()
    if engine and hasattr(engine, "get_current_tick_snapshot"):
        return engine.get_current_tick_snapshot(security)  # type: ignore[no-any-return]
    backtest_engine = _current_backtest_engine()
    if backtest_engine is not None and backtest_engine.is_tick_backtest():
        # tick 回放只读回放缓冲：无快照即返回 None，不用分钟线合成、不取实时行情
        return backtest_engine.get_current_tick_snapshot(security)
    return _data_get_current_tick(security, dt=dt, df=df)


def set_tick_handler(handler: Callable[[Any, Dict[str, Any]], None]) -> None:
    """
    注册 tick 事件回调处理函数。
    handler(context, tick): tick 包含 sid/last_price/dt 等字段；context 暂提供最小对象。
    """
    global _tick_handler
    _tick_handler = handler


def _forward_remote_tick(context: Any, tick: Dict[str, Any]) -> None:
    """把 qmt-remote 推送的标准 tick 原样转发给策略回调。

    Args:
        context: 远程数据源注册时绑定的最小策略上下文。
        tick: 已由 ``RemoteQmtProvider`` 规范化的 tick 字典。

    Returns:
        None: 本函数只做同步回调转发，不产生返回值。

    Side Effects:
        已注册处理函数时会同步调用 ``handler(context, tick)``；未注册时静默返回。
    """

    handler = _tick_handler
    if handler is None:
        return
    handler(context, tick)


def _to_qmt_code(code: str) -> str:
    if code.endswith('.XSHE'):
        return code.replace('.XSHE', '.SZ')
    if code.endswith('.XSHG'):
        return code.replace('.XSHG', '.SH')
    return code


def _to_jq_code(code: str) -> str:
    if code.endswith('.SZ') and len(code) >= 3:
        return code[:-3] + '.XSHE'
    if code.endswith('.SH') and len(code) >= 3:
        return code[:-3] + '.XSHG'
    return code


def _on_xt_tick(data: Any) -> None:
    """
    xtdata 订阅的回调兼容层：将原始 tick 转为聚宽风格并分发给注册的 handler。
    """
    handler = _tick_handler
    if handler is None:
        return
    # xtdata 可能传入 dict（code->tick 或 code->list[tick]）或对象列表
    try:
        items = []
        if isinstance(data, dict):
            for k, v in data.items():
                if isinstance(v, (list, tuple)) and v:
                    for entry in v:
                        items.append((k, entry))
                else:
                    items.append((k, v))
        elif isinstance(data, (list, tuple)):
            for v in data:
                code = getattr(v, 'stock_code', None) or getattr(v, 'code', None) or getattr(v, 'InstrumentID', None)
                items.append((code, v))
    except Exception:
        items = []

    def _pick(src: Any, keys) -> Any:
        for key in keys:
            if isinstance(src, dict) and key in src:
                val = src.get(key)
            else:
                val = getattr(src, key, None) if hasattr(src, key) else None
            if val not in (None, ""):
                return val
        return None

    for code, t in items:
        try:
            jq_code = _to_jq_code(str(code)) if code else None
            last_price = _pick(t, ['lastPrice', 'last_price', 'price', 'latestPrice', 'newPrice', 'last'])
            ts = _pick(t, ['time', 'datetime', 'data_time', 'update_time'])
            tick = {
                'sid': jq_code,
                'symbol': code,
                'last_price': last_price,
                'dt': ts,
            }
            # 盘口/行情补充字段（尽量兼容 xtdata）
            mappings = {
                'bid1': ['bidPrice1', 'bidprice1', 'bid1', 'buyPrice1', 'buyprice1'],
                'ask1': ['askPrice1', 'askprice1', 'ask1', 'sellPrice1', 'sellprice1'],
                'bid1_volume': ['bidVolume1', 'bidvolume1', 'bid1_volume', 'buyVolume1', 'buyvolume1'],
                'ask1_volume': ['askVolume1', 'askvolume1', 'ask1_volume', 'sellVolume1', 'sellvolume1'],
                'last_close': ['preClose', 'lastClose', 'pre_close'],
                'open': ['open', 'openPrice', 'open_price'],
                'high': ['high', 'highPrice', 'high_price'],
                'low': ['low', 'lowPrice', 'low_price'],
                'volume': ['volume', 'vol'],
                'amount': ['amount', 'money', 'turnover', 'value'],
                'limit_up': ['limitUp', 'highLimit', 'limit_up'],
                'limit_down': ['limitDown', 'lowLimit', 'limit_down'],
            }
            for field, keys in mappings.items():
                val = _pick(t, keys)
                if val is not None:
                    tick[field] = val
            # 构造最小 context（后续接入真实 live context）
            class _Ctx:
                live_trade = True
            handler(_Ctx(), tick)  # type: ignore
        except Exception:
            continue


def _is_sim_mode() -> bool:
    """粗略判断是否为模拟交易模式（用于订阅数量限制）。
    - 环境 DEFAULT_BROKER=simulator 视为模拟；
    - live(g.live_trade=True) 视为非模拟；
    - 回测（存在 _current_context）不限制。
    """
    try:
        from bullet_trade.utils.env_loader import get_broker_config  # type: ignore
        from bullet_trade.data.api import _current_context  # type: ignore
        if _current_context is not None:
            return False
        # 尝试读取全局 g.live_trade
        try:
            from bullet_trade.core.globals import g  # type: ignore
            if bool(getattr(g, 'live_trade', False)):
                return False
        except Exception:
            pass
        default_broker = (get_broker_config() or {}).get('default', 'simulator')
        return str(default_broker).lower() == 'simulator'
    except Exception:
        return False


def _validate_subscriptions(symbols: Set[str]) -> None:
    """订阅前校验：类型与数量限制。
    - 禁止订阅主力合约/期货指数合约（如 RB9999.XSGE、IF00.CFFEX 等）
    - 模拟交易模式下单策略最多 100 个订阅（回测不限）
    """
    # 主力/连续/指数期货检测（启发式）
    def _is_forbidden(sym: str) -> bool:
        try:
            if '.' not in sym:
                return False
            code, exch = sym.split('.', 1)
            exch = exch.upper()
            # 期货交易所后缀
            is_fut_exch = any(exch.endswith(suf) for suf in ('XSGE', 'CFFEX', 'CCFX', 'DCE', 'CZCE', 'XINE', 'XSHF'))
            if not is_fut_exch:
                return False
            # 主力/连续合约：尾数 8888/9999/88/99
            digits = ''.join(ch for ch in code if ch.isdigit())
            if digits in ('8888', '9999', '88', '99', '0000', '00'):
                return True
            # 期指指数合约：例如 IF00/IC00/IH00（00 或 0000）
            letters = ''.join(ch for ch in code if ch.isalpha()).upper()
            if letters in ('IF', 'IH', 'IC') and digits in ('00', '0000'):
                return True
        except Exception:
            return False
        return False

    forb = [s for s in symbols if _is_forbidden(s)]
    if forb:
        raise ValueError(f"禁止订阅主力/期指指数合约: {', '.join(forb)}")

    # 模拟交易订阅上限
    if _is_sim_mode():
        with _tick_lock:
            total_after = len(_tick_subscribed.union(symbols))
        limit = 100
        if total_after > limit:
            raise ValueError(f"模拟交易单策略最多订阅 {limit} 个标的，当前将达到 {total_after}")


def _auto_bind_handle_tick() -> None:
    """尝试自动绑定策略中的 handle_tick(context, tick)。"""
    global _tick_handler
    if _tick_handler is not None:
        return
    try:
        import sys
        mod = sys.modules.get('__main__')
        func = getattr(mod, 'handle_tick', None)
        if callable(func):
            set_tick_handler(func)  # type: ignore[arg-type]
    except Exception:
        return


def get_orders(
    order_id: Optional[str] = None,
    security: Optional[str] = None,
    status: Optional[object] = None,
    from_broker: bool = False,
    strict: bool = False,
) -> Dict[str, Order]:
    """查询当日订单快照（聚宽风格）。

    Args:
        order_id: 可选订单号。
        security: 可选证券代码。
        status: 可选订单状态。
        from_broker: 是否要求柜台原始范围。
        strict: 为 True 时传播查询异常，适合下单后的资金安全收口。

    Returns:
        Dict[str, Order]: 订单号到订单快照的映射。

    Raises:
        Exception: strict=True 时传播 Engine 或券商查询异常。
    """
    engine = get_current_engine()
    if not engine:
        return {}
    getter = getattr(engine, "get_orders", None)
    if not callable(getter):
        if strict:
            raise RuntimeError("BROKER_ORDER_QUERY_UNAVAILABLE")
        return {}
    try:
        return (
            getter(
                order_id=order_id,
                security=security,
                status=status,
                from_broker=from_broker,
                strict=strict,
            )
            or {}
        )
    except TypeError:
        if strict:
            raise
        return getter(
            order_id=order_id,
            security=security,
            status=status,
            from_broker=from_broker,
        ) or {}
    except Exception:
        if strict:
            raise
        return {}


def get_open_orders() -> Dict[str, Order]:
    """
    查询当日未完成订单快照（聚宽风格）。
    """
    engine = get_current_engine()
    if not engine:
        return {}
    getter = getattr(engine, "get_open_orders", None)
    if callable(getter):
        try:
            return getter() or {}
        except Exception:
            return {}
    orders = get_orders()
    if not orders:
        return {}
    open_states = {
        OrderStatus.new.value,
        "submitted",
        OrderStatus.open.value,
        OrderStatus.filling.value,
        OrderStatus.canceling.value,
    }
    def _status_value(val: object) -> str:
        if isinstance(val, OrderStatus):
            return val.value
        return str(val)
    return {oid: order for oid, order in orders.items() if _status_value(order.status) in open_states}


def get_trades(
    order_id: Optional[str] = None,
    security: Optional[str] = None,
    strict: bool = False,
) -> Dict[str, Trade]:
    """查询当日成交快照（聚宽风格）。

    Args:
        order_id: 可选订单号。
        security: 可选证券代码。
        strict: 为 True 时传播查询异常，适合已提交订单的终态收口。

    Returns:
        Dict[str, Trade]: 成交号到成交快照的映射。

    Raises:
        Exception: strict=True 时传播 Engine 或券商查询异常。
    """
    engine = get_current_engine()
    if not engine:
        return {}
    getter = getattr(engine, "get_trades", None)
    if not callable(getter):
        if strict:
            raise RuntimeError("BROKER_TRADE_QUERY_UNAVAILABLE")
        return {}
    try:
        return getter(order_id=order_id, security=security, strict=strict) or {}
    except TypeError:
        if strict:
            raise
        return getter(order_id=order_id, security=security) or {}
    except Exception:
        if strict:
            raise
        return {}

def get_asset_dir() -> Optional[Path]:
    """获取策略模型与资源文件的根目录。

    查找优先级：
    1. 环境变量 ``BT_ASSET_DIR``；
    2. 环境变量 ``BT_MODEL_DIR``；
    3. 当前运行策略文件同目录下的 ``assets/`` 子目录（仅当该目录存在时）；
    4. 以上均不可用时返回 ``None``。

    Returns:
        Optional[Path]: 规范化后的绝对目录路径；未配置且无同目录 ``assets/`` 时返回 None。
    """
    for env_key in ("BT_ASSET_DIR", "BT_MODEL_DIR"):
        raw = os.environ.get(env_key, "").strip()
        if raw:
            return Path(raw).expanduser().resolve()

    strategy_file: Optional[Union[str, Path]] = None
    try:
        engine = get_current_engine()
    except Exception:
        engine = None
    if engine is not None:
        strategy_file = getattr(engine, "strategy_file", None) or getattr(
            engine, "strategy_path", None
        )
    if strategy_file:
        candidate = Path(strategy_file).expanduser().resolve().parent / "assets"
        if candidate.is_dir():
            return candidate.resolve()
    return None


def resolve_asset_path(relative_path: Union[str, Path]) -> Path:
    """基于策略资源目录解析并返回目标资源文件的规范绝对路径。

    严格禁止传入绝对路径、盘符路径或包含 ``..`` 的路径逃逸，并在软链接解析后
    再次校验目标路径位于资源根目录之内。

    Args:
        relative_path: 相对资源根目录的文件或子目录路径。

    Returns:
        Path: 已校验存在且位于资源目录边界内的规范绝对路径。

    Raises:
        ValueError: 传入空路径、非法字符、绝对路径或路径逃逸（含 ``..`` 或越界软链接）时抛出。
        FileNotFoundError: 未配置资源目录、资源根目录不存在或目标资源不存在时抛出。
    """
    if relative_path is None:
        raise ValueError("resolve_asset_path 要求传入非空相对路径")
    raw_text = str(relative_path).strip()
    if not raw_text:
        raise ValueError("resolve_asset_path 要求传入非空相对路径")
    if "\x00" in raw_text:
        raise ValueError("resolve_asset_path 路径包含非法空字符")

    rel = Path(raw_text)
    if (
        rel.is_absolute()
        or raw_text.startswith(("/", "\\"))
        or bool(rel.drive)
        or PureWindowsPath(raw_text).is_absolute()
    ):
        raise ValueError(f"resolve_asset_path 禁止传入绝对路径: {relative_path!r}")

    normalized_parts = [p for p in raw_text.replace("\\", "/").split("/") if p]
    if any(part == ".." for part in normalized_parts) or ".." in rel.parts:
        raise ValueError(f"resolve_asset_path 禁止包含 '..' 路径逃逸: {relative_path!r}")

    base_dir = get_asset_dir()
    if base_dir is None:
        raise FileNotFoundError(
            "未配置策略资源目录：请设置环境变量 BT_ASSET_DIR / BT_MODEL_DIR，"
            "或在策略文件同目录下创建 assets/ 子目录"
        )
    resolved_base = base_dir.resolve()
    if not resolved_base.exists() or not resolved_base.is_dir():
        raise FileNotFoundError(f"策略资源根目录不存在或不是目录: {resolved_base}")

    target = (resolved_base / Path(*normalized_parts)).resolve()
    try:
        target.relative_to(resolved_base)
    except ValueError as exc:
        raise ValueError(f"目标路径超出策略资源目录边界: {relative_path!r}") from exc

    if not target.exists():
        raise FileNotFoundError(
            f"策略资源文件不存在: {target}（资源根目录: {resolved_base}）"
        )
    return target


# 导出所有API
__all__ = [
    # 全局对象
    'g', 'log', 'send_msg', 'set_message_handler',
    
    # 设置函数
    'set_benchmark', 'set_order_cost', 'set_commission', 'set_universe', 'set_slippage', 'set_option',
    'set_subportfolios', 'get_subportfolio_configs',
    'OrderCost', 'PerTrade', 'SubPortfolioConfig',
    'FixedSlippage', 'PriceRelatedSlippage', 'StepRelatedSlippage',
    
    # 订单函数
    'order', 'order_value', 'order_target', 'order_target_value', 'cancel_order', 'cancel_all_orders',
    'get_open_orders', 'get_orders', 'get_trades',
    'MarketOrderStyle', 'LimitOrderStyle',
    
    # 调度函数
    'run_daily', 'run_weekly', 'run_monthly', 'unschedule_all',
    
    # 数据模型
    'Context', 'Portfolio', 'SubPortfolio', 'Position',
    'Trade', 'Order', 'OrderStatus', 'OrderStyle', 'SecurityUnitData',
    
    # 数据API
    'get_price', 'history', 'attribute_history', 'get_bars', 'get_ticks', 'get_current_tick',
    'get_call_auction', 'get_valuation', 'get_fundamentals_pit', 'get_industry_history',
    'get_macro_series',
    'get_current_data', 'get_extras', 'get_fundamentals', 'get_fundamentals_continuously',
    'get_trade_days', 'get_trade_day', 'get_all_securities', 'get_security_info', 'get_fund_info',
    'get_index_stocks', 'get_index_weights',
    'get_industry_stocks', 'get_industry', 'get_concept_stocks', 'get_concept',
    'get_margincash_stocks', 'get_marginsec_stocks',
    'get_dominant_future', 'get_future_contracts',
    'get_billboard_list', 'get_locked_shares',
    'get_split_dividend',
    'set_data_provider', 'get_data_provider',
    'read_file', 'write_file',
    # 策略模型/资源目录 API
    'get_asset_dir', 'resolve_asset_path',
    # Live 能力声明
    'require_data_capabilities',
    # Tick 订阅占位
    'subscribe', 'unsubscribe', 'unsubscribe_all',
]
