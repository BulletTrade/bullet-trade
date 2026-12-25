"""
作者: BruceLee
文件职责:
    为 LiveEngine 提供生产级高频 Tick 实盘运行时底座，以纯 opt-in 独立模块方式实现：
    1. LiveTick 标准化实盘 Tick 载体与零 pandas 轻量规范化；
    2. SerialTickDispatcher：有界队列 + 专属单消费者同步线程的严格串行 Tick 调度、
       延迟指标统计、断流/溢出/resync_required 自动退订重连及无死锁优雅退出；
    3. LiveTickOrderManager：独立于行情消费线程的实盘订单执行与 tick_cancel_at
       发送前过期作废、在途到期自动撤单、终态跟踪及未知提交迟到认领协同；
    4. BrokerLedgerSnapshot：面向高频 Tick 策略的 Broker/账本权威状态恢复视图。

主要输入:
    - 推送型行情源回调产生的原始 Tick 载荷与状态事件；
    - LiveEngine 下单/撤单请求、BrokerBase 异步接口与订单扩展字段（如 tick_cancel_at）。

主要输出:
    - 标准化 LiveTick 帧、运行时延迟/堆积/重连指标快照；
    - 经由 BrokerBase 执行并跟踪至终态的 Order/Trade 状态与 BrokerLedgerSnapshot。

上下游关系:
    上游由 bullet_trade.core.live_engine 在显式启用 tick_dispatch_mode="serial"
    或 recovery_mode="broker_ledger" 时挂载；下游调用标准 DataProvider/推送行情源
    与 BrokerBase 接口，不改变默认分钟/日线实盘策略的任何既有行为。

配置约定:
    - 全部能力均为显式 opt-in，不读取或依赖私有路径与外部业务数据库；
    - 行情源时间统一保留 source_time_ms（UTC Unix 毫秒）与本地接收单调时钟；
    - tick_cancel_at 解析口径与 BacktestEngine._tick_cancel_reason 保持一致。
"""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone, tzinfo
import inspect
import math
import queue
import threading
import time
from typing import Any, Callable, Deque, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

from .globals import log
from .models import Order, OrderStatus, Trade
from ..data.tick_replay import TickSnapshot, is_confirmed_tick_pause

def _resolve_shanghai_tz() -> tzinfo:
    """获取北京时区对象；在缺少 tzdata 的 Windows 环境下安全回退固定 UTC+08:00。

    Returns:
        tzinfo: 北京时间时区对象。
    """

    try:
        return ZoneInfo("Asia/Shanghai")
    except Exception:
        return timezone(timedelta(hours=8))


SHANGHAI_TZ = _resolve_shanghai_tz()
TERMINAL_ORDER_STATUSES = frozenset(
    {
        OrderStatus.filled,
        OrderStatus.canceled,
        OrderStatus.partly_canceled,
        OrderStatus.rejected,
    }
)
_STOP_SENTINEL = object()
_RESYNC_SENTINEL = object()


def epoch_ms_now() -> int:
    """获取当前系统 UTC Unix 毫秒时间戳。

    Returns:
        int: 当前 UTC 毫秒时间戳。
    """

    return time.time_ns() // 1_000_000


def normalize_tick_code(symbol: Any) -> str:
    """将常见交易所后缀规范化为统一证券代码格式。

    Args:
        symbol: 原始证券代码，如 ``510300.SH`` 或 ``510300.XSHG``。

    Returns:
        str: 规范化后的证券代码字符串。
    """

    text = str(symbol or "").strip()
    if not text or "." not in text:
        return text
    code, suffix = text.rsplit(".", 1)
    upper = suffix.upper()
    if upper == "SH":
        return f"{code}.XSHG"
    if upper == "SZ":
        return f"{code}.XSHE"
    if upper == "BJ":
        return f"{code}.BJ"
    return f"{code}.{upper}"


def _safe_float(value: Any, default: float = 0.0) -> float:
    """安全将标量转为有限浮点数，非法或非有限值返回默认值。

    Args:
        value: 待转换值。
        default: 转换失败时的默认值。

    Returns:
        float: 有限浮点数。
    """

    if value is None or isinstance(value, bool):
        return default
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return default
    return parsed if math.isfinite(parsed) else default


def _optional_float(value: Any) -> Optional[float]:
    """安全将标量转为可选有限浮点数，缺失或非法返回 None。

    Args:
        value: 待转换值。

    Returns:
        Optional[float]: 有限浮点数或 None。
    """

    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _safe_int(value: Any) -> Optional[int]:
    """安全将标量转为整数，失败返回 None。

    Args:
        value: 待转换值。

    Returns:
        Optional[int]: 整数值或 None。
    """

    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _dt_to_float_time(dt: datetime) -> float:
    """将 datetime 转为与 TickSnapshot 一致的 YYYYMMDDHHMMSS.frac 浮点时间戳。

    Args:
        dt: 行情时刻。

    Returns:
        float: 编码后的浮点时间戳。
    """

    base = (
        dt.year * 10_000_000_000
        + dt.month * 100_000_000
        + dt.day * 1_000_000
        + dt.hour * 10_000
        + dt.minute * 100
        + dt.second
    )
    return float(base) + (dt.microsecond / 1_000_000.0)


def _ms_to_shanghai_naive(source_time_ms: int) -> datetime:
    """将 UTC Unix 毫秒转为北京时间无时区 datetime，与回测 TickSnapshot 口径一致。

    Args:
        source_time_ms: UTC Unix 毫秒时间戳。

    Returns:
        datetime: 北京时间 naive datetime。
    """

    return datetime.fromtimestamp(source_time_ms / 1000.0, tz=timezone.utc).astimezone(
        SHANGHAI_TZ
    ).replace(tzinfo=None)


def _parse_tick_datetime(
    payload: Mapping[str, Any],
    raw: Mapping[str, Any],
    source_time_ms: Optional[int],
    received_ms: int,
) -> Tuple[datetime, Optional[int], float]:
    """解析实盘 Tick 的北京时间、源毫秒时间戳及浮点排序键。

    Args:
        payload: 顶层行情字典。
        raw: 嵌套原始行情字典（可为空）。
        source_time_ms: 显式源毫秒时间戳（可为 None）。
        received_ms: 本地接收 UTC 毫秒。

    Returns:
        Tuple[datetime, Optional[int], float]: (北京时间 naive datetime, source_time_ms, float_time)。
    """

    if source_time_ms is not None and source_time_ms > 0:
        dt = _ms_to_shanghai_naive(source_time_ms)
        raw_time = _optional_float(payload.get("time"))
        float_time = raw_time if raw_time is not None and raw_time > 1e13 else _dt_to_float_time(dt)
        return dt, source_time_ms, float_time

    dt_candidate = payload.get("datetime") or payload.get("dt") or raw.get("datetime") or raw.get("dt")
    if isinstance(dt_candidate, datetime):
        if dt_candidate.tzinfo is not None:
            src_ms = int(dt_candidate.timestamp() * 1000)
            naive = dt_candidate.astimezone(SHANGHAI_TZ).replace(tzinfo=None)
        else:
            naive = dt_candidate
            src_ms = int(dt_candidate.replace(tzinfo=SHANGHAI_TZ).timestamp() * 1000)
        return naive, src_ms, _dt_to_float_time(naive)

    if isinstance(dt_candidate, str) and dt_candidate.strip():
        try:
            parsed = datetime.fromisoformat(dt_candidate.strip())
            if parsed.tzinfo is not None:
                src_ms = int(parsed.timestamp() * 1000)
                naive = parsed.astimezone(SHANGHAI_TZ).replace(tzinfo=None)
            else:
                naive = parsed
                src_ms = int(parsed.replace(tzinfo=SHANGHAI_TZ).timestamp() * 1000)
            return naive, src_ms, _dt_to_float_time(naive)
        except ValueError:
            pass

    raw_ts = raw.get("time") if raw.get("time") is not None else payload.get("time")
    ts_int = _safe_int(raw_ts)
    if ts_int is not None and ts_int > 1_000_000_000_000:
        dt = _ms_to_shanghai_naive(ts_int)
        return dt, ts_int, _dt_to_float_time(dt)

    fallback_dt = _ms_to_shanghai_naive(received_ms)
    return fallback_dt, None, _dt_to_float_time(fallback_dt)


def _extract_depth_levels(
    direct_levels: Any,
    prices: Any,
    volumes: Any,
    flat_source: Mapping[str, Any],
    prefix: str,
    *,
    raw_volume_multiplier: float = 1.0,
) -> Tuple[Tuple[float, float], ...]:
    """提取最多五档盘口元组 ((price, volume), ...)。

    Args:
        direct_levels: 已结构化的 ``asks`` / ``bids`` 序列。
        prices: 原生档位价格数组（如 ``askPrice`` / ``bidPrice``）。
        volumes: 原生档位挂量数组（如 ``askVol`` / ``bidVol``）。
        flat_source: 含 ``a1_p``/``a1_v`` 等扁平字段的映射。
        prefix: 扁平字段前缀（``"a"`` 或 ``"b"``）。
        raw_volume_multiplier: 原生数组挂量换算为份数的乘数（手转份为 100.0）。

    Returns:
        Tuple[Tuple[float, float], ...]: 规范化的档位元组。
    """

    if isinstance(direct_levels, (list, tuple)) and direct_levels:
        out: List[Tuple[float, float]] = []
        for item in direct_levels[:5]:
            if isinstance(item, (list, tuple)) and len(item) >= 2:
                out.append((_safe_float(item[0]), _safe_float(item[1])))
        if out:
            return tuple(out)

    if isinstance(prices, (list, tuple)) and isinstance(volumes, (list, tuple)):
        count = min(len(prices), len(volumes), 5)
        if count > 0:
            return tuple(
                (_safe_float(prices[i]), _safe_float(volumes[i]) * raw_volume_multiplier)
                for i in range(count)
            )

    flat_levels: List[Tuple[float, float]] = []
    for idx in range(1, 6):
        p_key = f"{prefix}{idx}_p"
        v_key = f"{prefix}{idx}_v"
        if p_key in flat_source or v_key in flat_source:
            flat_levels.append((_safe_float(flat_source.get(p_key)), _safe_float(flat_source.get(v_key))))
        elif idx == 1:
            break
    return tuple(flat_levels)


@dataclass(frozen=True)
class LiveTick:
    """标准化的高频实盘 Tick 对象，兼顾回测 TickSnapshot 口径与实盘扩展元数据。

    Attributes:
        code: 规范化证券代码（如 ``510300.XSHG``）。
        datetime: 北京时间 naive datetime（与 TickSnapshot.datetime 一致）。
        time: 浮点时间戳。
        current: 最新成交价。
        high: 当日最高价。
        low: 当日最低价。
        volume: 当日累计成交量（份/股）。
        money: 当日累计成交额。
        position: 持仓量或扩展状态量。
        a1_p: 卖一价。
        a1_v: 卖一量。
        b1_p: 买一价。
        b1_v: 买一量。
        asks: 卖一至卖五盘口元组。
        bids: 买一至买五盘口元组。
        high_limit: 涨停价。
        low_limit: 跌停价。
        paused: 是否停牌。
        gap_seconds: 与上一帧的时间间隔（秒）。
        source_time_ms: 行情源权威 UTC 毫秒时间戳。
        received_ns: 本地收到推送时的 perf_counter_ns。
        received_ms: 本地收到推送时的 UTC 毫秒时间戳。
        iopv: ETF IOPV 或同类扩展估值（缺失时为 None）。
        extra: 透传的原始扩展字段字典（如 raw、kind、pe 等）。
    """

    code: str
    datetime: datetime
    time: float
    current: float
    high: float = 0.0
    low: float = 0.0
    volume: float = 0.0
    money: float = 0.0
    position: float = 0.0
    a1_p: float = 0.0
    a1_v: float = 0.0
    b1_p: float = 0.0
    b1_v: float = 0.0
    asks: Tuple[Tuple[float, float], ...] = ()
    bids: Tuple[Tuple[float, float], ...] = ()
    high_limit: float = 0.0
    low_limit: float = 0.0
    paused: bool = False
    gap_seconds: float = 0.0
    source_time_ms: Optional[int] = None
    received_ns: int = 0
    received_ms: int = 0
    iopv: Optional[float] = None
    extra: Dict[str, Any] = field(default_factory=dict)

    @property
    def dt(self) -> datetime:
        """返回行情时刻别名，兼容按 dt 访问的策略代码。"""

        return self.datetime

    @property
    def last_price(self) -> float:
        """返回最新价别名，兼容按 last_price 访问的策略代码。"""

        return self.current

    @property
    def sid(self) -> str:
        """返回证券代码别名，兼容按 sid 访问的既有回调。"""

        return self.code

    def as_dict(self) -> Dict[str, Any]:
        """返回包含核心字段与扩展字段的字典视图。

        Returns:
            Dict[str, Any]: 完整 Tick 字典表示。
        """

        data: Dict[str, Any] = {
            "code": self.code,
            "sid": self.code,
            "datetime": self.datetime,
            "dt": self.datetime,
            "time": self.time,
            "current": self.current,
            "last_price": self.current,
            "high": self.high,
            "low": self.low,
            "volume": self.volume,
            "money": self.money,
            "position": self.position,
            "a1_p": self.a1_p,
            "a1_v": self.a1_v,
            "b1_p": self.b1_p,
            "b1_v": self.b1_v,
            "asks": self.asks,
            "bids": self.bids,
            "high_limit": self.high_limit,
            "low_limit": self.low_limit,
            "paused": self.paused,
            "gap_seconds": self.gap_seconds,
            "source_time_ms": self.source_time_ms,
            "received_ns": self.received_ns,
            "received_ms": self.received_ms,
            "iopv": self.iopv,
        }
        if self.extra:
            data["extra"] = dict(self.extra)
            for k, v in self.extra.items():
                data.setdefault(k, v)
        return data

    def get(self, key: str, default: Any = None) -> Any:
        """提供与字典兼容的安全按键读取，便于平滑迁移既有策略。

        Args:
            key: 字段名称。
            default: 缺失时的默认值。

        Returns:
            Any: 对应字段值或默认值。
        """

        if hasattr(self, key):
            return getattr(self, key)
        if key in self.extra:
            return self.extra[key]
        return default

    def __getitem__(self, key: str) -> Any:
        """支持下标访问核心属性或 extra 扩展字段。

        Args:
            key: 字段名称。

        Returns:
            Any: 对应字段值。

        Raises:
            KeyError: 字段不存在时抛出。
        """

        if hasattr(self, key):
            return getattr(self, key)
        if key in self.extra:
            return self.extra[key]
        raise KeyError(key)

    def __contains__(self, key: object) -> bool:
        """支持 ``key in tick`` 判断。

        Args:
            key: 字段名称。

        Returns:
            bool: 存在返回 True。
        """

        return isinstance(key, str) and (hasattr(self, key) or key in self.extra)


def normalize_live_tick(
    payload: Any,
    *,
    received_ns: Optional[int] = None,
    received_ms: Optional[int] = None,
    raw_depth_size_unit: str = "lots",
) -> LiveTick:
    """将推送行情载荷统一转换为 LiveTick，保持与回测 TickSnapshot 一致的字段口径。

    Args:
        payload: 原始 Tick，可为 LiveTick、TickSnapshot 或常见字典载荷。
        received_ns: 本地收到推送时的 perf_counter_ns；缺失时现取。
        received_ms: 本地收到推送时的 UTC 毫秒；缺失时现取。
        raw_depth_size_unit: 原生 ``askVol``/``bidVol`` 挂量单位（``"lots"`` 按 100 份换算，
            ``"shares"`` 按原值透传）。

    Returns:
        LiveTick: 标准化后的高频实盘 Tick 对象。

    Raises:
        TypeError: 载荷既非 Tick 对象也非映射时抛出。
    """

    recv_ns = received_ns if received_ns is not None else time.perf_counter_ns()
    recv_ms = received_ms if received_ms is not None else epoch_ms_now()

    if isinstance(payload, LiveTick):
        if payload.received_ns or payload.received_ms:
            return payload
        return LiveTick(
            code=payload.code,
            datetime=payload.datetime,
            time=payload.time,
            current=payload.current,
            high=payload.high,
            low=payload.low,
            volume=payload.volume,
            money=payload.money,
            position=payload.position,
            a1_p=payload.a1_p,
            a1_v=payload.a1_v,
            b1_p=payload.b1_p,
            b1_v=payload.b1_v,
            asks=payload.asks,
            bids=payload.bids,
            high_limit=payload.high_limit,
            low_limit=payload.low_limit,
            paused=payload.paused,
            gap_seconds=payload.gap_seconds,
            source_time_ms=payload.source_time_ms,
            received_ns=recv_ns,
            received_ms=recv_ms,
            iopv=payload.iopv,
            extra=dict(payload.extra),
        )

    if isinstance(payload, TickSnapshot):
        src_ms = int(payload.datetime.replace(tzinfo=SHANGHAI_TZ).timestamp() * 1000)
        return LiveTick(
            code=normalize_tick_code(payload.code),
            datetime=payload.datetime,
            time=payload.time,
            current=payload.current,
            high=payload.high,
            low=payload.low,
            volume=payload.volume,
            money=payload.money,
            position=payload.position,
            a1_p=payload.a1_p,
            a1_v=payload.a1_v,
            b1_p=payload.b1_p,
            b1_v=payload.b1_v,
            asks=payload.asks,
            bids=payload.bids,
            high_limit=payload.high_limit,
            low_limit=payload.low_limit,
            paused=payload.paused,
            gap_seconds=payload.gap_seconds,
            source_time_ms=src_ms,
            received_ns=recv_ns,
            received_ms=recv_ms,
        )

    if not isinstance(payload, Mapping):
        raise TypeError(f"不支持的实盘 Tick 载荷类型: {type(payload).__name__}")

    raw_obj = payload.get("raw")
    raw: Mapping[str, Any] = raw_obj if isinstance(raw_obj, Mapping) else {}

    raw_symbol = payload.get("code") or payload.get("symbol") or payload.get("sid") or raw.get("code") or ""
    code = normalize_tick_code(raw_symbol)

    src_ms = _safe_int(payload.get("source_time_ms"))
    if src_ms is None:
        src_ms = _safe_int(raw.get("source_time_ms"))
    dt, resolved_src_ms, float_time = _parse_tick_datetime(payload, raw, src_ms, recv_ms)

    current = _safe_float(
        payload.get("current")
        if payload.get("current") is not None
        else (
            payload.get("last_price")
            if payload.get("last_price") is not None
            else (
                raw.get("lastPrice")
                if raw.get("lastPrice") is not None
                else payload.get("lastPrice")
            )
        )
    )
    high = _safe_float(payload.get("high") if payload.get("high") is not None else raw.get("high"))
    low = _safe_float(payload.get("low") if payload.get("low") is not None else raw.get("low"))

    if payload.get("volume") is not None and not raw:
        volume = _safe_float(payload.get("volume"))
    elif raw.get("pvolume") is not None:
        volume = _safe_float(raw.get("pvolume"))
    elif payload.get("pvolume") is not None:
        volume = _safe_float(payload.get("pvolume"))
    elif raw.get("volume") is not None:
        unit_mult = 100.0 if raw_depth_size_unit == "lots" else 1.0
        volume = _safe_float(raw.get("volume")) * unit_mult
    else:
        volume = _safe_float(payload.get("volume"))

    money = _safe_float(
        payload.get("money")
        if payload.get("money") is not None
        else (raw.get("amount") if raw.get("amount") is not None else payload.get("amount"))
    )
    position = _safe_float(
        payload.get("position")
        if payload.get("position") is not None
        else raw.get("openInt", payload.get("openInt"))
    )

    vol_mult = 100.0 if raw_depth_size_unit == "lots" else 1.0
    asks = _extract_depth_levels(
        payload.get("asks"),
        raw.get("askPrice", payload.get("askPrice")),
        raw.get("askVol", payload.get("askVol")),
        payload,
        "a",
        raw_volume_multiplier=vol_mult,
    )
    bids = _extract_depth_levels(
        payload.get("bids"),
        raw.get("bidPrice", payload.get("bidPrice")),
        raw.get("bidVol", payload.get("bidVol")),
        payload,
        "b",
        raw_volume_multiplier=vol_mult,
    )
    a1_p = asks[0][0] if asks else _safe_float(payload.get("a1_p"))
    a1_v = asks[0][1] if asks else _safe_float(payload.get("a1_v"))
    b1_p = bids[0][0] if bids else _safe_float(payload.get("b1_p"))
    b1_v = bids[0][1] if bids else _safe_float(payload.get("b1_v"))

    high_limit = _safe_float(
        payload.get("high_limit")
        if payload.get("high_limit") is not None
        else raw.get("upperLimit", raw.get("high_limit"))
    )
    low_limit = _safe_float(
        payload.get("low_limit")
        if payload.get("low_limit") is not None
        else raw.get("lowerLimit", raw.get("low_limit"))
    )

    if "paused" in payload:
        paused = is_confirmed_tick_pause(payload.get("paused"))
    elif "paused" in raw:
        paused = is_confirmed_tick_pause(raw.get("paused"))
    else:
        paused = is_confirmed_tick_pause(raw.get("openInt", payload.get("openInt")))

    iopv = _optional_float(
        payload.get("iopv")
        if payload.get("iopv") is not None
        else (
            payload.get("IOPV")
            if payload.get("IOPV") is not None
            else (
                raw.get("iopv")
                if raw.get("iopv") is not None
                else (raw.get("pe") if raw.get("pe") is not None else payload.get("pe"))
            )
        )
    )

    extra: Dict[str, Any] = {}
    if raw_symbol:
        extra["symbol"] = str(raw_symbol)
    if isinstance(raw_obj, Mapping):
        extra["raw"] = dict(raw_obj)
    for key in ("kind", "pe", "lastClose", "openInt", "stockStatus"):
        if key in payload:
            extra[key] = payload[key]
        elif key in raw:
            extra[key] = raw[key]
    if isinstance(payload.get("extra"), Mapping):
        for k, v in payload["extra"].items():
            extra.setdefault(k, v)

    return LiveTick(
        code=code,
        datetime=dt,
        time=float_time,
        current=current,
        high=high,
        low=low,
        volume=volume,
        money=money,
        position=position,
        a1_p=a1_p,
        a1_v=a1_v,
        b1_p=b1_p,
        b1_v=b1_v,
        asks=asks,
        bids=bids,
        high_limit=high_limit,
        low_limit=low_limit,
        paused=paused,
        gap_seconds=_safe_float(payload.get("gap_seconds")),
        source_time_ms=resolved_src_ms,
        received_ns=recv_ns,
        received_ms=recv_ms,
        iopv=iopv,
        extra=extra,
    )


def parse_tick_cancel_at(value: Any, reference_dt: datetime) -> Tuple[Optional[datetime], Optional[str]]:
    """解析订单扩展字段中的 tick_cancel_at，并与参考时钟对齐时区语义。

    Args:
        value: ``order.extra["tick_cancel_at"]`` 的原始值，可为 None、datetime 或 ISO 字符串。
        reference_dt: 引擎当前参考时钟。

    Returns:
        Tuple[Optional[datetime], Optional[str]]:
            ``(解析后的 deadline, 错误码)``；无该字段时返回 ``(None, None)``；
            字段非法时返回 ``(None, "invalid_tick_cancel_at")``。
    """

    if value is None:
        return None, None

    cancel_at: Optional[datetime] = None
    if isinstance(value, datetime):
        cancel_at = value
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None, "invalid_tick_cancel_at"
        try:
            cancel_at = datetime.fromisoformat(text)
        except ValueError:
            return None, "invalid_tick_cancel_at"
    else:
        return None, "invalid_tick_cancel_at"

    # 对齐参考时钟的时区语义，避免 naive 与 aware 直接比较触发 TypeError。
    if cancel_at.tzinfo is not None and reference_dt.tzinfo is None:
        cancel_at = cancel_at.astimezone(SHANGHAI_TZ).replace(tzinfo=None)
    elif cancel_at.tzinfo is None and reference_dt.tzinfo is not None:
        cancel_at = cancel_at.replace(tzinfo=reference_dt.tzinfo)
    return cancel_at, None


@dataclass
class TickRuntimeMetrics:
    """串行 Tick 调度器的运行指标快照，用于实时观测队列堆积与处理延迟。"""

    frames_received: int = 0
    frames_processed: int = 0
    dropped_overflow: int = 0
    resync_count: int = 0
    callback_errors: int = 0
    queue_depth: int = 0
    max_queue_depth: int = 0
    last_compute_ms: float = 0.0
    max_compute_ms: float = 0.0
    last_queue_wait_ms: float = 0.0
    max_queue_wait_ms: float = 0.0
    last_source_age_ms: Optional[float] = None
    max_source_age_ms: Optional[float] = None
    _compute_samples: Deque[float] = field(default_factory=lambda: deque(maxlen=1024), repr=False)
    _source_age_samples: Deque[float] = field(default_factory=lambda: deque(maxlen=1024), repr=False)

    @staticmethod
    def _percentiles(samples: Sequence[float]) -> Dict[str, Any]:
        """计算轻量延迟分布摘要（n/p50/p95/p99/max）。

        Args:
            samples: 毫秒样本序列。

        Returns:
            Dict[str, Any]: 统计摘要字典。
        """

        if not samples:
            return {"n": 0}
        ordered = sorted(samples)
        n = len(ordered)
        return {
            "n": n,
            "p50": round(ordered[(n - 1) // 2], 3),
            "p95": round(ordered[(95 * n - 1) // 100], 3),
            "p99": round(ordered[(99 * n - 1) // 100], 3),
            "max": round(ordered[-1], 3),
        }

    def snapshot(self) -> Dict[str, Any]:
        """导出脱敏可序列化的指标字典。

        Returns:
            Dict[str, Any]: 含吞吐、堆积、重连与处理时延分布的字典。
        """

        return {
            "frames_received": self.frames_received,
            "frames_processed": self.frames_processed,
            "dropped_overflow": self.dropped_overflow,
            "resync_count": self.resync_count,
            "callback_errors": self.callback_errors,
            "queue_depth": self.queue_depth,
            "max_queue_depth": self.max_queue_depth,
            "last_compute_ms": round(self.last_compute_ms, 3),
            "max_compute_ms": round(self.max_compute_ms, 3),
            "last_queue_wait_ms": round(self.last_queue_wait_ms, 3),
            "max_queue_wait_ms": round(self.max_queue_wait_ms, 3),
            "last_source_age_ms": (
                round(self.last_source_age_ms, 3) if self.last_source_age_ms is not None else None
            ),
            "max_source_age_ms": (
                round(self.max_source_age_ms, 3) if self.max_source_age_ms is not None else None
            ),
            "compute_ms": self._percentiles(list(self._compute_samples)),
            "source_age_ms": self._percentiles(list(self._source_age_samples)),
        }


class SerialTickDispatcher:
    """有界队列 + 单消费者同步线程的严格串行 Tick 调度器。

    职责:
        1. 行情源线程无等待入队，队满或断流时立即触发 resync_required；
        2. 专属单线程严格按到达序直接调用策略回调，避免每帧跨事件循环切换及重入；
        3. 支持断流自动退订、关闭旧流并延迟重订；
        4. 停止时由调用方直接置位停止信号并释放行情流，绝不与阻塞队列线程互锁。
    """

    def __init__(
        self,
        *,
        on_tick: Callable[[LiveTick], None],
        on_resync: Optional[Callable[[str], None]] = None,
        on_fatal_error: Optional[Callable[[BaseException], None]] = None,
        maxsize: int = 4096,
        reconnect_delay_seconds: float = 5.0,
        raw_depth_size_unit: str = "lots",
        fail_on_tick_error: bool = False,
        thread_name: str = "bt-serial-tick",
    ) -> None:
        """初始化串行 Tick 调度器。

        Args:
            on_tick: 单帧同步处理函数，接收标准化后的 LiveTick。
            on_resync: 触发断流/溢出重订时的回调，接收原因字符串。
            on_fatal_error: 当 ``fail_on_tick_error=True`` 且回调抛异常时的通知钩子。
            maxsize: 有界队列最大容量，必须大于 0。
            reconnect_delay_seconds: 断流重订前的退避等待秒数。
            raw_depth_size_unit: 原生行情盘口挂量单位（``"lots"`` 或 ``"shares"``）。
            fail_on_tick_error: 策略回调异常时是否终止引擎并上抛。
            thread_name: 专属消费线程名。

        Raises:
            ValueError: ``maxsize <= 0`` 时抛出。
        """

        if maxsize <= 0:
            raise ValueError("tick_queue_maxsize 必须大于 0")
        self._on_tick = on_tick
        self._on_resync = on_resync
        self._on_fatal_error = on_fatal_error
        self._maxsize = int(maxsize)
        self._reconnect_delay = max(0.0, float(reconnect_delay_seconds))
        self._raw_depth_size_unit = raw_depth_size_unit
        self._fail_on_tick_error = bool(fail_on_tick_error)
        self._thread_name = thread_name

        self._queue: queue.Queue[Any] = queue.Queue(maxsize=self._maxsize)
        self._stop_event = threading.Event()
        self._resync_event = threading.Event()
        self._state_lock = threading.Lock()
        self._resync_reason: str = ""
        self._thread: Optional[threading.Thread] = None
        self._fatal_error: Optional[BaseException] = None
        self._metrics = TickRuntimeMetrics()
        self._active = False

    @property
    def metrics(self) -> TickRuntimeMetrics:
        """返回运行指标对象。"""

        return self._metrics

    @property
    def fatal_error(self) -> Optional[BaseException]:
        """返回导致调度器停止的致命异常（无则为 None）。"""

        return self._fatal_error

    @property
    def is_running(self) -> bool:
        """返回消费线程是否仍在运行。"""

        thread = self._thread
        return bool(thread is not None and thread.is_alive())

    def start(self) -> None:
        """启动专属单消费者同步线程（幂等）。

        Side Effects:
            创建并启动消费线程。
        """

        with self._state_lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop_event.clear()
            self._resync_event.clear()
            self._resync_reason = ""
            self._fatal_error = None
            self._active = True
            self._thread = threading.Thread(
                target=self._consumer_loop,
                name=self._thread_name,
                daemon=False,
            )
            self._thread.start()

    def enqueue(self, payload: Any) -> bool:
        """由行情源线程调用的无等待入队入口。

        Args:
            payload: 原始 Tick 载荷（dict、TickSnapshot 或 LiveTick）。

        Returns:
            bool: 成功入队返回 True；已停止、待重连或队满丢弃返回 False。

        Side Effects:
            记录接收单调时钟与毫秒时间戳；队满时触发 ``request_resync("queue_overflow")``。
        """

        if self._stop_event.is_set() or self._resync_event.is_set() or not self._active:
            return False
        recv_ns = time.perf_counter_ns()
        recv_ms = epoch_ms_now()
        try:
            self._queue.put_nowait((payload, recv_ns, recv_ms))
        except queue.Full:
            with self._state_lock:
                self._metrics.dropped_overflow += 1
            self.request_resync("queue_overflow")
            return False
        depth = self._queue.qsize()
        with self._state_lock:
            self._metrics.frames_received += 1
            self._metrics.queue_depth = depth
            if depth > self._metrics.max_queue_depth:
                self._metrics.max_queue_depth = depth
        return True

    def on_status(self, info: Any) -> None:
        """接收行情源连接/流状态回调，在断流或要求重同步时触发重订。

        Args:
            info: 行情源状态字典或对象，识别 ``resync_required``、``connected``、``disconnected``。

        Side Effects:
            需要重同步时置位重连事件并唤醒消费线程。
        """

        if self._stop_event.is_set():
            return
        if isinstance(info, Mapping):
            resync = bool(info.get("resync_required")) or bool(info.get("disconnected"))
            if "connected" in info and info.get("connected") is False:
                resync = True
            reason = str(info.get("reason") or info.get("code") or "stream_resync_required")
        else:
            resync = bool(getattr(info, "resync_required", False))
            reason = str(getattr(info, "reason", "stream_resync_required"))
        if resync:
            self.request_resync(reason)

    def request_resync(self, reason: str = "resync_required") -> None:
        """请求立即中止旧流消费并进入重订流程（线程安全、幂等）。

        Args:
            reason: 触发重订的原因标记。

        Side Effects:
            置位 ``_resync_event`` 并向队列投递唤醒哨兵。
        """

        if self._stop_event.is_set():
            return
        with self._state_lock:
            if not self._resync_event.is_set():
                self._resync_reason = reason
                self._resync_event.set()
        self._poke_queue(_RESYNC_SENTINEL)

    def _poke_queue(self, sentinel: Any) -> None:
        """尽力向队列放入唤醒哨兵，绝不阻塞调用线程。

        Args:
            sentinel: ``_STOP_SENTINEL`` 或 ``_RESYNC_SENTINEL``。
        """

        try:
            self._queue.put_nowait(sentinel)
        except queue.Full:
            try:
                self._queue.get_nowait()
            except queue.Empty:
                pass
            try:
                self._queue.put_nowait(sentinel)
            except queue.Full:
                pass

    def _drain_stale_queue(self) -> int:
        """清空旧流尚未消费的队列积压帧。

        Returns:
            int: 丢弃的积压条目数量。
        """

        drained = 0
        while True:
            try:
                self._queue.get_nowait()
                drained += 1
            except queue.Empty:
                break
        with self._state_lock:
            self._metrics.queue_depth = 0
        return drained

    def _consumer_loop(self) -> None:
        """单消费者主循环：严格串行消费 Tick 并在断流时驱动重连。"""

        while not self._stop_event.is_set():
            if self._resync_event.is_set():
                self._handle_resync()
                continue

            try:
                item = self._queue.get(timeout=0.05)
            except queue.Empty:
                continue

            if item is _STOP_SENTINEL or self._stop_event.is_set():
                break
            if item is _RESYNC_SENTINEL or self._resync_event.is_set():
                self._handle_resync()
                continue

            payload, recv_ns, recv_ms = item
            start_ns = time.perf_counter_ns()
            tick: Optional[LiveTick] = None
            try:
                tick = normalize_live_tick(
                    payload,
                    received_ns=recv_ns,
                    received_ms=recv_ms,
                    raw_depth_size_unit=self._raw_depth_size_unit,
                )
                self._on_tick(tick)
            except BaseException as exc:
                with self._state_lock:
                    self._metrics.callback_errors += 1
                log.error(f"串行 Tick 回调执行失败: {exc}", exc_info=True)
                if self._fail_on_tick_error:
                    self._fatal_error = exc
                    self._stop_event.set()
                    if self._on_fatal_error is not None:
                        try:
                            self._on_fatal_error(exc)
                        except Exception:
                            pass
                    break
                continue
            finally:
                end_ns = time.perf_counter_ns()
                compute_ms = (end_ns - start_ns) / 1_000_000.0
                queue_wait_ms = max(0.0, (start_ns - recv_ns) / 1_000_000.0)
                depth = self._queue.qsize()
                src_age_ms: Optional[float] = None
                if tick is not None and tick.source_time_ms:
                    src_age_ms = float(recv_ms - tick.source_time_ms)
                elif isinstance(payload, LiveTick) and payload.source_time_ms:
                    src_age_ms = float(recv_ms - payload.source_time_ms)
                elif isinstance(payload, Mapping):
                    s_ms = _safe_int(payload.get("source_time_ms"))
                    if s_ms:
                        src_age_ms = float(recv_ms - s_ms)
                with self._state_lock:
                    self._metrics.frames_processed += 1
                    self._metrics.queue_depth = depth
                    self._metrics.last_compute_ms = compute_ms
                    if compute_ms > self._metrics.max_compute_ms:
                        self._metrics.max_compute_ms = compute_ms
                    self._metrics.last_queue_wait_ms = queue_wait_ms
                    if queue_wait_ms > self._metrics.max_queue_wait_ms:
                        self._metrics.max_queue_wait_ms = queue_wait_ms
                    self._metrics._compute_samples.append(compute_ms)
                    if src_age_ms is not None:
                        self._metrics.last_source_age_ms = src_age_ms
                        if (
                            self._metrics.max_source_age_ms is None
                            or src_age_ms > self._metrics.max_source_age_ms
                        ):
                            self._metrics.max_source_age_ms = src_age_ms
                        self._metrics._source_age_samples.append(src_age_ms)

    def _handle_resync(self) -> None:
        """在消费线程内完成旧队列清空、重订退避与恢复消费。"""

        with self._state_lock:
            reason = self._resync_reason or "resync_required"
            self._metrics.resync_count += 1
        dropped = self._drain_stale_queue()
        log.warning(
            "串行 Tick 流触发重同步: reason=%s, dropped_stale=%s, reconnect_delay=%.2fs",
            reason,
            dropped,
            self._reconnect_delay,
        )
        if self._stop_event.is_set():
            return
        if self._reconnect_delay > 0:
            if self._stop_event.wait(self._reconnect_delay):
                return
        if self._on_resync is not None and not self._stop_event.is_set():
            try:
                self._on_resync(reason)
            except Exception as exc:
                log.error(f"串行 Tick 流重订失败: {exc}", exc_info=True)
                # 重订失败保持 resync 状态，下一轮退避继续重试，直到恢复或停止。
                return
        self._drain_stale_queue()
        self._resync_event.clear()

    def stop(self, timeout: float = 5.0) -> None:
        """优雅停止消费线程，保证不死锁、不泄漏线程。

        Args:
            timeout: 等待消费线程退出的最大秒数。

        Side Effects:
            置位停止标志、唤醒并等待消费线程退出（若在消费线程自身内部调用，
            仅置位停止标志而不自 join，避免自死锁）。
        """

        self._active = False
        self._stop_event.set()
        self._poke_queue(_STOP_SENTINEL)
        thread = self._thread
        if thread is not None and thread.is_alive():
            if threading.current_thread() is not thread:
                thread.join(timeout=max(0.1, float(timeout)))
        self._drain_stale_queue()


@dataclass
class _TrackedTickOrder:
    """被实盘高频订单管理器跟踪的在途或待确认订单记录。"""

    order: Order
    cancel_at: Optional[datetime] = None
    manual_cancel_requested: bool = False
    cancel_sent: bool = False
    cancel_attempts: int = 0
    cancel_reason: Optional[str] = None
    next_cancel_retry_mono: float = 0.0
    cancel_exhausted_logged: bool = False
    done_event: Optional[asyncio.Event] = None


MAX_CANCEL_RETRY_ATTEMPTS = 10
CANCEL_RETRY_BASE_SECONDS = 0.5
CANCEL_RETRY_MAX_SECONDS = 5.0
CANCEL_ERROR_ESCALATION_ATTEMPTS = 3


class LiveTickOrderManager:
    """独立于 Tick 消费线程的实盘订单执行与 tick_cancel_at 到期撤单管理器。

    职责:
        1. 接收 handle_tick 结束后排空的订单，在事件循环协程中异步执行，不阻塞行情消费；
        2. 发单前检查 tick_cancel_at，已过期或格式非法时直接作废拒绝、不调用 Broker；
        3. 跟踪所有未终态订单（含无 tick_cancel_at 订单与未知态订单）至终态并同步结算，
           对已终态订单立即同步账本，避免高频策略读到陈旧现金与可卖仓位；
        4. 在途单到期或手动撤单时向 Broker 撤单，撤单失败时按指数退避重试并告警升级；
        5. 与 RemoteSubmissionUnknownError / 迟到委托认领完全兼容，绝不对未知单重发或编造撤单。
    """

    def __init__(
        self,
        engine: Any,
        *,
        poll_interval_seconds: float = 0.25,
        max_cancel_attempts: int = MAX_CANCEL_RETRY_ATTEMPTS,
        cancel_retry_base_seconds: float = CANCEL_RETRY_BASE_SECONDS,
        cancel_retry_max_seconds: float = CANCEL_RETRY_MAX_SECONDS,
    ) -> None:
        """绑定宿主 LiveEngine 与跟踪轮询/撤单退避参数。

        Args:
            engine: 宿主 LiveEngine 实例。
            poll_interval_seconds: 在途单状态轮询间隔（秒），下限 0.02 秒。
            max_cancel_attempts: 单笔委托允许的最大撤单重试次数，下限 1 次。
            cancel_retry_base_seconds: 撤单失败首次退避秒数。
            cancel_retry_max_seconds: 撤单失败退避上限秒数。
        """

        self._engine = engine
        self._poll_interval = max(0.02, float(poll_interval_seconds))
        self._max_cancel_attempts = max(1, int(max_cancel_attempts))
        self._cancel_retry_base = max(0.01, float(cancel_retry_base_seconds))
        self._cancel_retry_max = max(self._cancel_retry_base, float(cancel_retry_max_seconds))
        self._lock = threading.RLock()
        self._pending_local: Dict[str, Order] = {}
        self._canceled_before_submit: set[str] = set()
        self._tracked: Dict[str, _TrackedTickOrder] = {}
        self._tasks: set[asyncio.Task[Any]] = set()
        self._stopping = False

    def enqueue_orders(self, orders: Sequence[Order]) -> None:
        """在 Tick 回调完成后将新创建订单非阻塞投递给异步执行通道。

        Args:
            orders: 从全局订单队列排出的待执行订单列表。

        Side Effects:
            向引擎 asyncio 事件循环投递异步执行协程；若在途单已提前过期，直接本地拒单。
        """

        if not orders or self._stopping:
            return
        loop = getattr(self._engine, "_loop", None)
        now = self._engine._now()

        to_submit: List[Tuple[Order, Optional[datetime]]] = []
        for order in orders:
            self._engine._register_order(order)
            raw_cancel_at = (
                order.extra.get("tick_cancel_at") if isinstance(getattr(order, "extra", None), dict) else None
            )
            cancel_at, err = parse_tick_cancel_at(raw_cancel_at, now)
            if err is not None:
                self._reject_pre_submit(order, err, cancel_reason=err)
                continue
            if cancel_at is not None and now >= cancel_at:
                self._reject_pre_submit(order, "tick_cancel_at_expired", cancel_reason="tick_cancel_at")
                continue
            with self._lock:
                if order.order_id in self._canceled_before_submit:
                    self._canceled_before_submit.discard(order.order_id)
                    self._mark_local_canceled(order, "manual_cancel")
                    continue
                self._pending_local[order.order_id] = order
            to_submit.append((order, cancel_at))

        if not to_submit:
            return
        if loop is None or not loop.is_running():
            for order, _ in to_submit:
                with self._lock:
                    self._pending_local.pop(order.order_id, None)
                self._reject_pre_submit(order, "engine_loop_not_running")
            return

        def _schedule() -> None:
            if self._stopping:
                return
            task = loop.create_task(self._submit_batch(to_submit))
            self._track_task(task)

        loop.call_soon_threadsafe(_schedule)

    def request_cancel(self, order_or_id: Any, reason: str = "manual_cancel") -> bool:
        """线程安全地撤销指定订单（支持 Order、本地 order_id 或 broker_order_id）。

        Args:
            order_or_id: Order 实例或订单 ID 字符串。
            reason: 撤单原因标记。

        Returns:
            bool: 本地未提交拦截成功或已向执行通道登记撤单返回 True。

        Side Effects:
            本地尚未发往柜台的订单直接标记 canceled 拦截；已发往柜台的订单异步撤单并跟踪终态；
            未知态提交仅登记待认领后撤单，绝不重发。
        """

        order = self._resolve_order(order_or_id)
        target_id = order.order_id if order is not None else str(order_or_id)

        with self._lock:
            pending = self._pending_local.pop(target_id, None)
            if pending is not None:
                self._canceled_before_submit.add(target_id)
                self._mark_local_canceled(pending, reason)
                return True

        if order is None:
            return False

        if self._is_terminal(order):
            return False

        broker_id = getattr(order, "_broker_order_id", None)
        is_unknown = (
            isinstance(getattr(order, "extra", None), dict)
            and order.extra.get("submission_state") == "unknown"
            and not broker_id
        )

        with self._lock:
            tracked = self._tracked.get(order.order_id)
            if tracked is None:
                tracked = _TrackedTickOrder(
                    order=order,
                    cancel_at=None,
                    manual_cancel_requested=True,
                    cancel_reason=reason,
                )
                self._tracked[order.order_id] = tracked
                need_spawn = True
            else:
                tracked.manual_cancel_requested = True
                if not tracked.cancel_reason:
                    tracked.cancel_reason = reason
                need_spawn = False

        loop = getattr(self._engine, "_loop", None)
        if need_spawn and loop is not None and loop.is_running():
            def _spawn() -> None:
                task = loop.create_task(self._watch_order(tracked))
                self._track_task(task)

            loop.call_soon_threadsafe(_spawn)
        return True if (broker_id or is_unknown or tracked is not None) else False

    def _resolve_order(self, order_or_id: Any) -> Optional[Order]:
        """按 Order 对象、本地 order_id 或 broker_order_id 查找受管订单。

        Args:
            order_or_id: Order 实例或字符串 ID。

        Returns:
            Optional[Order]: 命中的 Order 对象或 None。
        """

        if isinstance(order_or_id, Order):
            return order_or_id
        key = str(order_or_id or "").strip()
        if not key:
            return None
        with self._engine._state_lock:
            found = self._engine._orders.get(key)
            if found is not None:
                return found
            mapped = self._engine._broker_order_index.get(key)
            if mapped:
                return self._engine._orders.get(mapped)
        return None

    def _reject_pre_submit(
        self,
        order: Order,
        reason: str,
        *,
        cancel_reason: Optional[str] = None,
    ) -> None:
        """将未发往 Broker 的订单原地作废拒绝并写入审计字段。

        Args:
            order: 目标订单。
            reason: 拒绝原因码。
            cancel_reason: 可选撤销原因标记（如 ``"tick_cancel_at"``）。
        """

        order.status = OrderStatus.rejected
        extra = getattr(order, "extra", None)
        if not isinstance(extra, dict):
            extra = {}
            order.extra = extra
        extra["reject_reason"] = reason
        extra["broker_called"] = False
        if cancel_reason:
            extra["cancel_reason"] = cancel_reason
        log.info("高频实盘发单前作废拒绝 %s (%s): reason=%s", order.security, order.order_id, reason)

    def _mark_local_canceled(self, order: Order, reason: str) -> None:
        """标记尚未发往 Broker 的本地订单为已撤销。

        Args:
            order: 目标订单。
            reason: 撤单原因码。
        """

        order.status = OrderStatus.canceled
        extra = getattr(order, "extra", None)
        if not isinstance(extra, dict):
            extra = {}
            order.extra = extra
        extra["cancel_reason"] = reason
        extra["broker_called"] = False

    def _is_terminal(self, order: Order) -> bool:
        """判断订单是否已进入终态。

        Args:
            order: 目标订单。

        Returns:
            bool: 属于 filled/canceled/partly_canceled/rejected 时返回 True。
        """

        status = getattr(order, "status", None)
        if isinstance(status, OrderStatus):
            return status in TERMINAL_ORDER_STATUSES
        try:
            coerced = self._engine._coerce_status(status)
            return coerced in TERMINAL_ORDER_STATUSES
        except Exception:
            return False

    def _track_task(self, task: asyncio.Task[Any]) -> None:
        """登记异步协程任务，完成时自动清理引用并记录未捕获异常。

        Args:
            task: 已创建的 asyncio.Task。
        """

        self._tasks.add(task)

        def _done(finished: asyncio.Task[Any]) -> None:
            self._tasks.discard(finished)
            if finished.cancelled():
                return
            exc = finished.exception()
            if exc is not None:
                log.error(f"高频实盘订单异步任务异常: {exc}", exc_info=True)

        task.add_done_callback(_done)

    async def _submit_batch(self, items: List[Tuple[Order, Optional[datetime]]]) -> None:
        """在事件循环中按顺序提交一批高频订单，并在提交后启动跟踪任务。

        Args:
            items: ``(order, cancel_at)`` 列表。
        """

        for order, cancel_at in items:
            with self._lock:
                still_pending = self._pending_local.pop(order.order_id, None)
                if order.order_id in self._canceled_before_submit:
                    self._canceled_before_submit.discard(order.order_id)
                    self._mark_local_canceled(order, "manual_cancel")
                    continue
                if still_pending is None and order.status == OrderStatus.canceled:
                    continue

            # 发单前二次复检是否已过期，防止事件循环排队期间跨过 deadline。
            now = self._engine._now()
            if cancel_at is not None and now >= cancel_at:
                self._reject_pre_submit(order, "tick_cancel_at_expired", cancel_reason="tick_cancel_at")
                continue

            post_sync = bool(getattr(self._engine.config, "tick_post_order_sync_enabled", False))
            submitted_ok = await self._engine._submit_single_live_order(
                order,
                post_sync=post_sync,
            )
            if not submitted_ok:
                continue

            if self._is_terminal(order):
                if not post_sync and not self._stopping:
                    await self._sync_terminal_settlement()
                continue

            with self._lock:
                existing = self._tracked.get(order.order_id)
                if existing is None:
                    tracked = _TrackedTickOrder(order=order, cancel_at=cancel_at)
                    self._tracked[order.order_id] = tracked
                    spawn = True
                else:
                    if cancel_at is not None:
                        existing.cancel_at = cancel_at
                    tracked = existing
                    spawn = False
            if spawn:
                task = asyncio.create_task(self._watch_order(tracked))
                self._track_task(task)

    async def _watch_order(self, tracked: _TrackedTickOrder) -> None:
        """持续监控单笔在途/未知订单：到期或手动撤单（失败指数退避重试）并跟踪至终态后同步账本。

        Args:
            tracked: 受跟踪订单上下文。
        """

        order = tracked.order
        try:
            while not self._stopping:
                if self._is_terminal(order):
                    break

                await self._refresh_single_order_state(order)
                if self._is_terminal(order):
                    break

                now = self._engine._now()
                due_for_cancel = tracked.manual_cancel_requested or (
                    tracked.cancel_at is not None and now >= tracked.cancel_at
                )
                if due_for_cancel:
                    broker_id = getattr(order, "_broker_order_id", None)
                    if not broker_id:
                        # 未知态委托先做认领，绝不重发或捏造撤单号。
                        await self._reconcile_unknown_orders()
                        broker_id = getattr(order, "_broker_order_id", None)
                        if self._is_terminal(order):
                            break
                    if broker_id and not tracked.cancel_sent and not self._is_terminal(order):
                        if tracked.cancel_attempts < self._max_cancel_attempts:
                            mono_now = time.monotonic()
                            if mono_now >= tracked.next_cancel_retry_mono:
                                reason = tracked.cancel_reason or "tick_cancel_at"
                                await self._issue_broker_cancel(tracked, str(broker_id), reason)
                                if not tracked.cancel_sent:
                                    backoff = min(
                                        self._cancel_retry_max,
                                        self._cancel_retry_base
                                        * (2 ** max(0, tracked.cancel_attempts - 1)),
                                    )
                                    tracked.next_cancel_retry_mono = time.monotonic() + backoff
                                await self._refresh_single_order_state(order)
                                if self._is_terminal(order):
                                    break
                        elif not tracked.cancel_exhausted_logged:
                            tracked.cancel_exhausted_logged = True
                            extra = getattr(order, "extra", None)
                            if not isinstance(extra, dict):
                                extra = {}
                                order.extra = extra
                            extra["cancel_retry_exhausted"] = True
                            log.error(
                                "高频实盘撤单重试耗尽，订单仍未终态 %s (local=%s, broker=%s, attempts=%d, status=%s)",
                                order.security,
                                order.order_id,
                                broker_id,
                                tracked.cancel_attempts,
                                getattr(order, "status", None),
                            )

                sleep_seconds = self._poll_interval
                if (
                    due_for_cancel
                    and not tracked.cancel_sent
                    and tracked.cancel_attempts < self._max_cancel_attempts
                    and tracked.next_cancel_retry_mono > 0.0
                ):
                    until_retry = tracked.next_cancel_retry_mono - time.monotonic()
                    sleep_seconds = min(self._poll_interval, max(0.01, until_retry))
                elif (
                    not tracked.cancel_sent
                    and not tracked.manual_cancel_requested
                    and tracked.cancel_at is not None
                ):
                    remaining = (tracked.cancel_at - self._engine._now()).total_seconds()
                    if remaining <= 0:
                        sleep_seconds = 0.01
                    else:
                        sleep_seconds = min(self._poll_interval, remaining)
                await asyncio.sleep(max(0.01, sleep_seconds))
        finally:
            with self._lock:
                self._tracked.pop(order.order_id, None)
            if self._is_terminal(order) and not self._stopping:
                await self._sync_terminal_settlement()

    async def _refresh_single_order_state(self, order: Order) -> None:
        """按柜台订单号刷新单笔订单最新状态与成交数量。

        Args:
            order: 目标订单。
        """

        broker = self._engine.broker
        if not broker:
            return
        broker_id = getattr(order, "_broker_order_id", None)
        if not broker_id:
            await self._reconcile_unknown_orders()
            return

        snap: Optional[Dict[str, Any]] = None
        get_status = getattr(broker, "get_order_status", None)
        if callable(get_status):
            try:
                res = get_status(str(broker_id))
                if inspect.isawaitable(res):
                    res = await res
                if isinstance(res, dict) and res:
                    snap = dict(res)
                    snap.setdefault("order_id", str(broker_id))
            except Exception as exc:
                log.debug(f"高频单笔查单失败 {broker_id}: {exc}")

        if snap:
            self._engine._apply_order_snapshots([snap])
        else:
            snapshots = await asyncio.to_thread(self._engine._sync_orders_from_broker)
            if snapshots:
                self._engine._apply_order_snapshots(snapshots)

    async def _reconcile_unknown_orders(self) -> None:
        """拉取全量委托快照尝试认领提交结果未知的迟到委托。"""

        snapshots = await asyncio.to_thread(
            self._engine._sync_orders_from_broker,
            from_broker=True,
        )
        if snapshots:
            self._engine._apply_order_snapshots(snapshots)

    async def _issue_broker_cancel(
        self,
        tracked: _TrackedTickOrder,
        broker_id: str,
        reason: str,
    ) -> None:
        """向 Broker 发起实际撤单并写入审计字段。

        Args:
            tracked: 受跟踪订单上下文。
            broker_id: 柜台委托号。
            reason: 撤单原因（如 ``"tick_cancel_at"`` 或 ``"manual_cancel"``）。
        """

        broker = self._engine.broker
        if not broker:
            return
        order = tracked.order
        tracked.cancel_attempts += 1
        try:
            res = broker.cancel_order(broker_id)
            if inspect.isawaitable(res):
                res = await res
            if res:
                tracked.cancel_sent = True
            extra = getattr(order, "extra", None)
            if not isinstance(extra, dict):
                extra = {}
                order.extra = extra
            extra["cancel_reason"] = reason
            extra["auto_cancel_requested"] = reason == "tick_cancel_at"
            extra["cancel_attempts"] = tracked.cancel_attempts
            if res and not self._is_terminal(order):
                order.status = OrderStatus.canceling
            if res:
                log.info(
                    "高频实盘已发起撤单 %s (local=%s, broker=%s, reason=%s, attempt=%d, accepted=True)",
                    order.security,
                    order.order_id,
                    broker_id,
                    reason,
                    tracked.cancel_attempts,
                )
            elif tracked.cancel_attempts >= CANCEL_ERROR_ESCALATION_ATTEMPTS:
                log.error(
                    "高频实盘连续撤单未受理 %s (local=%s, broker=%s, reason=%s, attempt=%d)",
                    order.security,
                    order.order_id,
                    broker_id,
                    reason,
                    tracked.cancel_attempts,
                )
            else:
                log.warning(
                    "高频实盘撤单未受理，将退避重试 %s (local=%s, broker=%s, reason=%s, attempt=%d)",
                    order.security,
                    order.order_id,
                    broker_id,
                    reason,
                    tracked.cancel_attempts,
                )
        except Exception as exc:
            extra = getattr(order, "extra", None)
            if not isinstance(extra, dict):
                extra = {}
                order.extra = extra
            extra["cancel_attempts"] = tracked.cancel_attempts
            log_fn = (
                log.error
                if tracked.cancel_attempts >= CANCEL_ERROR_ESCALATION_ATTEMPTS
                else log.warning
            )
            log_fn(
                "高频实盘撤单请求异常 %s (broker=%s, reason=%s, attempt=%d): %s",
                order.security,
                broker_id,
                reason,
                tracked.cancel_attempts,
                exc,
            )

    async def _sync_terminal_settlement(self) -> None:
        """订单进入终态后同步成交与账户快照，确保策略看到最新现金和可卖仓位。"""

        try:
            trades = await asyncio.to_thread(self._engine._sync_trades_from_broker)
            if trades:
                self._engine._apply_trade_snapshots(trades)
        except Exception as exc:
            log.debug(f"高频终态成交同步失败: {exc}")
        try:
            broker = self._engine.broker
            if broker and broker.supports_account_sync():
                await asyncio.to_thread(self._engine.refresh_account_snapshot, True)
            elif broker:
                summary = await asyncio.to_thread(self._engine._safe_account_info)
                if summary:
                    self._engine._apply_account_snapshot(summary)
        except Exception as exc:
            log.debug(f"高频终态账户刷新失败: {exc}")

    async def shutdown(self) -> None:
        """优雅关闭所有挂起的订单提交与撤单跟踪任务。

        Side Effects:
            取消并等待本管理器创建的全部 asyncio 任务退出，不向 Broker 额外发单或撤单。
        """

        self._stopping = True
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        for task in tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception as exc:
                log.debug(f"高频订单跟踪任务退出异常: {exc}")
        self._tasks.clear()
        with self._lock:
            self._pending_local.clear()
            self._tracked.clear()


@dataclass(frozen=True)
class BrokerLedgerSnapshot:
    """Broker / 虚拟盘权威账本恢复快照，作为 Tick 策略重启重建唯一事实源。

    Attributes:
        recovered_at: 恢复完成时刻。
        available_cash: 权威可用现金。
        total_value: 权威总资产。
        positions: 标的持仓摘要字典（含 amount、closeable_amount、avg_cost、market_value）。
        orders: 当日全部柜台订单视图列表。
        open_orders: 当前在途订单列表（含 new/open/filling/canceling）。
        unknown_orders: 当前提交状态未知待确认的订单列表。
        trades: 当日成交记录列表。
    """

    recovered_at: datetime
    available_cash: float
    total_value: float
    positions: Dict[str, Dict[str, Any]]
    orders: List[Order]
    open_orders: List[Order]
    unknown_orders: List[Order]
    trades: List[Trade]


__all__ = [
    "BrokerLedgerSnapshot",
    "LiveTick",
    "LiveTickOrderManager",
    "SerialTickDispatcher",
    "TERMINAL_ORDER_STATUSES",
    "TickRuntimeMetrics",
    "epoch_ms_now",
    "normalize_live_tick",
    "normalize_tick_code",
    "parse_tick_cancel_at",
]
