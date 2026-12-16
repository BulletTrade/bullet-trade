"""大QMT服务端适配器。

作者：BruceLee。
职责：接收远程数据/交易请求，协调既有HTTP helper并维持原协议。
主要输入：ServerConfig、账户上下文、请求参数及QMT返回的原始事实。
主要输出：标准行情wire、账户/订单信息及明确异常。
上下游：RemoteQmtProvider/dispatcher -> 本模块 -> QMT策略helper；股票/ETF
复权计算由纯qmt_adjustment函数完成，不依赖聚宽、不修改其他provider。
环境约定：沿用现有helper地址、令牌及超时配置；本模块不启动QMT进程。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import re
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import date, datetime
from zoneinfo import ZoneInfo
from typing import Any, Dict, Iterable, List, Optional
from uuid import uuid4

import numpy as np
import pandas as pd

from bullet_trade.data.adjustment_cache import AdjustmentCache
from bullet_trade.data.qmt_adjustment import (
    AdjustmentError,
    adjust_bars,
    aggregate_bars,
    parse_frequency,
)
from bullet_trade.utils.env_loader import get_env, get_env_float

from ..config import ServerConfig
from . import register_adapter
from .base import (
    AccountContext,
    AccountRouter,
    AdapterBundle,
    RemoteBrokerAdapter,
    RemoteDataAdapter,
    mark_broker_call_started,
)
from .qmt import dataframe_to_payload, dict_payload

_DATA_ACTIONS = (
    "data.history",
    "data.snapshot",
    "data.current_tick",
    "data.live_current",
    "data.trade_days",
    "data.security_info",
    "data.ensure_cache",
    "data.get_all_securities",
    "data.get_index_stocks",
    "data.get_split_dividend",
    "data.subscribe",
    "data.unsubscribe",
    "data.unsubscribe_all",
)

_POLLING_SUBSCRIPTION_ACTIONS = {
    "data.subscribe",
    "data.unsubscribe",
    "data.unsubscribe_all",
}

_BROKER_READ_ACTIONS = (
    "broker.account",
    "broker.positions",
    "broker.orders",
    "broker.trades",
    "broker.order_status",
)

_ADMIN_ACTIONS = ("admin.health", "admin.print_account")

_BIG_QMT_PRE_BROKER_ERROR_CODES = frozenset(
    {
        "TRADING_DISABLED",
        "QMT_NOT_READY",
        "ACCOUNT_NOT_CONFIGURED",
        "BAD_REQUEST",
        "CANCEL_ORDER_DISABLED",
        "MISSING_ORDER_ID",
        "VIRTUAL_ACCOUNT_MISMATCH",
        "ORDER_NOT_CANCELABLE",
        "DANGEROUS_OPERATION_DISABLED",
        "GATEWAY_BUSY",
    }
)

_ORDER_STATUS_MAP = {
    0: "unknown",
    48: "open",
    49: "open",
    50: "open",
    51: "canceling",
    52: "canceling",
    53: "partly_canceled",
    54: "canceled",
    55: "partly_filled",
    56: "filled",
    57: "rejected",
    86: "cancelled",
    255: "unknown",
}

_ORDER_CONFIRM_POLL_INTERVAL_SECONDS = 0.25
_ORDER_CONFIRM_MAX_CLOCK_SKEW_SECONDS = 60.0
_CANCEL_CONFIRM_TIMEOUT_SECONDS = 3.0
_QMT_USER_ORDER_ID_MAX_LENGTH = 23
_BIG_QMT_HISTORY_TIMEOUT_SECONDS = 120.0

_BIG_QMT_MARKET_PRICE_TYPES = {
    "XSHG": {
        "opponent_best": 44,
        "home_best": 45,
        "five_level_ioc": 42,
        "five_level_to_limit": 43,
    },
    "XSHE": {
        "opponent_best": 44,
        "home_best": 45,
        "immediate_or_cancel": 46,
        "five_level_ioc": 47,
        "fill_or_kill": 48,
    },
}


@dataclass
class BigQmtGatewayConfig:
    base_url: str = "http://127.0.0.1:9000"
    password: Optional[str] = None
    secret: Optional[str] = None
    timeout_seconds: float = 10.0
    health_ttl_seconds: float = 15.0
    action_status: Dict[str, Dict[str, Any]] = field(default_factory=dict)


class BigQmtGatewayError(RuntimeError):
    """保存大 QMT Gateway 错误及其券商调用边界事实。"""

    def __init__(
        self,
        message: str,
        *,
        code: str = "BIG_QMT_GATEWAY_ERROR",
        broker_called: Optional[bool] = None,
    ) -> None:
        """创建可向上传递的结构化 Gateway 错误。

        Args:
            message: 可读错误说明。
            code: 稳定错误码。
            broker_called: Gateway 是否已经调用 QMT ``passorder``；未知时为空。

        Returns:
            None: 初始化异常实例。
        """

        super().__init__(message)
        self.code = code
        self.broker_called = broker_called


def _resolve_gateway_broker_called(payload: Dict[str, Any], code: str) -> Optional[bool]:
    """从 Gateway 结构化错误解析是否已经调用 QMT 写接口。

    Args:
        payload: Gateway 返回的错误对象。
        code: 已解析的稳定错误码。

    Returns:
        Optional[bool]: 显式布尔值优先；仅稳定的调用前错误码推导 False，
        其余错误保持未知。
    """

    if isinstance(payload.get("broker_called"), bool):
        return bool(payload["broker_called"])
    if str(code or "") in _BIG_QMT_PRE_BROKER_ERROR_CODES:
        return False
    return None


def load_big_qmt_gateway_config(server_config: ServerConfig) -> BigQmtGatewayConfig:
    timeout = get_env_float(
        "BIG_QMT_GATEWAY_TIMEOUT_SECONDS",
        get_env_float("BIG_QMT_GATEWAY_TIMEOUT", 10.0),
    )
    cfg = BigQmtGatewayConfig(
        base_url=get_env("BIG_QMT_GATEWAY_URL", get_env("BIG_QMT_URL", "http://127.0.0.1:9000"))
        or "http://127.0.0.1:9000",
        password=get_env("BIG_QMT_GATEWAY_PASSWORD", get_env("BIG_QMT_GATEWAY_TOKEN")),
        secret=get_env("BIG_QMT_GATEWAY_SECRET"),
        timeout_seconds=max(0.1, float(timeout or 10.0)),
        health_ttl_seconds=max(
            1.0,
            float(get_env_float("BIG_QMT_GATEWAY_HEALTH_TTL_SECONDS", 15.0) or 15.0),
        ),
    )
    cfg.action_status = _build_action_status(server_config)
    return cfg


class BigQmtGatewayClient:
    def __init__(self, config: BigQmtGatewayConfig) -> None:
        self.config = config
        self._base_url = config.base_url.rstrip("/")
        self._last_health: Optional[Dict[str, Any]] = None
        self._last_health_at: Optional[float] = None
        self._last_error: Optional[str] = None
        self._last_success_at: Optional[float] = None
        self._last_failure_at: Optional[float] = None

    async def get(self, path: str) -> Any:
        return await self._run_blocking(self.request_json, path, None, "GET")

    async def post(
        self,
        path: str,
        payload: Optional[Dict[str, Any]] = None,
        *,
        timeout_seconds: Optional[float] = None,
    ) -> Any:
        """提交一个大 QMT 网关请求，并允许慢接口使用独立超时。

        Args:
            path: 网关相对路径。
            payload: JSON 请求载荷。
            timeout_seconds: 本次请求超时；为空时使用普通网关默认值。

        Returns:
            Any: 解包后的网关响应。
        """

        return await self._run_blocking(
            self.request_json,
            path,
            payload or {},
            "POST",
            timeout_seconds,
        )

    async def post_first(
        self, paths: Iterable[str], payload: Optional[Dict[str, Any]] = None
    ) -> Any:
        last_error: Optional[BigQmtGatewayError] = None
        for path in paths:
            try:
                return await self.post(path, payload)
            except BigQmtGatewayError as exc:
                last_error = exc
                if exc.code not in {"HTTP_404", "NOT_FOUND", "NOT_IMPLEMENTED"}:
                    raise
        if last_error is not None:
            raise last_error
        raise BigQmtGatewayError("未配置 big QMT gateway path", code="NOT_IMPLEMENTED")

    async def health(self) -> Dict[str, Any]:
        value = await self.get("/health")
        if isinstance(value, dict):
            self._last_health = value
            self._last_health_at = time.time()
            return value
        return {"raw": value}

    def request_json(
        self,
        path: str,
        payload: Optional[Dict[str, Any]],
        method: str,
        timeout_seconds: Optional[float] = None,
    ) -> Any:
        """同步调用内部 HTTP/JSON 网关并解析结构化响应。

        Args:
            path: 网关相对路径。
            payload: JSON 请求载荷。
            method: HTTP 方法。
            timeout_seconds: 本次调用超时；为空时使用配置默认值。

        Returns:
            Any: 解包后的网关响应。

        Raises:
            BigQmtGatewayError: HTTP、网络、超时或响应格式不正确时抛出。
        """

        url = self._url(path)
        effective_timeout = max(
            0.1,
            float(self.config.timeout_seconds if timeout_seconds is None else timeout_seconds),
        )
        body = None
        headers = {
            "Accept": "application/json",
            "X-BulletTrade-Request-Id": f"bt-{uuid4().hex}",
        }
        if method != "GET":
            body = json.dumps(payload or {}, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if self.config.password:
            headers["Authorization"] = f"Bearer {self.config.password}"
            headers["X-BulletTrade-Password"] = self.config.password
        if self.config.secret:
            headers["X-BulletTrade-Secret"] = self.config.secret

        req = urllib.request.Request(url, data=body, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=effective_timeout) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as exc:
            self._record_failure(str(exc))
            raise self._http_error(exc) from exc
        except urllib.error.URLError as exc:
            self._record_failure(str(exc.reason))
            raise BigQmtGatewayError(
                f"big QMT gateway 不可用: {exc.reason}",
                code="BIG_QMT_GATEWAY_UNAVAILABLE",
            ) from exc
        except TimeoutError as exc:
            self._record_failure("timeout")
            raise BigQmtGatewayError(
                f"big QMT gateway 请求超时（>{effective_timeout}s）",
                code="BIG_QMT_GATEWAY_TIMEOUT",
            ) from exc

        try:
            decoded = json.loads(raw.decode("utf-8")) if raw else {}
        except json.JSONDecodeError as exc:
            self._record_failure(f"invalid json: {exc}")
            raise BigQmtGatewayError(f"big QMT gateway 返回非 JSON 响应: {exc}") from exc

        try:
            result = self._unwrap_response(decoded)
        except BigQmtGatewayError as exc:
            self._record_failure(str(exc))
            raise
        self._record_success()
        return result

    def qmt_status(self) -> Dict[str, Any]:
        health = self._last_health or {}
        health_cache_age = (
            max(0.0, time.time() - self._last_health_at)
            if self._last_health_at is not None
            else None
        )
        health_cache_expired = (
            health_cache_age is None or health_cache_age > self.config.health_ttl_seconds
        )
        health_ready = health.get("ready")
        if health_ready is None:
            health_ready = health.get("process_alive")
        if self._last_error:
            ready = False
            state = "unavailable"
        elif health_cache_expired:
            ready = None
            state = "unknown"
        elif health_ready is None:
            ready = None
            state = "unknown"
        else:
            ready = bool(health_ready)
            state = "ready" if ready else "degraded"
        return {
            "backend_type": "big_qmt",
            "ready": ready,
            "state": state,
            "gateway_url": self.config.base_url,
            "trading_enabled": _health_bool(health, "trading_enabled"),
            "cancel_order_enabled": _health_bool(health, "cancel_order_enabled"),
            "last_error": self._last_error,
            "last_success_at": self._last_success_at,
            "last_failure_at": self._last_failure_at,
            "health_cache_age_seconds": health_cache_age,
            "health_cache_ttl_seconds": self.config.health_ttl_seconds,
            "health_cache_expired": health_cache_expired,
            "actions": self.config.action_status,
            "big_qmt_gateway": health,
        }

    async def _run_blocking(self, func, *args):
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, lambda: func(*args))

    def _url(self, path: str) -> str:
        if not path.startswith("/"):
            path = "/" + path
        return self._base_url + path

    def _http_error(self, exc: urllib.error.HTTPError) -> BigQmtGatewayError:
        message = str(exc)
        code = f"HTTP_{exc.code}"
        broker_called: Optional[bool] = None
        try:
            raw = exc.read()
            payload = json.loads(raw.decode("utf-8")) if raw else {}
            if isinstance(payload, dict):
                message = str(payload.get("message") or payload.get("error") or message)
                code = str(payload.get("code") or code)
                broker_called = _resolve_gateway_broker_called(payload, code)
        except Exception:
            pass
        return BigQmtGatewayError(message, code=code, broker_called=broker_called)

    def _unwrap_response(self, payload: Any) -> Any:
        if not isinstance(payload, dict):
            return payload
        ok = payload.get("ok")
        if ok is False:
            message = str(payload.get("message") or payload.get("error") or "big QMT gateway 请求失败")
            code = str(payload.get("code") or payload.get("error_code") or "BIG_QMT_GATEWAY_ERROR")
            broker_called = _resolve_gateway_broker_called(payload, code)
            raise BigQmtGatewayError(
                message,
                code=code,
                broker_called=broker_called,
            )
        if "data" in payload:
            return payload["data"]
        if "result" in payload:
            return payload["result"]
        if ok is True and "value" in payload and "dtype" not in payload:
            return payload["value"]
        return payload

    def _record_success(self) -> None:
        self._last_success_at = time.time()
        self._last_error = None

    def _record_failure(self, message: str) -> None:
        self._last_failure_at = time.time()
        self._last_error = message


_HISTORY_FIELDS = ("open", "high", "low", "close", "volume", "money")


def _history_today() -> date:
    """获取本轮中国日期；无输入，返回 date，仅读取时钟，不依赖宿主机时区。"""
    return pd.Timestamp.now(tz="Asia/Shanghai").date()


def _history_now() -> pd.Timestamp:
    """读取本轮上海时间；无输入，返回无时区秒级时间戳，仅读取时钟供分钟完成边界使用。"""
    return pd.Timestamp.now(tz="Asia/Shanghai").tz_localize(None).floor("s")


def _history_timestamp(value: Any, *, end: bool = False) -> pd.Timestamp:
    """解析行情边界；输入日期/时间及结束标识，返回北京时间无时区戳，非法抛错，无副作用。"""
    if value is None or isinstance(value, (bool, np.bool_)) or value == 0:
        raise AdjustmentError("行情日期不能为空或布尔值")
    text = str(value).strip()
    date_only = (isinstance(value, date) and not isinstance(value, datetime)) or bool(
        re.fullmatch(r"\d{8}|\d{4}-\d{2}-\d{2}", text)
    )
    try:
        if re.fullmatch(r"\d{8}", text):
            stamp = pd.Timestamp(datetime.strptime(text, "%Y%m%d"))
        elif re.fullmatch(r"\d{14}", text):
            stamp = pd.Timestamp(datetime.strptime(text, "%Y%m%d%H%M%S"))
        elif re.fullmatch(r"\d{10}|\d{13}", text):
            stamp = pd.to_datetime(int(text), unit="ms" if len(text) == 13 else "s", utc=True)
        else:
            stamp = pd.Timestamp(value)
        if pd.isna(stamp):
            raise ValueError("空时间戳")
        if stamp.tzinfo is not None:
            stamp = stamp.tz_convert("Asia/Shanghai").tz_localize(None)
        if end and date_only:
            stamp = stamp.normalize() + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)
        return stamp
    except (ValueError, TypeError, OverflowError) as exc:
        raise AdjustmentError("行情日期格式无效: %s" % text) from exc


def _history_listing_date(metadata: Dict[str, Any]) -> Optional[pd.Timestamp]:
    """解析 QMT 上市日；输入证券元数据，返回有效日期或 None，不把零值/1970当真实原点。"""
    value = metadata.get("start_date") or metadata.get("OpenDate")
    if value in (None, "", 0, "0", "0.0"):
        return None
    try:
        result = _history_timestamp(value).normalize()
    except AdjustmentError:
        return None
    return result if result.year > 1970 else None


def _history_price_decimals(security: str, metadata: Dict[str, Any]) -> int:
    """确定本次股票/ETF数据位数；输入证券及详情，返回位数，不使用交易层动态报价规则。"""
    tick = metadata.get("PriceTick")
    if tick is not None and not isinstance(tick, bool):
        try:
            value = float(tick)
            if math.isfinite(value) and value > 0:
                for decimals in range(9):
                    if math.isclose(value, 10.0**-decimals, rel_tol=1e-9, abs_tol=0.0):
                        return decimals
        except (TypeError, ValueError, OverflowError):
            pass
    normalized = metadata.get("qmt_security") or metadata.get("qmt_code") or security
    code = str(normalized).split(".", 1)[0]
    return 3 if code.startswith(("5", "15", "16")) else 2


def _history_in_standard_scope(security: str, metadata: Dict[str, Any]) -> bool:
    """判定本次沪深A股/ETF范围；输入请求证券与QMT详情，返回布尔值，不变更原请求。"""
    kind = str(metadata.get("type") or "").lower()
    normalized = metadata.get("qmt_security") or metadata.get("qmt_code") or security
    if not isinstance(normalized, str):
        return False
    code, separator, market = normalized.upper().partition(".")
    if not separator or len(code) != 6 or not code.isdigit():
        return False
    if market not in {"SH", "SZ", "XSHG", "XSHE"}:
        return False
    if kind == "etf":
        return True
    if kind == "stock":
        return code.startswith("6") if market in {"SH", "XSHG"} else code.startswith(("0", "3"))
    return False


def _history_frame(value: Any) -> pd.DataFrame:
    """严格解析 helper 单证券行情；输入 wire，返回独立时间索引表，坏结构/乱序/重复抛错。"""
    if not isinstance(value, dict) or value.get("dtype") != "dataframe":
        raise AdjustmentError("helper 未返回明确 dataframe，不能把失败当空行情")
    columns, records = value.get("columns"), value.get("records")
    if not isinstance(columns, list) or not isinstance(records, list):
        raise AdjustmentError("helper 行情缺少 columns/records")
    if len(columns) != len(set(columns)) or any(
        not isinstance(row, (list, tuple)) or len(row) != len(columns) for row in records
    ):
        raise AdjustmentError("helper 行情列重复或记录长度不匹配")
    frame = pd.DataFrame(records, columns=columns)
    index_columns = value.get("index_columns") or []
    if not records:
        return pd.DataFrame(
            columns=[col for col in columns if col not in index_columns],
            index=pd.DatetimeIndex([], name="time"),
            dtype=float,
        )
    if len(index_columns) != 1 or index_columns[0] not in frame:
        raise AdjustmentError("helper 行情缺少单证券显式时间索引")
    frame.index = pd.DatetimeIndex(
        [_history_timestamp(item) for item in frame.pop(index_columns[0])], name="time"
    )
    if frame.index.has_duplicates or not frame.index.is_monotonic_increasing:
        raise AdjustmentError("helper 行情时间重复或乱序")
    return frame


def _history_session_index(
    days: pd.DatetimeIndex, base: str, end: pd.Timestamp
) -> pd.DatetimeIndex:
    """展开股票/ETF基础时间轴；输入交易日、基础周期和截止，返回标准索引，不补造交易日。"""
    if base == "1d":
        return pd.DatetimeIndex(days[days <= end], name="time")
    values = []
    for day in days:
        values.extend(
            pd.date_range(day + pd.Timedelta(hours=9, minutes=31), periods=120, freq="min")
        )
        values.extend(
            pd.date_range(day + pd.Timedelta(hours=13, minutes=1), periods=120, freq="min")
        )
    index = pd.DatetimeIndex(values, name="time")
    return index[index <= end]


def _history_validate_values(frame: pd.DataFrame, fields: List[str]) -> None:
    """校验所需原始数值；输入已限定范围的表和字段，返回None，坏值抛错，不修改数据。

    逐值检查避免窗口外字符串污染整列dtype；不把字符串、布尔、NaN或无穷当有效行情。
    价格量额须非负，停牌标识只能是0/1；必须在竞价合并前校验实际参与的原始bar。
    """
    for field_name in fields:
        values = frame[field_name]
        if any(
            isinstance(value, (bool, np.bool_, complex, np.complexfloating))
            or not pd.api.types.is_number(value)
            for value in values
        ):
            raise AdjustmentError("QMT字段不是数值: %s" % field_name)
        try:
            numbers = values.to_numpy(dtype=float)
        except (TypeError, ValueError, OverflowError) as exc:
            raise AdjustmentError("QMT字段不是有效实数: %s" % field_name) from exc
        if not np.isfinite(numbers).all() or (numbers < 0).any():
            raise AdjustmentError("QMT字段含非有限值或负数: %s" % field_name)
    if "suspendFlag" in fields and not frame["suspendFlag"].isin([0, 1]).all():
        raise AdjustmentError("QMT停牌标识不是明确0/1")


def _history_merge_auction(
    frame: pd.DataFrame,
    end: pd.Timestamp,
    required_start: pd.Timestamp,
) -> pd.DataFrame:
    """合并所需0930竞价入0931；输入表、截止和必要最早分钟，返回副本，窗口内缺目标抛错。"""
    result = frame.copy(deep=True)
    auctions = result.index[(result.index.hour == 9) & (result.index.minute == 30)]
    for stamp in auctions:
        target = stamp + pd.Timedelta(minutes=1)
        if target > end or target < required_start:
            result = result.drop(index=stamp)
            continue
        if target not in result.index:
            raise AdjustmentError("集合竞价缺少同日09:31目标行情: %s" % stamp.date())
        auction = result.loc[stamp]
        result.loc[target, "open"] = auction["open"]
        result.loc[target, "high"] = max(auction["high"], result.loc[target, "high"])
        result.loc[target, "low"] = min(auction["low"], result.loc[target, "low"])
        for field_name in ("volume", "money"):
            result.loc[target, field_name] += auction[field_name]
        result = result.drop(index=stamp)
    return result


def _history_principal_frame(
    frame: pd.DataFrame,
    *,
    start: Optional[pd.Timestamp],
    count: Optional[int],
    size: int,
    unit: str,
    window_start: Optional[pd.Timestamp],
) -> pd.DataFrame:
    """选实际参与聚合的基础行；输入候选表与窗口，返回视图，不把预取seed视为业务行情。"""
    if unit in {"w", "mon"}:
        result = frame.loc[frame.index >= window_start]
        if count is not None and not result.empty:
            periods = result.index.to_period("W-SUN" if unit == "w" else "M")
            result = result.loc[periods.isin(periods.unique()[-count:])]
        return result
    result = frame.loc[frame.index >= start] if start is not None else frame
    return result.tail(int(count) * size) if count is not None else result


class BigQmtDataAdapter(RemoteDataAdapter):
    """协调大QMT事实到标准行情；持有现有client，数据计算不进入交易或其他provider路径。"""

    def __init__(self, client: BigQmtGatewayClient) -> None:
        self.client = client
        self._adjustment_cache = AdjustmentCache()

    def qmt_status(self) -> Dict[str, Any]:
        return self.client.qmt_status()

    async def refresh_backend_status(self) -> None:
        """刷新大 QMT helper 当前健康状态并保留受控失败信息。

        Args:
            None。

        Returns:
            None。

        Side Effects:
            向 helper 的 ``/health`` 发起一次只读请求，更新 sidecar 内存中的健康快照。
        """

        try:
            await self.client.health()
        except BigQmtGatewayError:
            pass

    async def get_history(self, payload: Dict) -> Dict:
        """读取并标准化股票/ETF行情；输入公开请求，返回原wire协议，不修改请求。

        本层唯一协调原价、事件、竞价和时间窗口；指数等非本次类型保持原生路径。
        仅调用既有行情接口，helper可按既有流程补请求窗口缓存；不订阅、不交易。
        非法数据明确抛错，已进入自算的证券绝不以原生结果兜底。
        """
        security = payload.get("security")
        securities = [security] if isinstance(security, str) else security
        if not isinstance(securities, (list, tuple)) or any(
            not isinstance(item, str) or not item.strip() for item in securities
        ):
            raise AdjustmentError("security 必须是证券字符串或证券列表")
        if len(set(securities)) != len(securities):
            raise AdjustmentError("security 列表不能重复")
        standard_payload = dict(payload)
        if payload.get("fq", "pre") == "pre" and payload.get("pre_factor_ref_date") is None:
            standard_payload["pre_factor_ref_date"] = _history_today()
        frames = {}
        for symbol in securities:
            metadata = _extract_dict(
                await self.client.post("/data/security_info", {"security": symbol})
            )
            kind = str(metadata.get("type") or "").lower()
            if not kind:
                raise AdjustmentError("QMT证券元数据缺少明确类型")
            if not _history_in_standard_scope(symbol, metadata):
                native_payload = dict(payload, security=symbol)
                native = await self._history_post(native_payload)
                if isinstance(security, str):
                    return _as_dataframe_payload(native)
                frames[symbol] = _history_frame(native)
            else:
                frames[symbol] = await self._standard_history(symbol, standard_payload, metadata)
        if isinstance(security, str):
            result = frames[security]
        elif not frames:
            result = pd.DataFrame()
        elif payload.get("panel", True):
            result = pd.concat(frames, axis=1).swaplevel(0, 1, axis=1)
            result.columns.names = ["field", "code"]
        else:
            rows = []
            for symbol, frame in frames.items():
                row = frame.rename_axis("time").reset_index()
                row.insert(1, "code", symbol)
                rows.append(row)
            result = pd.concat(rows, ignore_index=True)
        return dataframe_to_payload(result)

    async def _history_post(self, payload: Dict[str, Any]) -> Any:
        """沿现有长超时读取行情；输入helper载荷，返回原响应，异常传播，不增加重试。"""
        return await self.client.post(
            "/data/history",
            payload,
            timeout_seconds=max(
                self.client.config.timeout_seconds, _BIG_QMT_HISTORY_TIMEOUT_SECONDS
            ),
        )

    async def _history_calendar(
        self,
        security: str,
        end: pd.Timestamp,
        *,
        start: Optional[pd.Timestamp] = None,
        count: Optional[int] = None,
    ) -> pd.DatetimeIndex:
        """读取既有交易日历；输入证券及有界日期或条数，返回有序日期，非法/重复响应抛错。"""
        request = {"security": security, "end": end.strftime("%Y-%m-%d"), "period": "1d"}
        if start is not None:
            request["start"] = start.strftime("%Y-%m-%d")
        request["count"] = count if count is not None else -1
        data = await self.client.post("/data/trade_days", request)
        if not isinstance(data, dict) or not isinstance(data.get("values"), list):
            raise AdjustmentError("helper 未返回明确交易日列表")
        days = pd.DatetimeIndex([_history_timestamp(value).normalize() for value in data["values"]])
        if days.has_duplicates or not days.is_monotonic_increasing:
            raise AdjustmentError("QMT交易日历重复或乱序")
        days = days[days <= end.normalize()]
        if start is not None:
            days = days[days >= start.normalize()]
        if count is not None:
            days = days[-count:]
        return days

    async def _history_raw(
        self,
        security: str,
        base: str,
        start: pd.Timestamp,
        end: pd.Timestamp,
        fields: List[str],
        *,
        fill_data: bool = False,
    ) -> pd.DataFrame:
        """读取有界基础原价；输入证券、周期、边界和字段，返回独立表。

        fill_data仅供已缺行时查询明确停牌事实；补齐价格不能用作真实成交价。
        分钟下载覆盖结束标签所在分钟的末秒，避免冷缓存缺少整分边界bar；
        按下载窗口校验wire后裁剪至原结束边界，调用方须在处理所需bar前校验数值。
        不订阅、不原生复权，helper可能下载这一明确窗口的缓存，异常传播。
        """
        if start > end:
            raise AdjustmentError("基础行情依赖窗口倒置")
        pattern = "%Y-%m-%d" if base == "1d" else "%Y-%m-%d %H:%M:%S"
        fetch_end = end.floor("min") + pd.Timedelta(seconds=59) if base == "1m" else end
        data = await self._history_post(
            {
                "security": security,
                "frequency": base,
                "start": start.strftime(pattern),
                "end": fetch_end.strftime(pattern),
                "count": -1,
                "fields": fields,
                "fq": "none",
                "subscribe": False,
                "fill_data": fill_data,
            }
        )
        frame = _history_frame(data)
        if not frame.empty and not set(fields).issubset(frame.columns):
            raise AdjustmentError(
                "QMT基础行情缺少字段: %s" % sorted(set(fields) - set(frame.columns))
            )
        if base == "1d" and not frame.empty and not frame.index.equals(frame.index.normalize()):
            raise AdjustmentError("QMT日线索引不是唯一日日期")
        if not frame.empty and ((frame.index < start) | (frame.index > fetch_end)).any():
            raise AdjustmentError("QMT返回了依赖窗口之外的行情")
        return frame.loc[frame.index <= end].copy() if base == "1m" else frame

    async def _history_pause_facts(
        self,
        security: str,
        days: pd.DatetimeIndex,
    ) -> pd.DataFrame:
        """确认缺行日期确已停牌；输入证券和缺失交易日，返回辅助日线，不采信填充价。

        仅在明确小窗以fill_data=True读取suspendFlag；缺日或flag非1即抛错，
        不把接口失败、零成交量或前收盘零值解释为停牌。
        """
        facts = await self._history_raw(
            security,
            "1d",
            days[0],
            days[-1],
            ["close", "suspendFlag"],
            fill_data=True,
        )
        if not facts.empty:
            _history_validate_values(facts, ["close", "suspendFlag"])
        for day in days:
            if day not in facts.index or facts.loc[day, "suspendFlag"] != 1:
                raise AdjustmentError("QMT缺行且没有明确停牌事实: %s" % day.date())
        return facts

    async def _history_complete_minute_gaps(
        self,
        security: str,
        raw: pd.DataFrame,
        missing: pd.DatetimeIndex,
        end: pd.Timestamp,
    ) -> pd.DataFrame:
        """补齐已确认暂停的分钟；输入证券、原价、缺轴和截止，返回独立行情表。

        日线 flag=1 表示整日停牌，沿用后续 skip/fill 处理；其余缺轴须有原生
        分钟 flag=1 且零量额。盘中暂停用此前成交收盘，早盘无成交用前收，公开 paused=0。
        不采信 helper 合成价，不读取截止后的复牌价；缺事实、价格或矛盾数据抛错。
        仅在缺轴时额外读取有界行情，可能预热 helper 缓存，不修改输入或交易状态。
        """
        days = pd.DatetimeIndex(missing.normalize().unique())
        daily = await self._history_raw(
            security, "1d", days[0], days[-1], ["close", "suspendFlag"], fill_data=True
        )
        _history_validate_values(daily, ["close", "suspendFlag"])
        if len(days.difference(daily.index)):
            raise AdjustmentError("QMT缺行且没有明确停牌事实: 缺少日线状态")
        full_days = daily.index[daily["suspendFlag"] == 1]
        if ((raw["suspendFlag"] == 0) & raw.index.normalize().isin(full_days)).any():
            raise AdjustmentError("QMT整日停牌事实与原始成交分钟矛盾")
        partial = missing[~missing.normalize().isin(full_days)]
        result = raw.reindex(raw.index.union(missing).sort_values()).copy()
        result.loc[missing, list(_HISTORY_FIELDS)] = 0.0
        result.loc[missing, "suspendFlag"] = 1.0
        if not len(partial):
            return result
        facts = await self._history_raw(
            security,
            "1m",
            partial[0],
            end,
            list(_HISTORY_FIELDS) + ["suspendFlag"],
            fill_data=True,
        )
        if len(partial.difference(facts.index)):
            raise AdjustmentError("QMT缺行且没有明确停牌事实: 缺少分钟状态")
        if len(raw.index[raw.index >= partial[0]].difference(facts.index)):
            raise AdjustmentError("QMT填充查询缺少已有成交分钟")
        _history_validate_values(facts, list(_HISTORY_FIELDS) + ["suspendFlag"])
        if (facts.loc[partial, "suspendFlag"] != 1).any():
            raise AdjustmentError("QMT缺行且没有明确停牌事实: 分钟未标记暂停")
        if (facts.loc[partial, ["volume", "money"]] != 0).any().any():
            raise AdjustmentError("QMT暂停分钟包含成交量额")
        overlap = raw.index.intersection(facts.index)
        # 09:31 可能已经合并集合竞价，不能直接与未合并的 native bar 比较量价。
        comparable = overlap[~((overlap.hour == 9) & (overlap.minute == 31))]
        columns = list(_HISTORY_FIELDS) + ["suspendFlag"]
        if (
            not np.array_equal(
                raw.loc[comparable, columns].to_numpy(), facts.loc[comparable, columns].to_numpy()
            )
            or (raw.loc[overlap, "suspendFlag"] != facts.loc[overlap, "suspendFlag"]).any()
        ):
            raise AdjustmentError("QMT填充查询与原始分钟事实矛盾")
        for day in partial.normalize().unique():
            stamps = partial[partial.normalize() == day]
            visible = raw.loc[(raw.index.normalize() == day) & (raw["suspendFlag"] == 0)]
            positions = visible.index.get_indexer(stamps, method="ffill")
            prices = np.empty(len(stamps), dtype=float)
            has_prior = positions >= 0
            if has_prior.any():
                seeds = visible.iloc[positions[has_prior]]
                _history_validate_values(seeds, columns)
                prices[has_prior] = seeds["close"].to_numpy()
            if (~has_prior).any():
                # 早盘未成交只能读过去的实际收盘，不用之后复牌价或 helper 合成价。
                prior_end = day - pd.Timedelta(days=1)
                while True:
                    prior_days = await self._history_calendar(security, prior_end, count=1)
                    if prior_days.empty:
                        raise AdjustmentError("盘中停牌填充缺少前一有效收盘依赖")
                    prior_day = prior_days[-1]
                    support = await self._history_raw(
                        security, "1d", prior_day, prior_day, ["close", "suspendFlag"]
                    )
                    if support.empty:
                        await self._history_pause_facts(security, prior_days)
                    else:
                        _history_validate_values(support, ["close", "suspendFlag"])
                        if support.iloc[-1]["suspendFlag"] == 0:
                            if support.iloc[-1]["close"] <= 0:
                                raise AdjustmentError("盘中停牌填充前收盘必须大于零")
                            prices[~has_prior] = support.iloc[-1]["close"]
                            break
                    prior_end = prior_day - pd.Timedelta(days=1)
            result.loc[stamps, ["open", "high", "low", "close"]] = np.repeat(
                prices[:, None], 4, axis=1
            )
            result.loc[stamps, "suspendFlag"] = 0.0
        return result

    async def _history_events(
        self,
        security: str,
        lower: date,
        upper: date,
        available: pd.DataFrame,
        listing: Optional[pd.Timestamp],
    ) -> List[Dict[str, Any]]:
        """取得相关事件及实际前收盘；输入覆盖日期、日线和上市日，返回事件，不用dr。

        股改仅计算源字段已表达的现金、同证券送转股及配股，不推定未提供的其他权益。
        缺字段、非法标识或缺少前收盘仍抛错，不修改源事件或回退原生复权。
        """
        key = security
        request = (lower.isoformat(), upper.isoformat())
        hit, data = self._adjustment_cache.get(key, request)
        if not hit:
            data = await self.client.post(
                "/data/split_dividend",
                {
                    "security": security,
                    "start": lower.isoformat(),
                    "end": upper.isoformat(),
                },
            )
        if not isinstance(data, dict) or data.get("schema") != "big-qmt-dividend-events/v1":
            raise AdjustmentError("QMT除权响应缺少完整事件schema")
        if data.get("source") != "ContextInfo.get_divid_factors" or not isinstance(
            data.get("events"), list
        ):
            raise AdjustmentError("QMT除权响应缺少明确来源或事件列表")
        events = []
        relevant = []
        seen = set()
        for raw_event in data["events"]:
            if not isinstance(raw_event, dict) or "date" not in raw_event:
                raise AdjustmentError("QMT除权事件缺少日期")
            event_date = _history_timestamp(raw_event["date"]).date()
            if not lower < event_date <= upper:
                continue
            if event_date in seen:
                raise AdjustmentError("QMT除权事件同日重复")
            seen.add(event_date)
            required = {
                "cash_per_share",
                "gift",
                "transfer",
                "rights",
                "rights_price",
                "share_reform",
            }
            if not required.issubset(raw_event):
                raise AdjustmentError("QMT除权事件字段不完整")
            if not isinstance(raw_event["share_reform"], bool):
                raise AdjustmentError("QMT股改标识不是布尔值")
            relevant.append((event_date, raw_event))
        for event_date, raw_event in relevant:
            end = pd.Timestamp(event_date) - pd.Timedelta(days=1)
            previous = await self._history_calendar(security, end, count=1)
            close_row = None
            while len(previous):
                day = previous[-1]
                if listing is not None and day < listing:
                    break
                if day in available.index:
                    close_row = available.loc[day]
                else:
                    support = await self._history_raw(
                        security, "1d", day, day, ["close", "suspendFlag"]
                    )
                    if support.empty:
                        await self._history_pause_facts(security, pd.DatetimeIndex([day]))
                        close_row = pd.Series({"suspendFlag": 1.0})
                    else:
                        _history_validate_values(support, ["close", "suspendFlag"])
                        close_row = support.iloc[-1]
                flag = close_row.get("suspendFlag")
                if flag not in (0, 1):
                    raise AdjustmentError("除权前收盘缺少明确停牌事实")
                if flag == 0:
                    break
                previous = await self._history_calendar(
                    security, day - pd.Timedelta(days=1), count=1
                )
                close_row = None
            if close_row is None:
                raise AdjustmentError("无法取得除权前实际交易日收盘")
            event = dict(raw_event)
            event["date"] = event_date.isoformat()
            event["previous_close"] = close_row["close"]
            event["previous_close_date"] = previous[-1].date().isoformat()
            events.append(event)
        if not hit:
            self._adjustment_cache.put(key, data, request)
        return events

    async def _standard_history(
        self,
        security: str,
        payload: Dict[str, Any],
        metadata: Dict[str, Any],
    ) -> pd.DataFrame:
        """协调单个股票/ETF标准行情；输入请求和元数据，返回新表，依赖不足抛错、不走原生兜底。"""
        frequency = payload.get("frequency")
        if frequency is None:
            frequency = payload.get("period")
        if frequency is None:
            frequency = "1d"
        try:
            size, unit = parse_frequency(frequency)
        except AdjustmentError as exc:
            raise NotImplementedError(str(exc)) from exc
        base = "1m" if unit == "m" else "1d"
        simple = size == 1 and unit in {"m", "d"}
        fields = payload.get("fields")
        if fields is None:
            fields = list(_HISTORY_FIELDS)
        elif isinstance(fields, str):
            fields = [field.strip() for field in fields.split(",") if field.strip()]
        if (
            not isinstance(fields, (list, tuple))
            or not fields
            or any(not isinstance(field, str) for field in fields)
        ):
            raise AdjustmentError("fields 必须是非空字段列表")
        fields = list(fields)
        if len(set(fields)) != len(fields):
            raise AdjustmentError("fields 不能重复")
        supported = set(_HISTORY_FIELDS) | ({"factor", "pre_close", "paused"} if simple else set())
        if not set(fields).issubset(supported):
            raise NotImplementedError(
                "当前股票/ETF周期未支持字段: %s" % sorted(set(fields) - supported)
            )
        raw_mode = payload.get("fq", "pre")
        mode = "none" if raw_mode is None else raw_mode
        if not isinstance(mode, str) or mode not in {"none", "pre", "post"}:
            raise NotImplementedError("股票/ETF标准行情仅支持 None/none/pre/post")
        count = payload.get("count")
        if count is not None and (
            isinstance(count, bool) or not isinstance(count, (int, np.integer)) or count <= 0
        ):
            raise AdjustmentError("count 必须是正整数")
        start_value = payload.get("start")
        if start_value is None:
            start_value = payload.get("start_date")
        if start_value is not None and count is not None:
            raise AdjustmentError("start 与 count 不能同时指定")
        end_value = payload.get("end")
        if end_value is None:
            end_value = payload.get("end_date")
        now = _history_now()
        end = _history_timestamp(end_value, end=True) if end_value is not None else now
        listing = _history_listing_date(metadata)
        if mode == "post" and (listing is None or listing > end.normalize()):
            raise AdjustmentError("后复权需要QMT有效上市日作为固定原点")
        if start_value is None and count is None:
            if listing is None:
                raise AdjustmentError("全历史请求需要QMT有效上市日以限定历史窗口")
            start_value = listing
        start = _history_timestamp(start_value) if start_value is not None else None
        if base == "1d" and start is not None:
            start = start.normalize()
        if start is not None and start > end:
            raise AdjustmentError("start 不能晚于 end")
        if base == "1m":
            # 分钟标签是区间结束；即使请求今天全天，也不使用当前尚未完成的基础bar。
            end = min(end, now).floor("min")
            # 今日首根尚未完成时，count须从此前交易日取数，不能在今日空窗提前返回。
            if end < end.normalize() + pd.Timedelta(hours=9, minutes=31):
                end = end.normalize() - pd.Timedelta(minutes=1)
            if start is not None and start > end:
                return pd.DataFrame(
                    columns=fields, index=pd.DatetimeIndex([], name="time"), dtype=float
                )
        reference = None
        if mode == "pre":
            reference = (
                _history_timestamp(payload["pre_factor_ref_date"]).date()
                if payload.get("pre_factor_ref_date") is not None
                else _history_today()
            )
        skip_paused = bool(payload.get("skip_paused", False))
        fill_paused = bool(payload.get("fill_paused", True))
        decimals = _history_price_decimals(security, metadata)
        raw_fields = list(_HISTORY_FIELDS) + ["suspendFlag"]
        if base == "1d" and "pre_close" in fields:
            raw_fields.append("preClose")
        target_rows = int(count) * size if count is not None and unit in {"m", "d"} else None
        day_count = (
            (math.ceil(target_rows / 240) if base == "1m" else target_rows) if target_rows else None
        )
        window_start = start
        if unit in {"w", "mon"}:
            period_name = "W-SUN" if unit == "w" else "M"
            period = (start if start is not None else end).to_period(period_name)
            if count is not None:
                latest_days = await self._history_calendar(security, end, count=1)
                if latest_days.empty:
                    return pd.DataFrame(
                        columns=fields, index=pd.DatetimeIndex([], name="time"), dtype=float
                    )
                period = latest_days[-1].to_period(period_name) - (int(count) - 1)
            window_start = period.start_time
        previous_first = None
        support_days = int(base == "1m" and "pre_close" in fields)
        while True:
            if window_start is not None:
                days = await self._history_calendar(security, end, start=window_start.normalize())
                if support_days:
                    prior = await self._history_calendar(
                        security,
                        window_start.normalize() - pd.Timedelta(days=1),
                        count=support_days,
                    )
                    days = prior.append(days)
            else:
                days = await self._history_calendar(security, end, count=day_count)
            if listing is not None:
                days = days[days >= listing]
            if days.empty:
                return pd.DataFrame(
                    columns=fields, index=pd.DatetimeIndex([], name="time"), dtype=float
                )
            raw_start = days[0] if base == "1d" else days[0] + pd.Timedelta(hours=9, minutes=30)
            raw_end = end.normalize() if base == "1d" else end
            if raw_start > raw_end:
                return pd.DataFrame(
                    columns=fields, index=pd.DatetimeIndex([], name="time"), dtype=float
                )
            raw = await self._history_raw(security, base, raw_start, raw_end, raw_fields)
            if raw.empty:
                raw = pd.DataFrame(columns=raw_fields, index=raw.index, dtype=float)
            expected = _history_session_index(days, base, raw_end)
            if base == "1m":
                without_auction = raw.loc[~((raw.index.hour == 9) & (raw.index.minute == 30))]
                auction_scope = without_auction.reindex(expected)
                if skip_paused and target_rows is not None:
                    traded = without_auction.loc[without_auction["suspendFlag"] == 0]
                    if len(traded) >= target_rows:
                        auction_scope = traded
                required = _history_principal_frame(
                    auction_scope,
                    start=start,
                    count=count,
                    size=size,
                    unit=unit,
                    window_start=window_start,
                ).index
                if "pre_close" in fields and len(required):
                    required = expected[expected < required[0]][-1:].append(required)
                required_start = required[0] if len(required) else end + pd.Timedelta(minutes=1)
                value_start = required_start
                if required_start.hour == 9 and required_start.minute == 31:
                    value_start -= pd.Timedelta(minutes=1)
                _history_validate_values(raw.loc[raw.index >= value_start], raw_fields)
                raw = _history_merge_auction(raw, end, required_start)
            if len(raw.index.difference(expected)):
                raise AdjustmentError("QMT基础行情包含交易日历/时段之外的时间")
            # 只验证真正参与本轮的时间轴；完整最新bar不因更早预取窗口的缺行失败。
            check_frame = raw.reindex(expected)
            if skip_paused and target_rows is not None:
                traded = raw.loc[raw["suspendFlag"] == 0]
                if len(traded) >= target_rows:
                    check_frame = traded
            checked = _history_principal_frame(
                check_frame,
                start=start,
                count=count,
                size=size,
                unit=unit,
                window_start=window_start,
            ).index
            if "pre_close" in fields and base == "1m" and len(checked):
                checked = expected[expected < checked[0]][-1:].append(checked)
            checked = expected[expected >= checked[0]] if len(checked) else checked
            if base == "1d" and len(checked):
                _history_validate_values(raw.loc[raw.index >= checked[0]], raw_fields)
            missing = checked.difference(raw.index)
            source_raw = raw
            if len(missing) and base == "1m":
                raw = await self._history_complete_minute_gaps(security, raw, missing, raw_end)
            elif len(missing):
                await self._history_pause_facts(
                    security,
                    pd.DatetimeIndex(missing.normalize().unique()),
                )
                raw = raw.reindex(raw.index.union(missing).sort_values())
                raw.loc[missing, list(_HISTORY_FIELDS)] = 0.0
                raw.loc[missing, "suspendFlag"] = 1.0
                if "preClose" in raw:
                    raw.loc[missing, "preClose"] = 0.0
            eligible = raw.loc[raw["suspendFlag"] == 0] if skip_paused else raw
            principal = _history_principal_frame(
                eligible,
                start=start,
                count=count,
                size=size,
                unit=unit,
                window_start=window_start,
            )
            selected = principal.index
            need_predecessor = False
            if "pre_close" in fields and base == "1m" and len(selected):
                previous_bar = eligible.index[eligible.index < selected[0]][-1:]
                need_predecessor = not len(previous_bar)
                selected = previous_bar.append(selected)
            need_seed = False
            if (
                fill_paused
                and not skip_paused
                and len(selected)
                and raw.loc[selected[0], "suspendFlag"] == 1
            ):
                seed = raw.index[(raw.index < selected[0]) & (raw["suspendFlag"] == 0)][-1:]
                need_seed = not len(seed)
                selected = seed.append(selected)
            need_rows = target_rows is not None and len(principal) < target_rows
            period_count = (
                len(principal.index.to_period(period_name).unique())
                if count is not None and unit in {"w", "mon"}
                else None
            )
            need_periods = period_count is not None and period_count < count
            if need_rows or need_seed or need_periods or need_predecessor:
                at_listing = listing is not None and days[0] <= listing
                if not at_listing and days[0] != previous_first:
                    previous_first = days[0]
                    if need_periods:
                        window_start = (
                            window_start.to_period(period_name) - max(1, count - period_count)
                        ).start_time
                    elif window_start is None:
                        day_count *= 2
                    else:
                        support_days = max(1, support_days * 2)
                    continue
            if len(selected):
                _history_validate_values(raw.loc[raw.index >= selected[0]], raw_fields)
                dependency_gaps = expected[expected >= selected[0]].difference(raw.index)
                if len(dependency_gaps) and base == "1m":
                    raw = await self._history_complete_minute_gaps(
                        security,
                        source_raw,
                        expected[expected >= selected[0]].difference(source_raw.index),
                        raw_end,
                    )
                elif len(dependency_gaps):
                    await self._history_pause_facts(
                        security,
                        pd.DatetimeIndex(dependency_gaps.normalize().unique()),
                    )
            raw = raw.loc[selected].astype(float)
            if base == "1d":
                raw["volume"] = raw["volume"] * 100.0
            break
        if raw.empty:
            return pd.DataFrame(
                columns=fields, index=pd.DatetimeIndex([], name="time"), dtype=float
            )
        anchor = (
            reference
            if mode == "pre"
            else listing.date() if mode == "post" else raw.index[-1].date()
        )
        lower = min(raw.index[0].date(), anchor)
        upper = max(raw.index[-1].date(), anchor)
        daily_available = raw if base == "1d" else pd.DataFrame(index=pd.DatetimeIndex([]))
        events = (
            await self._history_events(security, lower, upper, daily_available, listing)
            if mode != "none" and lower < upper
            else []
        )
        # 此声明只表示本轮成功查询的QMT事件集合完整交给纯函数，不伪称外部已证实历史无漏报。
        adjusted = adjust_bars(
            raw.loc[:, list(_HISTORY_FIELDS)],
            events,
            fq=mode,
            price_decimals=decimals,
            reference_date=reference if mode == "pre" else None,
            post_origin_date=listing.date() if mode == "post" else None,
            event_coverage_start=lower,
            event_coverage_end=upper,
            events_complete=True,
            include_factor=True,
        )
        paused = raw["suspendFlag"] == 1
        if skip_paused:
            adjusted = adjusted.loc[~paused]
        elif paused.any() and fill_paused:
            prior_close = adjusted["close"].mask(paused).ffill()
            if prior_close.loc[paused].isna().any():
                raise AdjustmentError("停牌填充缺少前一有效收盘依赖")
            for field_name in ("open", "high", "low", "close"):
                adjusted.loc[paused, field_name] = prior_close.loc[paused]
            adjusted.loc[paused, "factor"] = adjusted["factor"].mask(paused).ffill().loc[paused]
            adjusted.loc[paused, ["volume", "money"]] = 0.0
        elif paused.any():
            empty_fields = [
                field_name for field_name in adjusted if mode != "none" or field_name != "factor"
            ]
            adjusted.loc[paused, empty_fields] = np.nan
        extras = pd.DataFrame(index=adjusted.index)
        if "pre_close" in fields:
            if base == "1d":
                extras["pre_close"] = np.round(
                    raw.loc[adjusted.index, "preClose"] * adjusted["factor"], decimals
                )
                if fill_paused and not skip_paused:
                    extras.loc[paused, "pre_close"] = adjusted.loc[paused, "close"]
            else:
                closes = adjusted["close"]
                if not fill_paused and not skip_paused:
                    closes = closes.mask(paused)
                extras["pre_close"] = closes.shift(1)
        if "paused" in fields:
            extras["paused"] = raw.loc[adjusted.index, "suspendFlag"]
        if not skip_paused and not fill_paused and paused.any():
            extras.loc[paused, :] = np.nan
        result = aggregate_bars(
            adjusted.loc[principal.index],
            base_frequency=base,
            frequency=frequency,
            start=start,
            end=end,
            count=count,
        )
        for field_name in extras:
            result[field_name] = extras.loc[result.index, field_name]
        return result.loc[:, fields]

    async def get_snapshot(self, payload: Dict) -> Dict:
        security = payload.get("security")
        data = await self.client.post_first(("/data/snapshot", "/data/current_tick"), payload)
        return _normalize_snapshot_tick(_select_tick(data, security), security)

    async def get_live_current(self, payload: Dict) -> Dict:
        security = payload.get("security")
        data = await self.client.post_first(
            ("/data/live_current", "/data/current_tick", "/data/snapshot"), payload
        )
        return _normalize_live_current_tick(_select_tick(data, security), security)

    async def get_trade_days(self, payload: Dict) -> Dict:
        data = await self.client.post("/data/trade_days", payload)
        if isinstance(data, dict) and data.get("dtype") == "list":
            values = _extract_list(data, "values")
            return {
                "dtype": "list",
                "values": [_normalize_trade_day_value(item) for item in values],
            }
        values = _extract_list(data, "values")
        return {"dtype": "list", "values": [_normalize_trade_day_value(item) for item in values]}

    async def get_security_info(self, payload: Dict) -> Dict:
        data = await self.client.post("/data/security_info", payload)
        return data if _is_dict_payload(data) else dict_payload(_extract_dict(data))

    async def ensure_cache(self, payload: Dict) -> Dict:
        data = await self.client.post("/data/ensure_cache", payload)
        return data if _is_dict_payload(data) else {"dtype": "dict", "value": _extract_dict(data)}

    async def get_current_tick(self, symbol: str) -> Optional[Dict]:
        data = await self.client.post_first(
            ("/data/current_tick", "/data/snapshot"),
            {"security": symbol},
        )
        tick = _normalize_snapshot_tick(_select_tick(data, symbol), symbol)
        return tick or None

    async def get_all_securities(self, payload: Dict) -> Dict:
        data = await self.client.post("/data/all_securities", payload)
        return _as_dataframe_payload(data)

    async def get_index_stocks(self, payload: Dict) -> Dict:
        data = await self.client.post("/data/index_stocks", payload)
        if isinstance(data, dict) and "values" in data:
            return {"values": list(data.get("values") or [])}
        return {"values": _extract_list(data, "stocks")}

    async def get_split_dividend(self, payload: Dict) -> Dict:
        """输入包含证券代码及可选日期窗口的请求字典，经 helper 只读查询权益。

        返回包含事件列表和已有元数据的字典，保留 helper 明确返回的空列表。
        响应结构不明确时抛出 AdjustmentError，helper 请求异常原样传播。
        """
        data = await self.client.post("/data/split_dividend", payload)
        if not isinstance(data, dict) or not isinstance(data.get("events"), list):
            raise AdjustmentError("QMT除权响应缺少明确的权益事件列表")
        return {key: data[key] for key in ("events", "schema", "source") if key in data}


class BigQmtBrokerAdapter(RemoteBrokerAdapter):
    """通过大 QMT HTTP Gateway 提供账户查询、下单、撤单和订单对账。"""

    tracks_broker_call_boundary = True

    def __init__(
        self,
        config: ServerConfig,
        account_router: AccountRouter,
        client: BigQmtGatewayClient,
    ) -> None:
        self.config = config
        self.account_router = account_router
        self.client = client
        self._order_tag_overrides: Dict[tuple, Dict[str, Any]] = {}

    async def start(self) -> None:
        await self.refresh_backend_status()

    async def stop(self) -> None:
        return None

    def qmt_status(self) -> Dict[str, Any]:
        return self.client.qmt_status()

    async def refresh_backend_status(self) -> None:
        """刷新大 QMT helper 当前健康状态并保留受控失败信息。

        Args:
            None。

        Returns:
            None。

        Side Effects:
            向 helper 的 ``/health`` 发起一次只读请求，更新 sidecar 内存中的健康快照。
        """

        try:
            await self.client.health()
        except BigQmtGatewayError:
            pass

    async def get_account_info(self, account: AccountContext) -> Dict:
        data = await self.client.post("/account", self._account_payload(account))
        return data if _is_dict_payload(data) else dict_payload(_extract_dict(data))

    async def get_account_identity(self, account: AccountContext) -> Dict:
        """输入原父账户，返回helper柜台原始账号观察；只调用原/account，不改GBK helper。

        仅使用查询结果raw.m_strAccountID，不使用外层由请求参数回显的account_id；
        缺原字段、类型错误或与路由目标不同均待核对，不猜券商、不下单或同步持仓。
        """
        from bullet_trade.broker.identity import identity_from_query, identity_pending

        try:
            data = _extract_dict(await self.client.post("/account", self._account_payload(account)))
            raw = data.get("raw") if isinstance(data, dict) else None
            actual = raw.get("m_strAccountID") if isinstance(raw, dict) else None
            if isinstance(actual, str) and actual.strip() != account.config.account_id.strip():
                return identity_pending("ACCOUNT_MISMATCH")
            return identity_from_query(None, actual)
        except Exception:
            return identity_pending("QUERY_FAILED")

    async def get_positions(self, account: AccountContext) -> List[Dict]:
        data = await self.client.post("/positions", self._account_payload(account))
        return [
            _normalize_position(item)
            for item in _extract_list(data, "positions")
            if isinstance(item, dict)
        ]

    async def get_account_facts(self, account: AccountContext) -> Dict:
        """输入实体父账户，返回helper严格四类事实；旧helper/失败/坏结构不回退普通查询。"""
        from bullet_trade.broker.facts import validate_account_facts

        value = validate_account_facts(
            await self.client.post("/facts", self._account_payload(account))
        )
        result = dict(value)
        result["orders"] = [_normalize_order(row) for row in value["orders"]]
        for row in result["orders"]:
            if row.get("side") in {"BUY", "SELL"}:
                row["side"] = row["side"].lower()
        result["executions"] = [_normalize_trade(row) for row in value["executions"]]
        return validate_account_facts(result)

    async def list_orders(
        self, account: AccountContext, filters: Optional[Dict] = None
    ) -> List[Dict]:
        payload = _gateway_order_filters(filters or {})
        payload.update(self._account_payload(account))
        data = await self.client.post("/orders", payload)
        orders = [
            self._apply_local_order_tag(_normalize_order(item), account)
            for item in _extract_list(data, "orders")
            if isinstance(item, dict)
        ]
        return _filter_orders(orders, filters or {})

    async def list_trades(
        self, account: AccountContext, filters: Optional[Dict] = None
    ) -> List[Dict]:
        payload = _gateway_order_filters(filters or {})
        payload.update(self._account_payload(account))
        data = await self.client.post("/trades", payload)
        trades = [
            self._apply_local_order_tag(_normalize_trade(item), account)
            for item in _extract_list(data, "trades")
            if isinstance(item, dict)
        ]
        return _filter_trades(trades, filters or {})

    async def get_order_status(self, account: AccountContext, order_id: str) -> Dict:
        payload = self._account_payload(account)
        payload["order_id"] = order_id
        data = await self.client.post("/order_status", payload)
        return self._apply_local_order_tag(_normalize_order(_extract_dict(data)), account)

    async def place_order(self, account: AccountContext, payload: Dict) -> Dict:
        request = dict(payload or {})
        request.update(self._account_payload(account))
        _ensure_virtual_account_remark(request)
        _ensure_gateway_submission_identity(request)
        _apply_big_qmt_market_price_type(request)
        submitted_at = time.time()
        wait_timeout = _positive_float((payload or {}).get("wait_timeout"))
        known_order_ids = set()
        if wait_timeout > 0:
            known_order_ids = await self._snapshot_order_ids(account, request)
        mark_broker_call_started(request)
        data = await self.client.post("/place_order", request)
        order = _normalize_order(_extract_dict(data))
        if wait_timeout <= 0:
            return _submission_unknown_order(
                order,
                "big QMT 下单未配置确认等待窗口，不能仅凭 passorder 返回确认订单",
            )
        return await self._confirm_place_order_submission(
            account, request, order, wait_timeout, known_order_ids, submitted_at
        )

    async def _confirm_place_order_submission(
        self,
        account: AccountContext,
        request: Dict[str, Any],
        order: Dict[str, Any],
        wait_timeout: float,
        known_order_ids: Optional[set] = None,
        submitted_at: Optional[float] = None,
    ) -> Dict[str, Any]:
        deadline = time.monotonic() + wait_timeout
        last_snapshot: Optional[Dict[str, Any]] = None
        while True:
            matched = await self._find_submitted_order(
                account, request, order, known_order_ids or set(), submitted_at
            )
            if matched:
                last_snapshot = dict(matched)
                if not _order_has_order_id(matched) and time.monotonic() < deadline:
                    await asyncio.sleep(
                        min(
                            _ORDER_CONFIRM_POLL_INTERVAL_SECONDS,
                            max(0.0, deadline - time.monotonic()),
                        )
                    )
                    continue
                confirmed = dict(matched)
                self._remember_local_order_tag(confirmed, request, account)
                confirmed = self._apply_local_order_tag(confirmed, account)
                for key in (
                    "order_ref",
                    "passorder_return",
                    "passorder_return_type",
                    "passorder_return_is_none",
                    "order_tag_recorded",
                    "order_tag_store",
                    "strategy_name",
                    "order_remark",
                    "remark",
                    "sub_account_id",
                    "virtual_account_id",
                ):
                    if key in order and not confirmed.get(key):
                        confirmed[key] = order.get(key)
                confirmed["last_snapshot"] = last_snapshot
                confirmed["timed_out"] = False
                confirmed["async_tracking"] = False
                confirmed["wait_timeout"] = wait_timeout
                return confirmed
            if time.monotonic() >= deadline:
                break
            await asyncio.sleep(
                min(_ORDER_CONFIRM_POLL_INTERVAL_SECONDS, max(0.0, deadline - time.monotonic()))
            )
        result = dict(order)
        result["status"] = "submit_unknown"
        result["submit_unknown"] = True
        result["timed_out"] = True
        result["async_tracking"] = True
        result["wait_timeout"] = wait_timeout
        result["last_snapshot"] = last_snapshot
        result["warning"] = (
            "big QMT passorder returned but no matching order was visible within %.3fs: "
            "security=%s amount=%s price=%s"
            % (
                wait_timeout,
                request.get("security") or request.get("stock") or request.get("stockcode"),
                request.get("amount") or request.get("volume"),
                _request_order_price(request),
            )
        )
        return result

    async def _find_submitted_order(
        self,
        account: AccountContext,
        request: Dict[str, Any],
        order: Dict[str, Any],
        known_order_ids: Optional[set] = None,
        submitted_at: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """查询本父账户的新委托；输入请求、已知订单和提交时间，返回唯一匹配订单或空。"""
        known = {str(item) for item in (known_order_ids or set()) if str(item)}
        qmt_user_order_id = str(
            request.get("qmt_user_order_id") or order.get("qmt_user_order_id") or ""
        ).strip()
        # 原生回报可能只有客户标识，子仓标签尚未附加。确认前按子仓过滤会
        # 把本次真实成交排除；在当前父账户内验证强身份后再恢复子仓标签。
        filters = {
            "security": request.get("security") or request.get("stock") or request.get("stockcode")
        }
        orders = await self.list_orders(account, filters)
        matched = []
        for item in orders:
            item_id = str(item.get("order_id") or "").strip()
            if item_id and item_id in known:
                continue
            if _matches_confirmed_big_qmt_submission(
                item, request, qmt_user_order_id, known, submitted_at
            ):
                matched.append(item)
        return matched[0] if len(matched) == 1 else None

    async def _snapshot_order_ids(self, account: AccountContext, request: Dict[str, Any]) -> set:
        security = request.get("security") or request.get("stock") or request.get("stockcode")
        payload = self._account_payload(account)
        if security:
            payload["security"] = security
        try:
            data = await self.client.post("/orders", payload)
        except BigQmtGatewayError:
            return set()
        ids = set()
        for item in _extract_list(data, "orders"):
            if not isinstance(item, dict):
                continue
            normalized = _normalize_order(item)
            order_id = str(normalized.get("order_id") or "").strip()
            if order_id:
                ids.add(order_id)
        return ids

    def _local_order_tag_key(self, item: Dict[str, Any], account: AccountContext) -> tuple:
        """构造标签缓存身份；输入柜台行与实体账户，返回账户/业务日/合同号，不使用子仓划分。"""
        raw = item.get("raw") if isinstance(item.get("raw"), dict) else {}
        stamp = _big_qmt_order_timestamp(item, raw)
        trade_time = item.get("traded_time") or _big_qmt_trade_datetime(item, raw)
        if stamp is None and trade_time:
            stamp = _parse_order_timestamp(trade_time)
        day = datetime.fromtimestamp(stamp, ZoneInfo("Asia/Shanghai")).date() if stamp else datetime.now(ZoneInfo("Asia/Shanghai")).date()
        return (account.config.account_id, account.config.account_type, str(day), str(item.get("order_id") or ""))

    def _remember_local_order_tag(self, item: Dict[str, Any], request: Dict[str, Any], account: AccountContext) -> None:
        """缓存确认后的本地标签；输入精确订单、请求和账户，无返回，不跨账户或跨日复用。"""
        if not str(item.get("order_id") or "").strip():
            return
        tag: Dict[str, Any] = {}
        sub_account_id = _virtual_account_id(request)
        if sub_account_id:
            tag["sub_account_id"] = sub_account_id
            tag["virtual_account_id"] = sub_account_id
        remark = str(request.get("order_remark") or request.get("remark") or "").strip()
        if remark:
            tag["order_remark"] = remark
            tag["remark"] = remark
        strategy_name = str(
            request.get("strategy_name") or request.get("strategyName") or ""
        ).strip()
        if strategy_name:
            tag["strategy_name"] = strategy_name
        if tag:
            self._order_tag_overrides[self._local_order_tag_key(item, account)] = tag

    def _apply_local_order_tag(self, item: Dict[str, Any], account: AccountContext) -> Dict[str, Any]:
        """补充同一订单标签；输入柜台行与账户，返回副本，不覆盖明确冲突的子仓归属。"""
        tag = self._order_tag_overrides.get(self._local_order_tag_key(item, account))
        if tag and item.get("sub_account_id") and item["sub_account_id"] != tag.get("sub_account_id"):
            return item
        if not tag:
            return item
        result = dict(item)
        for key, value in tag.items():
            if value not in (None, ""):
                result[key] = value
        return result

    async def cancel_order(self, account: AccountContext, order_id: str) -> Dict:
        payload = self._account_payload(account)
        payload["order_id"] = order_id
        data = await self.client.post("/cancel_order", payload)
        if isinstance(data, dict) and data.get("dtype") == "dict":
            return data
        value = _extract_dict(data)
        if "value" not in value and "success" in value:
            value["value"] = bool(value.get("success"))
        return dict_payload(value)

    async def cancel_order_request(
        self, account: AccountContext, payload: Dict[str, Any]
    ) -> Dict[str, Any]:
        """撤销一个精确订单，并短暂轮询该订单的柜台终态。

        Args:
            account: Server 已解析的真实账户上下文。
            payload: 含精确 ``order_id`` 和幂等键的撤单请求。

        Returns:
            Dict[str, Any]: 已撤/部撤时返回成功，已成/已拒时返回明确失败；
            等待窗口内没有终态时返回 ``submit_unknown``，绝不重复发送撤单。

        Side Effects:
            仅调用一次 BigQMT helper ``/cancel_order``，随后只读查询同一订单号。
        """

        request = dict(payload or {})
        order_id = str(request.get("order_id") or "").strip()
        if not order_id:
            raise ValueError("缺少 order_id")
        request.update(self._account_payload(account))
        mark_broker_call_started(request)
        data = await self.client.post("/cancel_order", request)
        result = _extract_dict(data)
        result.setdefault("order_id", order_id)
        if result.get("success") is False or result.get("value") is False:
            result.setdefault("status", "rejected")
            result.setdefault("submission_state", "rejected")
            result.setdefault("cancel_outcome", "rejected")
            result["value"] = False
            return result

        deadline = time.monotonic() + _CANCEL_CONFIRM_TIMEOUT_SECONDS
        last_snapshot: Optional[Dict[str, Any]] = None
        while True:
            try:
                snapshot = await self.get_order_status(account, order_id)
            except BigQmtGatewayError:
                snapshot = {}
            actual_order_id = str(snapshot.get("order_id") or "").strip()
            if actual_order_id == order_id:
                last_snapshot = snapshot
                status = str(snapshot.get("status") or "").strip().lower()
                if status in {
                    "canceled",
                    "cancelled",
                    "partly_canceled",
                    "partly_cancelled",
                }:
                    result.update(
                        {
                            "order_id": order_id,
                            "status": status,
                            "submission_state": status,
                            "value": True,
                            "success": True,
                            "cancel_outcome": "cancelled",
                            "last_snapshot": snapshot,
                        }
                    )
                    return result
                if status in {"filled", "rejected", "failed", "error"}:
                    result.update(
                        {
                            "order_id": order_id,
                            "status": status,
                            "submission_state": status,
                            "value": False,
                            "success": False,
                            "cancel_outcome": "not_canceled_already_terminal",
                            "last_snapshot": snapshot,
                        }
                    )
                    return result
            if time.monotonic() >= deadline:
                break
            await asyncio.sleep(
                min(_ORDER_CONFIRM_POLL_INTERVAL_SECONDS, deadline - time.monotonic())
            )

        result.update(
            {
                "order_id": order_id,
                "status": "submit_unknown",
                "submission_state": "submit_unknown",
                "submit_unknown": True,
                "value": False,
                "success": False,
                "cancel_outcome": "unknown",
                "last_snapshot": last_snapshot,
            }
        )
        return result

    def _account_payload(self, account: AccountContext) -> Dict[str, Any]:
        return {
            "account_key": account.config.key or "default",
            "account_id": account.config.account_id,
            "account_type": account.config.account_type,
        }


def build_big_qmt_bundle(config: ServerConfig, router: AccountRouter) -> AdapterBundle:
    gateway_config = load_big_qmt_gateway_config(config)
    client = BigQmtGatewayClient(gateway_config)
    data_adapter = BigQmtDataAdapter(client) if config.enable_data else None
    broker_adapter = BigQmtBrokerAdapter(config, router, client) if config.enable_broker else None
    return AdapterBundle(data_adapter=data_adapter, broker_adapter=broker_adapter)


def _build_action_status(
    server_config: ServerConfig,
) -> Dict[str, Dict[str, Any]]:
    status: Dict[str, Dict[str, Any]] = {}
    for action in _DATA_ACTIONS:
        if not server_config.enable_data:
            status[action] = _status("unavailable", "data module disabled")
        elif action in _POLLING_SUBSCRIPTION_ACTIONS:
            status[action] = _status(
                "degraded",
                "uses server polling over get_current_tick; native big QMT tick callback is not MVP",
            )
        else:
            status[action] = _status("ready", "")
    for action in _BROKER_READ_ACTIONS:
        status[action] = _status(
            "ready" if server_config.enable_broker else "unavailable", "broker module disabled"
        )
    place_state = "ready" if server_config.enable_broker else "unavailable"
    place_reason = "" if place_state == "ready" else "broker module disabled"
    status["broker.place_order"] = _status(place_state, place_reason)
    cancel_state = "ready" if server_config.enable_broker else "unavailable"
    cancel_reason = "" if cancel_state == "ready" else "broker module disabled"
    status["broker.cancel_order"] = _status(cancel_state, cancel_reason)
    status["admin.health"] = _status("ready", "")
    status["admin.print_account"] = _status(
        "ready" if server_config.enable_broker else "unavailable",
        "broker module disabled",
    )
    return status


def _status(state: str, reason: str) -> Dict[str, Any]:
    result: Dict[str, Any] = {"status": state}
    if state != "ready" and reason:
        result["reason"] = reason
    return result


def _health_bool(payload: Dict[str, Any], key: str) -> Optional[bool]:
    if key not in payload:
        return None
    value = payload.get(key)
    if value is None:
        return None
    if isinstance(value, str):
        return value.strip().lower() in ("true", "1", "yes", "on")
    return bool(value)


def _is_dict_payload(value: Any) -> bool:
    return isinstance(value, dict) and value.get("dtype") == "dict" and "value" in value


def _as_dataframe_payload(value: Any) -> Dict:
    if isinstance(value, dict) and value.get("dtype") == "dataframe":
        return value
    if value is None or hasattr(value, "columns"):
        return dataframe_to_payload(value)
    if isinstance(value, dict) and "columns" in value and "records" in value:
        result = dict(value)
        result.setdefault("dtype", "dataframe")
        return result
    rows = _extract_list(value, "records")
    if not rows:
        return {"dtype": "dataframe", "columns": [], "records": []}
    if isinstance(rows[0], dict):
        columns = list(rows[0].keys())
        return {
            "dtype": "dataframe",
            "columns": columns,
            "records": [[row.get(col) for col in columns] for row in rows],
        }
    return {"dtype": "dataframe", "columns": [], "records": rows}


def _extract_dict(value: Any) -> Dict[str, Any]:
    if value is None:
        return {}
    if isinstance(value, dict):
        if value.get("dtype") == "dict" and isinstance(value.get("value"), dict):
            return dict(value.get("value") or {})
        for key in ("value", "account", "order", "status", "data"):
            item = value.get(key)
            if isinstance(item, dict):
                return dict(item)
        return dict(value)
    return {"raw": value}


def _extract_list(value: Any, preferred_key: str) -> List[Any]:
    if value is None:
        return []
    if isinstance(value, list):
        return list(value)
    if isinstance(value, dict):
        for key in (preferred_key, "values", "items", "records", "data"):
            item = value.get(key)
            if isinstance(item, list):
                return list(item)
    return []


def _normalize_trade_day_value(value: Any) -> str:
    if value in (None, ""):
        return ""
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d 00:00:00")
    if isinstance(value, date):
        return value.strftime("%Y-%m-%d 00:00:00")

    text = str(value).strip()
    if not text:
        return ""
    digits = "".join(ch for ch in text if ch.isdigit())
    if len(digits) >= 8:
        yyyy = digits[:4]
        mm = digits[4:6]
        dd = digits[6:8]
        try:
            datetime(int(yyyy), int(mm), int(dd))
            return f"{yyyy}-{mm}-{dd} 00:00:00"
        except ValueError:
            pass
    return text


_MATCHED_SECURITY_KEY = object()


def _canonical_tick_security(value: Any) -> str:
    """将常见 A 股证券代码后缀归一化为统一大写标准串，供行情身份比对使用。

    Args:
        value: 原始证券代码（如 ``510050.SH`` 或 ``510050.XSHG``）。

    Returns:
        str: 归一化后的大写代码串；空值返回空串。
    """

    text = str(value or "").strip().upper()
    if not text:
        return ""
    if text.endswith(".SH"):
        return f"{text[:-3]}.XSHG"
    if text.endswith(".SZ"):
        return f"{text[:-3]}.XSHE"
    if text.endswith(".BJ"):
        return f"{text[:-3]}.XBJG"
    return text


def _assert_tick_security_consistent(
    tick: Dict[str, Any], requested_security: Optional[str]
) -> Optional[str]:
    """核对单条 tick 自带证券身份之间以及与请求证券之间是否一致，禁止错券冒充。

    Args:
        tick: 原始 tick 字典。
        requested_security: 本次请求的证券代码，可为 None。

    Returns:
        Optional[str]: 若 tick 自身携带有效证券身份则返回首个原始身份；否则返回 None。

    Raises:
        ValueError: tick 内部多个证券字段冲突，或与 ``requested_security`` 不一致时抛出。
    """

    observed_pairs = [
        (key, str(tick.get(key)).strip())
        for key in ("security", "sid", "code", "stock_code")
        if tick.get(key) not in (None, "") and str(tick.get(key)).strip()
    ]
    if not observed_pairs:
        return None
    canonical_observed = {_canonical_tick_security(val) for _, val in observed_pairs}
    if len(canonical_observed) > 1:
        raise ValueError(
            f"SECURITY_IDENTITY_MISMATCH: Big QMT 行情内部证券身份冲突: observed={dict(observed_pairs)}"
        )
    only_observed = next(iter(canonical_observed))
    req_canon = _canonical_tick_security(requested_security)
    if req_canon and only_observed != req_canon:
        raise ValueError(
            f"SECURITY_IDENTITY_MISMATCH: Big QMT 行情证券身份不匹配: requested={requested_security} observed={observed_pairs[0][1]}"
        )
    return observed_pairs[0][1]


def _select_tick(value: Any, security: Optional[str]) -> Dict:
    """从 Big QMT 返回结构中精确选取目标证券 tick，禁止在指定证券时回退到其他证券。

    Args:
        value: Big QMT helper 返回的原始字典。
        security: 本次请求的目标证券代码；为 None 时允许取首条 tick。

    Returns:
        Dict: 命中目标证券（含 SH/XSHG 等合法别名）的 tick 字典；未命中时返回空字典。
        若通过映射键精确命中，附带 ``_matched_security_key`` 供后续规范化证明身份来源。
    """

    if value is None:
        return {}
    if isinstance(value, dict):
        if "ticks" in value and isinstance(value["ticks"], dict):
            ticks = value["ticks"]
            if security:
                if isinstance(ticks.get(security), dict):
                    selected = dict(ticks[security])
                    selected[_MATCHED_SECURITY_KEY] = str(security)
                    return selected
                target_canon = _canonical_tick_security(security)
                for key, item in ticks.items():
                    if isinstance(item, dict) and _canonical_tick_security(key) == target_canon:
                        selected = dict(item)
                        selected[_MATCHED_SECURITY_KEY] = str(key)
                        return selected
                return {}
            first = next((item for item in ticks.values() if isinstance(item, dict)), None)
            return dict(first or {})
        if security:
            if isinstance(value.get(security), dict):
                selected = dict(value[security])
                selected[_MATCHED_SECURITY_KEY] = str(security)
                return selected
            target_canon = _canonical_tick_security(security)
            for key, item in value.items():
                if isinstance(item, dict) and _canonical_tick_security(key) == target_canon:
                    selected = dict(item)
                    selected[_MATCHED_SECURITY_KEY] = str(key)
                    return selected
        if "value" in value and isinstance(value["value"], dict):
            return _select_tick(value["value"], security)
        return dict(value)
    return {}


def _first_present(mapping: Dict[str, Any], *keys: str) -> Any:
    for key in keys:
        value = mapping.get(key)
        if value not in (None, ""):
            return value
    return None


def _as_float_or_none(value: Any) -> Optional[float]:
    if value in (None, ""):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _as_float(value: Any, default: float = 0.0) -> float:
    parsed = _as_float_or_none(value)
    return default if parsed is None else parsed


def _normalize_snapshot_tick(tick: Dict[str, Any], security: Optional[str]) -> Dict:
    """规范化快照 tick，先校验证券身份一致性，禁止把其他证券行情改写成请求代码。

    Args:
        tick: 原始快照字典。
        security: 请求的证券代码。

    Returns:
        Dict: 规范化后的快照字典；所有分支均剔除内部私有哨兵键以确保可 JSON/RPC 编码。

    Raises:
        ValueError: tick 自带证券身份冲突或与请求证券不一致时抛出。
    """

    if not tick:
        return {}
    matched_key = tick.get(_MATCHED_SECURITY_KEY)
    observed = _assert_tick_security_consistent(tick, security)
    resolved_sid = observed or matched_key
    last_price = _as_float_or_none(_first_present(tick, "last_price", "lastPrice", "price", "last"))
    if last_price is None:
        cleaned = dict(tick)
        cleaned.pop(_MATCHED_SECURITY_KEY, None)
        if resolved_sid:
            cleaned.setdefault("sid", resolved_sid)
        _preserve_live_observation_fields(cleaned, tick)
        return cleaned
    sid = resolved_sid or security or ""
    dt = _first_present(tick, "dt", "timetag", "datetime", "time")
    value = {"sid": sid, "last_price": last_price, "dt": dt}
    _preserve_live_observation_fields(value, tick)
    return value


def _normalize_live_current_tick(tick: Dict[str, Any], security: Optional[str] = None) -> Dict:
    """规范化实时报价 tick，保留未知停牌状态且禁止为无身份平面报价伪造证券代码。

    Args:
        tick: 原始实时 tick 字典。
        security: 请求的证券代码。

    Returns:
        Dict: 规范化后的实时快照字典；若原始帧缺少停牌字段与状态码则不擅自补 ``paused=False``；
        若平面响应无自身身份字段且非映射键精确命中，则不擅自填入请求代码；
        缺价提前返回前同样先解析已有停牌证据并剔除私有哨兵键。

    Raises:
        ValueError: tick 自带证券身份冲突或与请求证券不一致时抛出。
    """

    if not tick:
        return {}
    matched_key = tick.get(_MATCHED_SECURITY_KEY)
    observed = _assert_tick_security_consistent(tick, security)
    resolved_security = observed or matched_key
    paused = tick.get("paused")
    if paused is None:
        open_int = _first_present(tick, "openInt", "stockStatus")
        if open_int is not None:
            try:
                paused = int(open_int) in (1, 17, 20)
            except (TypeError, ValueError):
                paused = None
    last_price = _as_float_or_none(_first_present(tick, "last_price", "lastPrice", "price", "last"))
    if last_price is None:
        cleaned = dict(tick)
        cleaned.pop(_MATCHED_SECURITY_KEY, None)
        if resolved_security:
            cleaned["security"] = resolved_security
        if paused is not None:
            cleaned["paused"] = bool(paused)
        else:
            cleaned.pop("paused", None)
        _preserve_live_observation_fields(cleaned, tick)
        return cleaned
    value = dict(tick)
    value.pop(_MATCHED_SECURITY_KEY, None)
    update_fields: Dict[str, Any] = {
        "last_price": last_price,
        "high_limit": _as_float(
            _first_present(tick, "high_limit", "highLimit", "UpStopPrice", "up_stop_price")
        ),
        "low_limit": _as_float(
            _first_present(tick, "low_limit", "lowLimit", "DownStopPrice", "down_stop_price")
        ),
    }
    if resolved_security:
        update_fields["security"] = resolved_security
    if paused is not None:
        update_fields["paused"] = bool(paused)
    else:
        value.pop("paused", None)
    value.update(update_fields)
    _preserve_live_observation_fields(value, tick)
    return value


def _preserve_live_observation_fields(target: Dict[str, Any], source: Dict[str, Any]) -> None:
    """把 helper 的来源、双时间、健康和一档盘口证据无损写入规范快照。

    Args:
        target: adapter 正在构造的规范快照。
        source: helper 返回的原始证券快照。

    Returns:
        None: 直接修改 target，不伪造缺失的源时间。
    """

    for name in (
        "source",
        "source_time",
        "received_time",
        "query_completed_time",
        "age_seconds",
        "event_stale",
        "feed_health",
        "bid_volume1",
        "ask_volume1",
    ):
        if name in source:
            target[name] = source[name]
    for scalar, array in (("bid_price1", "bidPrice"), ("ask_price1", "askPrice")):
        raw = source.get(scalar)
        levels = source.get(array)
        if raw in (None, "") and isinstance(levels, (list, tuple)) and levels:
            raw = levels[0]
        value = _as_float_or_none(raw)
        if value is not None and value > 0:
            target[scalar] = value


def _virtual_account_id(payload: Dict[str, Any]) -> str:
    value = (
        payload.get("sub_account_id")
        or payload.get("subAccountId")
        or payload.get("virtual_account_id")
        or payload.get("virtualAccountId")
        or payload.get("virtual_account")
        or ""
    )
    text = str(value or "").strip()
    if "@" in text:
        text = text.split("@", 1)[0].strip()
    return text


def _extract_virtual_account_from_remark(remark: Any) -> str:
    text = str(remark or "").strip()
    if not text:
        return ""
    tokens = [text]
    for separator in ("|", ";", ",", " "):
        expanded = []
        for token in tokens:
            expanded.extend(token.split(separator))
        tokens = expanded
    for token in tokens:
        item = token.strip()
        for prefix in ("sub:", "sub_account_id=", "virtual_account_id=", "sub=", "virtual="):
            if item.startswith(prefix):
                return item[len(prefix) :].strip()
    return ""


def _remark_matches_virtual_account(remark: Any, sub_account_id: str) -> bool:
    sub_account_id = str(sub_account_id or "").strip()
    if not sub_account_id:
        return True
    text = str(remark or "").strip()
    if not text:
        return False
    if text == sub_account_id:
        return True
    extracted = _extract_virtual_account_from_remark(text)
    if extracted and extracted == sub_account_id:
        return True
    return any(
        token in text
        for token in (
            f"sub:{sub_account_id}",
            f"sub_account_id={sub_account_id}",
            f"virtual_account_id={sub_account_id}",
            f"sub={sub_account_id}",
            f"virtual={sub_account_id}",
        )
    )


def _ensure_virtual_account_remark(payload: Dict[str, Any]) -> None:
    sub_account_id = _virtual_account_id(payload)
    if not sub_account_id:
        return
    remark = str(payload.get("order_remark") or payload.get("remark") or "").strip()
    if _remark_matches_virtual_account(remark, sub_account_id):
        payload["order_remark"] = remark
        return
    encoded = f"sub:{sub_account_id}"
    if remark:
        encoded = f"{encoded}|{remark}"
    payload["order_remark"] = encoded
    payload.setdefault("remark", encoded)


def _ensure_gateway_submission_identity(payload: Dict[str, Any]) -> None:
    """为 Big QMT 下单生成可回查且不泄漏原幂等键的强关联标识。

    Args:
        payload: 即将发往 gateway 的下单请求，会原地补充 `qmt_user_order_id`。

    Returns:
        None。

    Side Effects:
        将显式标识或幂等键 SHA-256 摘要收敛为 QMT 支持的 23 字符，
        禁止依赖证券/价格/数量等经济字段。
    """

    existing = str(payload.get("qmt_user_order_id") or "").strip()
    if existing:
        payload["qmt_user_order_id"] = existing[:_QMT_USER_ORDER_ID_MAX_LENGTH]
        return
    idempotency_key = str(payload.get("idempotency_key") or "").strip()
    if not idempotency_key:
        # 直接调用 adapter 的离线/兼容入口不经过 ServerApplication；仍生成一次性强键，
        # 但生产远程写必须由服务端提供可持久化的原 idempotency_key。
        idempotency_key = f"big-qmt-direct-{uuid4().hex}"
        payload["idempotency_key"] = idempotency_key
    digest_length = _QMT_USER_ORDER_ID_MAX_LENGTH - len("BT-")
    digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()[:digest_length]
    payload["qmt_user_order_id"] = f"BT-{digest}"


def _apply_big_qmt_market_price_type(payload: Dict[str, Any]) -> None:
    """把公共沪深市价类型翻译为 BigQMT 原生 ``pr_type``。

    Args:
        payload: 即将发往 helper 的订单载荷；可含公共 ``style`` 和
            ``market_type``，也可已经显式携带数字 ``pr_type``。

    Returns:
        None。

    Raises:
        ValueError: 市价类型不适用于当前沪深市场时抛出，避免静默退化成限价 11。

    Side Effects:
        仅在市价意图且尚无数字原生类型时原地写入 ``pr_type``。
    """

    style = payload.get("style")
    style = style if isinstance(style, dict) else {}
    if payload.get("pr_type") not in (None, "") or payload.get("prType") not in (None, ""):
        return
    if style.get("pr_type") not in (None, "") or style.get("prType") not in (None, ""):
        return
    style_type = str(style.get("type") or "").strip().lower()
    market_type = str(style.get("market_type") or payload.get("market_type") or "").strip().lower()
    if style_type not in {"market", *set(_all_big_qmt_market_types())} and not payload.get(
        "market"
    ):
        return
    if style_type in _all_big_qmt_market_types() and not market_type:
        market_type = style_type
    if not market_type:
        market_type = "opponent_best"

    security = str(
        payload.get("security") or payload.get("stock") or payload.get("stockcode") or ""
    ).strip()
    exchange = _big_qmt_exchange_suffix(security)
    pr_type = _BIG_QMT_MARKET_PRICE_TYPES.get(exchange, {}).get(market_type)
    if pr_type is None:
        raise ValueError(
            "BigQMT 市价类型不适用于当前交易所: " f"security={security or '-'} market_type={market_type or '-'}"
        )
    payload["market_type"] = market_type
    payload["pr_type"] = pr_type


def _all_big_qmt_market_types() -> frozenset:
    """返回 BigQMT 沪深映射支持的公共市价类型集合。

    Returns:
        frozenset: 沪深映射表中所有 canonical 市价类型。
    """

    return frozenset(
        market_type
        for exchange_types in _BIG_QMT_MARKET_PRICE_TYPES.values()
        for market_type in exchange_types
    )


def _big_qmt_exchange_suffix(security: str) -> str:
    """把常用沪深证券后缀规范为 BigQMT 映射键。

    Args:
        security: 带 ``XSHG/XSHE``、``SH/SZ`` 或 ``SSE/SZSE`` 后缀的证券代码。

    Returns:
        str: ``XSHG``、``XSHE`` 或无法识别时的空字符串。
    """

    suffix = str(security or "").rsplit(".", 1)[-1].upper()
    if suffix in {"XSHG", "SH", "SSE"}:
        return "XSHG"
    if suffix in {"XSHE", "SZ", "SZSE"}:
        return "XSHE"
    return ""


def _positive_float(value: Any) -> float:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return 0.0
    if parsed <= 0:
        return 0.0
    return parsed


def _request_order_price(payload: Dict[str, Any]) -> Optional[Any]:
    price = payload.get("price")
    style = payload.get("style")
    if price in (None, "") and isinstance(style, dict):
        price = style.get("price")
    if price in (None, "") and isinstance(style, dict):
        price = style.get("protect_price")
    return price


def _float_close(left: Any, right: Any) -> bool:
    try:
        left_value = float(left)
        right_value = float(right)
    except (TypeError, ValueError):
        return False
    return abs(left_value - right_value) <= max(0.01, abs(right_value) * 0.000001)


def _order_has_order_id(order: Dict[str, Any]) -> bool:
    return bool(str(order.get("order_id") or order.get("order_ref") or "").strip())


def _order_matches_qmt_user_order_id(order: Dict[str, Any], qmt_user_order_id: str) -> bool:
    """核验券商回显的客户键；输入回报和预期键，返回存在精确回显且无冲突的结果。"""
    if not qmt_user_order_id:
        return False
    identity_fields = [order.get("qmt_user_order_id"), order.get("m_strUserOrderId")]
    candidates = [
        order.get("qmt_user_order_id"),
        order.get("order_remark"),
        order.get("remark"),
        order.get("m_strRemark"),
        order.get("m_strUserOrderId"),
    ]
    raw = order.get("raw")
    if isinstance(raw, dict):
        identity_fields.extend([raw.get("qmt_user_order_id"), raw.get("m_strUserOrderId")])
        candidates.extend(
            [
                raw.get("qmt_user_order_id"),
                raw.get("m_strRemark"),
                raw.get("m_strUserOrderId"),
            ]
        )
    if any(
        str(item).strip() != qmt_user_order_id for item in identity_fields if item not in (None, "")
    ):
        return False
    # helper 可补全普通业务备注，但任何位置的非空 BT 客户键都不能相互冲突。
    if any(
        str(item or "").strip().startswith("BT-") and str(item).strip() != qmt_user_order_id
        for item in candidates
    ):
        return False
    return any(str(item or "").strip() == qmt_user_order_id for item in candidates)


def _matches_confirmed_big_qmt_submission(
    order: Dict[str, Any],
    request: Dict[str, Any],
    qmt_user_order_id: str,
    known_order_ids: set,
    submitted_at: Optional[float],
) -> bool:
    """确认 Big QMT 订单具备强身份、方向和安全时间证据。

    Args:
        order: 当前轮询得到的归一化订单。
        request: 原始下单请求。
        qmt_user_order_id: 下单前生成并透传的强关联标识。
        known_order_ids: 下单前已经存在的订单号集合。
        submitted_at: 请求发送前的 wall-clock 时间戳。

    Returns:
        bool: 订单号新出现、强标识、证券/方向/数量和时间证据全部一致时返回 True。
    """

    order_id = str(order.get("order_id") or "").strip()
    if not order_id or order_id in known_order_ids:
        return False
    requested_sub = _virtual_account_id(request)
    reported_sub = _virtual_account_id(order)
    if requested_sub and reported_sub and requested_sub != reported_sub:
        return False
    if not _has_strong_submission_identity(order, request, qmt_user_order_id):
        return False
    if not _order_matches_place_request(order, request):
        return False
    return _order_has_safe_submission_time(order, submitted_at)


def _has_strong_submission_identity(
    order: Dict[str, Any], request: Dict[str, Any], qmt_user_order_id: str
) -> bool:
    """确认强客户键真实回显；仅未使用客户键的旧调用允许精确业务备注匹配。

    Args:
        order: 当前轮询得到的归一化订单。
        request: 原始下单请求。
        qmt_user_order_id: 服务端由幂等键导出的客户标识。

    Returns:
        bool: 客户键无冲突且精确回显，或无客户键的历史调用备注完全相同时返回 True。
    """

    if qmt_user_order_id:
        return _order_matches_qmt_user_order_id(order, qmt_user_order_id)
    request_remark = str(request.get("order_remark") or request.get("remark") or "").strip()
    order_remark = str(order.get("order_remark") or order.get("remark") or "").strip()
    return bool(request_remark and order_remark and request_remark == order_remark)


def _order_has_safe_submission_time(order: Dict[str, Any], submitted_at: Optional[float]) -> bool:
    """校验订单回报时间没有早于本次下单开始，拒绝旧委托误认。

    Args:
        order: 归一化订单事实。
        submitted_at: 请求发送前的 wall-clock 时间戳。

    Returns:
        bool: 找到可解析订单时间，且它没有早于请求前允许的 QMT 时钟偏差时返回 True。
    """

    if submitted_at is None:
        return False
    for key in ("order_time", "insert_time", "datetime", "time", "m_strInsertTime"):
        value = order.get(key)
        parsed = _parse_order_timestamp(value)
        if parsed is not None:
            return parsed >= submitted_at - _ORDER_CONFIRM_MAX_CLOCK_SKEW_SECONDS
    return False


def _parse_order_timestamp(value: Any) -> Optional[float]:
    """解析 gateway 订单时间为 Unix 秒，无法解析则返回 None。

    Args:
        value: epoch 秒/毫秒或 ISO 格式的订单时间。

    Returns:
        Optional[float]: Unix 秒时间戳；格式不可信时为 None。
    """

    if value in (None, ""):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        number = 0.0
    if number > 100000000000:
        return number / 1000.0
    if number > 1000000000:
        return number
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None
    return None


def _order_matches_place_request(order: Dict[str, Any], request: Dict[str, Any]) -> bool:
    """核对订单的证券、方向、数量和限价经济字段。

    Args:
        order: 已通过强订单标识和新订单号检查的柜台订单。
        request: 原始 BigQMT 下单请求。

    Returns:
        bool: 核心经济字段一致时返回 True；市价保护价不与柜台生成价强行比较。
    """

    security = request.get("security") or request.get("stock") or request.get("stockcode")
    if security and order.get("security") != security:
        return False
    request_side = str(request.get("side") or "").strip().upper()
    order_side = str(order.get("side") or order.get("direction") or "").strip().upper()
    if not request_side or request_side != order_side:
        return False
    amount = request.get("amount") or request.get("volume")
    if amount not in (None, ""):
        try:
            if int(order.get("amount") or 0) != int(amount):
                return False
        except (TypeError, ValueError):
            return False
    if not _request_is_market_order(request):
        price = _request_order_price(request)
        order_price = order.get("order_price")
        if order_price in (None, ""):
            order_price = order.get("price")
        if price not in (None, "") and order_price not in (None, "", 0, 0.0):
            if not _float_close(order_price, price):
                return False
    return True


def _request_is_market_order(request: Dict[str, Any]) -> bool:
    """判断请求是否表达公共或原生市价意图。

    Args:
        request: 原始下单请求。

    Returns:
        bool: style、market 标记或原生非 11 价格类型表明市价意图时返回 True。
    """

    style = request.get("style")
    style = style if isinstance(style, dict) else {}
    style_type = str(style.get("type") or "").strip().lower()
    if style_type == "market" or style_type in _all_big_qmt_market_types():
        return True
    if bool(request.get("market")):
        return True
    pr_type = request.get("pr_type")
    if pr_type in (None, ""):
        pr_type = request.get("prType")
    try:
        return pr_type not in (None, "") and int(pr_type) != 11
    except (TypeError, ValueError):
        return False


def _submission_unknown_order(order: Dict[str, Any], warning: str) -> Dict[str, Any]:
    """将未获强确认的 Big QMT 回应转换为 fail-closed 未知态。

    Args:
        order: gateway 初始回包的归一化订单。
        warning: 未确认原因。

    Returns:
        Dict[str, Any]: 保留最小回包字段且标记 `submit_unknown` 的结果。
    """

    result = dict(order)
    result.update(
        {
            "status": "submit_unknown",
            "submission_state": "submit_unknown",
            "submit_unknown": True,
            "timed_out": True,
            "async_tracking": True,
            "warning": warning,
        }
    )
    return result


def _normalize_position(row: Dict[str, Any]) -> Dict[str, Any]:
    """规范化大 QMT 持仓字段并过滤非法行情与成本数值。

    Args:
        row: helper 返回的持仓字典，可包含嵌套 raw 原始字段。

    Returns:
        Dict[str, Any]: 证券身份、数量、平均成本、现价和市值口径统一的持仓。
    """

    item = dict(row)
    raw = item.get("raw") if isinstance(item.get("raw"), dict) else {}
    security = item.get("security") or _security_from_qmt_fields(item)
    if security:
        item["security"] = security
    if "closeable_amount" not in item:
        item["closeable_amount"] = item.get("available") or item.get("m_nCanUseVolume")
    if "amount" not in item:
        item["amount"] = item.get("volume") or item.get("m_nVolume")
    avg_cost = None
    zero_cost = None
    for key in ("m_dAvgOpenPrice", "avg_cost", "cost_basis", "open_price", "m_dOpenPrice"):
        for source in (item, raw):
            value = _as_float_or_none(source.get(key))
            if value is not None and math.isfinite(value) and value >= 0.0:
                if value > 0.0:
                    avg_cost = value
                    break
                zero_cost = value
        if avg_cost is not None:
            break
    if avg_cost is None:
        avg_cost = zero_cost
    item["avg_cost"] = float(avg_cost or 0.0)
    item["cost_basis"] = float(avg_cost or 0.0)
    current_price = None
    for key in ("current_price", "price", "last_price", "m_dLastPrice"):
        for source in (item, raw):
            value = _as_float_or_none(source.get(key))
            if value is not None and math.isfinite(value) and value >= 0.0:
                current_price = value
                break
        if current_price is not None:
            break
    if current_price is not None:
        item["current_price"] = current_price
    market_value = None
    for key in ("market_value", "m_dMarketValue"):
        for source in (item, raw):
            value = _as_float_or_none(source.get(key))
            if value is not None and math.isfinite(value) and value >= 0.0:
                market_value = value
                break
        if market_value is not None:
            break
    if market_value is not None:
        item["market_value"] = market_value
    return item


def _normalize_order(row: Dict[str, Any]) -> Dict[str, Any]:
    """规范化 BigQMT 委托字段，并提升真机 raw 中的方向和委托时间。

    Args:
        row: helper 返回的订单字典，可包含嵌套 ``raw`` 原始字段。

    Returns:
        Dict[str, Any]: 可用于订单确认、撤单确认和公共查询的规范订单。
    """

    item = dict(row)
    raw = item.get("raw") if isinstance(item.get("raw"), dict) else {}
    raw_status = item.get("raw_status")
    if raw_status is None:
        raw_status = (
            item.get("m_nOrderStatus") or item.get("order_status") or raw.get("m_nOrderStatus")
        )
    raw_int = _to_int(raw_status)
    if raw_int is not None:
        item["raw_status"] = raw_int
        item.setdefault("status", _ORDER_STATUS_MAP.get(raw_int, "unknown"))
    if "security" not in item:
        security = _security_from_qmt_fields(item)
        if security:
            item["security"] = security
    item.setdefault(
        "order_id",
        item.get("order_sys_id") or item.get("m_strOrderSysID") or item.get("entrust_no"),
    )
    item.setdefault("filled", item.get("traded") or item.get("m_nTradedVolume"))
    item.setdefault("amount", item.get("volume") or item.get("m_nVolume"))
    item.setdefault("price", item.get("order_price") or item.get("m_dLimitPrice"))
    side = _normalize_big_qmt_order_side(
        item.get("side") or item.get("direction") or item.get("m_nOpType") or raw.get("m_nOpType")
    )
    if side:
        item["side"] = side
        item.setdefault("direction", side)
    order_time = _big_qmt_order_timestamp(item, raw)
    if order_time is not None:
        item.setdefault("order_time", order_time)
    qmt_user_order_id = (
        item.get("qmt_user_order_id")
        or item.get("m_strUserOrderId")
        or raw.get("qmt_user_order_id")
        or raw.get("m_strUserOrderId")
        or raw.get("m_strRemark")
    )
    if qmt_user_order_id:
        item.setdefault("qmt_user_order_id", qmt_user_order_id)
    item.setdefault(
        "order_remark",
        item.get("remark")
        or item.get("m_strRemark")
        or item.get("m_strUserOrderId")
        or raw.get("m_strRemark")
        or raw.get("m_strUserOrderId"),
    )
    if item.get("order_remark") and "remark" not in item:
        item["remark"] = item.get("order_remark")
    sub_account_id = item.get("sub_account_id") or item.get("virtual_account_id")
    if not sub_account_id:
        sub_account_id = _extract_virtual_account_from_remark(
            item.get("order_remark") or item.get("remark")
        )
    if sub_account_id:
        item.setdefault("sub_account_id", sub_account_id)
        item.setdefault("virtual_account_id", sub_account_id)
    return item


def _normalize_big_qmt_order_side(value: Any) -> str:
    """把 QMT 操作类型或文本方向规范为 BUY/SELL。

    Args:
        value: ``m_nOpType`` 数字或买卖方向文本。

    Returns:
        str: ``BUY``、``SELL`` 或无法识别时的空字符串。
    """

    text = str(value or "").strip().upper()
    if text in {"23", "BUY", "B", "买", "买入"}:
        return "BUY"
    if text in {"24", "SELL", "S", "卖", "卖出"}:
        return "SELL"
    return ""


def _big_qmt_order_timestamp(item: Dict[str, Any], raw: Dict[str, Any]) -> Optional[float]:
    """从顶层或 raw 的 QMT 日期时间字段解析委托时间。

    Args:
        item: helper 的规范字段候选。
        raw: helper 保留的 QMT 原始订单字段。

    Returns:
        Optional[float]: 本地时区 Unix 秒；缺失或格式无效时为 None。
    """

    for source in (item, raw):
        date_value = source.get("m_strInsertDate") or source.get("insert_date")
        time_value = source.get("m_strInsertTime") or source.get("insert_time")
        if date_value not in (None, "") and time_value not in (None, ""):
            date_text = "".join(char for char in str(date_value) if char.isdigit())[:8]
            time_text = "".join(char for char in str(time_value) if char.isdigit())[:6]
            if len(date_text) == 8 and len(time_text) == 6:
                try:
                    return datetime.strptime(date_text + time_text, "%Y%m%d%H%M%S").timestamp()
                except ValueError:
                    pass
    for source in (item, raw):
        for key in ("order_time", "datetime", "time"):
            parsed = _parse_order_timestamp(source.get(key))
            if parsed is not None:
                return parsed
    return None


def _big_qmt_trade_datetime(item: Dict[str, Any], raw: Dict[str, Any]) -> str:
    """从顶层或 raw 的 QMT 日期时间字段解析成交时间。

    Args:
        item: helper 的规范字段候选。
        raw: helper 保留的 QMT 原始成交字段。

    Returns:
        str: ``YYYY-MM-DD HH:MM:SS``；缺失或格式无效时为空字符串。
    """

    for source in (item, raw):
        date_value = source.get("m_strTradeDate") or source.get("trade_date")
        time_value = source.get("m_strTradeTime") or source.get("trade_time")
        if date_value not in (None, "") and time_value not in (None, ""):
            date_text = "".join(char for char in str(date_value) if char.isdigit())[:8]
            time_text = "".join(char for char in str(time_value) if char.isdigit())[:6]
            if len(date_text) == 8 and len(time_text) == 6:
                try:
                    parsed = datetime.strptime(date_text + time_text, "%Y%m%d%H%M%S")
                except ValueError:
                    continue
                return parsed.strftime("%Y-%m-%d %H:%M:%S")
    return ""


def _normalize_trade(row: Dict[str, Any]) -> Dict[str, Any]:
    """规范化 BigQMT 成交字段，并提升真机 raw 中的成交时间。

    Args:
        row: helper 返回的成交字典，可包含嵌套 ``raw`` 原始字段。

    Returns:
        Dict[str, Any]: 可用于公共成交查询和 V2 账本同步的规范成交。
    """

    item = dict(row)
    raw = item.get("raw") if isinstance(item.get("raw"), dict) else {}
    if "security" not in item:
        security = _security_from_qmt_fields(item)
        if security:
            item["security"] = security
    item.setdefault("trade_id", item.get("m_strTradeID") or item.get("deal_id"))
    item.setdefault("order_id", item.get("m_strOrderSysID") or item.get("order_sys_id"))
    item.setdefault("amount", item.get("volume") or item.get("m_nVolume"))
    item.setdefault("price", item.get("trade_price") or item.get("m_dTradePrice"))
    trade_time = _big_qmt_trade_datetime(item, raw)
    if trade_time:
        item["trade_time"] = trade_time
        item.setdefault("traded_time", trade_time)
        item.setdefault("time", trade_time)
    item.setdefault(
        "order_remark",
        item.get("remark") or item.get("m_strRemark") or item.get("m_strUserOrderId"),
    )
    if item.get("order_remark") and "remark" not in item:
        item["remark"] = item.get("order_remark")
    sub_account_id = item.get("sub_account_id") or item.get("virtual_account_id")
    if not sub_account_id:
        sub_account_id = _extract_virtual_account_from_remark(
            item.get("order_remark") or item.get("remark")
        )
    if sub_account_id:
        item.setdefault("sub_account_id", sub_account_id)
        item.setdefault("virtual_account_id", sub_account_id)
    return item


def _filter_orders(orders: List[Dict], filters: Dict) -> List[Dict]:
    order_id = filters.get("order_id")
    security = filters.get("security")
    status = filters.get("status")
    sub_account_id = _virtual_account_id(filters)
    if order_id:
        orders = [item for item in orders if str(item.get("order_id")) == str(order_id)]
    if security:
        orders = [item for item in orders if item.get("security") == security]
    if status is not None:
        status_value = getattr(status, "value", status)
        orders = [item for item in orders if str(item.get("status")) == str(status_value)]
    if sub_account_id:
        orders = [
            item
            for item in orders
            if str(item.get("sub_account_id") or item.get("virtual_account_id") or "")
            == sub_account_id
            or _remark_matches_virtual_account(
                item.get("order_remark") or item.get("remark"), sub_account_id
            )
        ]
    return orders


def _gateway_order_filters(filters: Dict) -> Dict[str, Any]:
    result = dict(filters or {})
    for key in (
        "sub_account_id",
        "subAccountId",
        "virtual_account_id",
        "virtualAccountId",
        "virtual_account",
    ):
        result.pop(key, None)
    return result


def _filter_trades(trades: List[Dict], filters: Dict) -> List[Dict]:
    order_id = filters.get("order_id")
    security = filters.get("security")
    sub_account_id = _virtual_account_id(filters)
    if order_id:
        trades = [item for item in trades if str(item.get("order_id")) == str(order_id)]
    if security:
        trades = [item for item in trades if item.get("security") == security]
    if sub_account_id:
        trades = [
            item
            for item in trades
            if str(item.get("sub_account_id") or item.get("virtual_account_id") or "")
            == sub_account_id
            or _remark_matches_virtual_account(
                item.get("order_remark") or item.get("remark"), sub_account_id
            )
        ]
    return trades


def _security_from_qmt_fields(item: Dict[str, Any]) -> Optional[str]:
    code = item.get("stock_code") or item.get("m_strInstrumentID") or item.get("instrument_id")
    exchange = item.get("exchange") or item.get("m_strExchangeID") or item.get("exchange_id")
    if not code:
        return None
    code_text = str(code)
    if "." in code_text:
        return code_text
    exchange_text = str(exchange or "").upper()
    if exchange_text in {"SZ", "XSHE", "SZE"}:
        return f"{code_text}.XSHE"
    if exchange_text in {"SH", "SSE", "XSHG"}:
        return f"{code_text}.XSHG"
    return code_text


def _to_int(value: Any) -> Optional[int]:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


register_adapter("big_qmt", build_big_qmt_bundle)
register_adapter("big-qmt", build_big_qmt_bundle)
