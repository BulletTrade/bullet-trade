"""远程 QMT 数据提供者。

作者：BruceLee
职责：将数据 API 请求转发给 BulletTrade Server，恢复标准数据形状。
输入：行情、日历、证券资料和权益查询参数。
输出：行情与权益明细 DataFrame、交易日、证券资料及实时行情。
上下游：数据 API 经由本模块和远程连接调用服务端数据适配器。
环境约定：使用现有远程连接配置，权益明细需要服务端提供每股事实。
"""

from __future__ import annotations

import ast
import math
import os
from datetime import date, datetime
from typing import Any, Callable, Dict, List, Optional, Set, Union

import numpy as np
import pandas as pd

from .base import CORPORATE_ACTION_COLUMNS, DataProvider
from ...remote import RemoteQmtConnection


_PRICE_FIELD_NAMES = {
    "time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "money",
    "amount",
    "avg",
    "price",
    "highlimit",
    "lowlimit",
    "paused",
    "preclose",
    "pre_close",
    "suspendflag",
    "suspend_flag",
    "openinterest",
    "open_interest",
    "settlementprice",
    "settelementprice",
}

_DIVIDEND_SCHEMA = "big-qmt-dividend-events/v1"
_DIVIDEND_FIELDS = ("cash_per_share", "gift", "transfer", "rights", "rights_price")
_SECURITY_SUFFIXES = {
    "SH": "XSHG",
    "SS": "XSHG",
    "SSE": "XSHG",
    "SZ": "XSHE",
    "SZE": "XSHE",
    "SZSE": "XSHE",
    "BJ": "XBJG",
    "BSE": "XBJG",
}


def _dividend_security(security: str) -> str:
    """输入 QMT 或聚宽证券代码，返回统一市场后缀；非法类型抛出 ValueError。"""
    if not isinstance(security, str) or not security.strip():
        raise ValueError("QMT server 权益事件证券代码无效")
    code, separator, suffix = security.strip().upper().partition(".")
    return f"{code}{separator}{_SECURITY_SUFFIXES.get(suffix, suffix)}"


def _check_dividend_security(event: Dict[str, Any], code: str) -> None:
    """输入权益原始行和请求证券，核对行内已提供的证券标识，无返回值。

    已提供的证券标识无效或与请求证券不一致时抛出 ValueError。
    """
    for field in ("code", "security"):
        if field in event:
            event_code = _dividend_security(event[field])
            expected = code if "." in event_code else code.partition(".")[0]
            if event_code != expected:
                raise ValueError(f"QMT server 权益事件证券不匹配：{code} 与 {event_code}")


def _dividend_number(raw: Any, code: str, field: str) -> float:
    """输入原始字段、证券和字段名，返回有限浮点数；缺失或非法数值抛出 ValueError。"""
    try:
        if isinstance(raw, (bool, np.bool_)):
            raise ValueError("数值字段不能是布尔值")
        value = float(raw)
        if math.isfinite(value):
            return value
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"QMT server 权益金额或比例无效：{code} {field}") from exc
    raise ValueError(f"QMT server 权益金额或比例无效：{code} {field}")


def _dividend_values(
    event: Dict[str, Any], code: str
) -> tuple[float, float, float, float, Optional[float], float]:
    """输入权益行和证券，返回每股金额、送转配比例、配股价及免费系数。

    零配股时价格值可为 None，返回时保留该值。缺少必需字段、数值无效、正配股缺
    价格值或免费倍数非正时抛出 ValueError。
    """
    if not all(field in event for field in _DIVIDEND_FIELDS):
        raise ValueError(f"QMT server 权益事件缺少明细字段，需要支持 {_DIVIDEND_SCHEMA}")
    cash, gift, transfer, rights = (
        _dividend_number(event[field], code, field) for field in _DIVIDEND_FIELDS[:-1]
    )
    price = event["rights_price"]
    if rights or price is not None:
        price = _dividend_number(price, code, "rights_price")
    scale = 1.0 + gift + transfer
    if min(cash, rights) < 0 or (price is not None and price < 0) or not 0 < scale < math.inf:
        raise ValueError(f"QMT server 权益金额或比例无效：{code}")
    return cash, gift, transfer, rights, price, scale


def _dividend_date(raw: Any) -> date:
    """输入权益日期原值，返回自然日；缺失或无效日期抛出 ValueError。"""
    if not isinstance(raw, (str, date, np.datetime64)) or pd.isna(raw):
        raise ValueError("QMT server 权益事件日期无效")
    try:
        day = pd.Timestamp(raw).date()
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("QMT server 权益事件日期无效") from exc
    if pd.isna(day):
        raise ValueError("QMT server 权益事件日期无效")
    return day


def _env(key: str, default: Optional[str] = None) -> Optional[str]:
    return os.environ.get(key, default)


def _restore_payload_index(df: pd.DataFrame, payload: Dict[str, Any]) -> pd.DataFrame:
    """按服务端显式 metadata 恢复 DataFrame 行索引。

    Args:
        df: 已按 wire ``columns`` 和 ``records`` 构造的表。
        payload: QMT server 返回的 dataframe payload。

    Returns:
        pd.DataFrame: 已移除 wire 索引列并恢复原索引的表。

    Raises:
        ValueError: 索引列、层数、类型或 RangeIndex 元数据不一致时抛出。
    """

    raw_columns = payload.get("index_columns") or []
    if not raw_columns:
        return df
    if not isinstance(raw_columns, list) or not all(isinstance(item, str) for item in raw_columns):
        raise ValueError("QMT dataframe index_columns 非法")
    missing = [column for column in raw_columns if column not in df.columns]
    if missing:
        raise ValueError(f"QMT dataframe 缺少显式索引列: {missing}")

    index_names = list(payload.get("index_names") or [])
    if len(index_names) != len(raw_columns):
        raise ValueError("QMT dataframe index_names 与 index_columns 层数不一致")
    index_dtypes = list(payload.get("index_dtypes") or [])
    if index_dtypes and len(index_dtypes) != len(raw_columns):
        raise ValueError("QMT dataframe index_dtypes 与 index_columns 层数不一致")

    arrays: List[Any] = []
    for level, column in enumerate(raw_columns):
        values = df.pop(column)
        dtype = str(index_dtypes[level]) if index_dtypes else ""
        if dtype.startswith("datetime64"):
            values = pd.to_datetime(values, errors="raise")
        elif dtype.startswith("timedelta64"):
            values = pd.to_timedelta(values, errors="raise")
        arrays.append(values)

    index_type = str(payload.get("index_type") or "Index")
    if len(arrays) == 1 and index_type == "RangeIndex":
        range_meta = payload.get("index_range") or {}
        candidate = pd.RangeIndex(
            start=int(range_meta.get("start", 0)),
            stop=int(range_meta.get("stop", 0)),
            step=int(range_meta.get("step", 1)),
            name=index_names[0],
        )
        if candidate.tolist() != arrays[0].tolist():
            raise ValueError("QMT dataframe RangeIndex 元数据与 wire 值不一致")
        df.index = candidate
    elif len(arrays) == 1 and index_type == "DatetimeIndex":
        restored_index = pd.DatetimeIndex(pd.to_datetime(arrays[0], errors="raise"))
        restored_index.name = index_names[0]
        df.index = restored_index
    elif len(arrays) == 1:
        df.index = pd.Index(arrays[0].tolist(), name=index_names[0])
    else:
        df.index = pd.MultiIndex.from_arrays(arrays, names=index_names)
    return df


def _dataframe_from_payload(payload: Dict[str, Any]) -> pd.DataFrame:
    """把 QMT server 的 dataframe payload 无损恢复为 DataFrame。

    Args:
        payload: server 返回的 dataframe wire 字典。

    Returns:
        pd.DataFrame: 已恢复显式行索引与 MultiIndex 列的表；非 dataframe 返回空表。

    Raises:
        ValueError: wire 列数或索引/列 metadata 不一致时抛出。
    """

    if not payload or payload.get("dtype") != "dataframe":
        return pd.DataFrame()
    wire_columns = list(payload.get("columns") or [])
    records = payload.get("records") or []
    df = pd.DataFrame(records, columns=wire_columns)
    df = _restore_payload_index(df, payload)

    column_tuples = payload.get("column_tuples") or None
    if column_tuples:
        if len(column_tuples) != len(df.columns):
            raise ValueError("QMT dataframe column_tuples 与数据列数不一致")
        df.columns = _multiindex_from_payload_columns(
            column_tuples, payload.get("column_index_names")
        )
    else:
        df.columns = _parse_legacy_tuple_columns(list(df.columns))
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = _normalise_price_multiindex_columns(df.columns)
    return df


def _price_field_tokens(values) -> Set[str]:
    return {str(value).replace(" ", "").replace("_", "").lower() for value in values}


def _normalise_price_multiindex_columns(columns: pd.MultiIndex) -> pd.MultiIndex:
    if columns.nlevels != 2:
        return columns
    level0 = _price_field_tokens(columns.get_level_values(0))
    level1 = _price_field_tokens(columns.get_level_values(1))
    if (level1 & _PRICE_FIELD_NAMES) and not (level0 & _PRICE_FIELD_NAMES):
        columns = columns.swaplevel(0, 1)
        columns.names = ["field", "code"]
    elif (level0 & _PRICE_FIELD_NAMES) and not (level1 & _PRICE_FIELD_NAMES):
        columns.names = ["field", "code"]
    return columns


def _multiindex_from_payload_columns(column_tuples, names) -> pd.MultiIndex:
    tuples = [tuple(items) for items in column_tuples]
    index = pd.MultiIndex.from_tuples(tuples)
    if names and len(names) == index.nlevels:
        index.names = list(names)
    return index


def _parse_legacy_tuple_columns(columns):
    parsed = []
    for column in columns:
        if not isinstance(column, str) or not column.startswith("("):
            return columns
        try:
            value = ast.literal_eval(column)
        except Exception:
            return columns
        if not isinstance(value, tuple) or len(value) != 2:
            return columns
        parsed.append(value)
    return pd.MultiIndex.from_tuples(parsed) if parsed else columns


class RemoteQmtProvider(DataProvider):
    """
    通过 TCP 远程访问 bullet-trade server 的数据提供者。
    """

    name = "qmt-remote"
    requires_live_data = True

    def __init__(self, config: Optional[Dict[str, Any]] = None) -> None:
        self.config = config or {}
        host = self.config.get("host") or _env("QMT_SERVER_HOST", "127.0.0.1")
        port = int(self.config.get("port") or _env("QMT_SERVER_PORT", 58620))
        token = self.config.get("token") or _env("QMT_SERVER_TOKEN")
        if not token:
            raise RuntimeError("缺少 QMT_SERVER_TOKEN，用于鉴权远程 server")
        tls_cert = self.config.get("tls_cert") or _env("QMT_SERVER_TLS_CERT")
        tls_enabled = bool(tls_cert)
        self._connection = RemoteQmtConnection(
            host, port, token, tls_cert=tls_cert, tls_enabled=tls_enabled
        )
        self._connection.add_event_listener("tick", self._handle_tick_event)
        self._connection.start()
        self._subscription_key = "remote-provider"
        self._tick_callback: Optional[Callable[..., None]] = None
        self._tick_context: Optional[Any] = None

    def close(self) -> None:
        """无输入返回；关闭本 Provider 自己创建的远程行情连接，不发送撤单/交易或关闭服务器。

        用于连接配置修订或拥有者退出时回收本地线程；底层 close 可重复调用。
        不触碰其他 Provider/Broker 实例，也不修改远端账户和订阅之外的业务状态。
        """
        self._connection.close()

    def get_price(
        self,
        security: Union[str, List[str]],
        start_date: Optional[Union[str, datetime]] = None,
        end_date: Optional[Union[str, datetime]] = None,
        frequency: str = "daily",
        fields: Optional[List[str]] = None,
        skip_paused: bool = False,
        fq: str = "pre",
        count: Optional[int] = None,
        panel: bool = True,
        fill_paused: bool = True,
        pre_factor_ref_date: Optional[Union[str, datetime]] = None,
        prefer_engine: bool = False,
        force_no_engine: bool = False,
    ) -> pd.DataFrame:
        """编码历史行情请求并恢复远端结果，不在客户端复权或聚合。

        参数包含证券、起止时间、周期、字段、停牌/形状选项、复权方式及参考日；
        prefer_engine 和 force_no_engine 保留兼容，不发送给远端。
        返回远端协议恢复的 DataFrame；副作用仅为一次 data.history 请求，
        请求或解码异常直接向上传播。分钟及原生 1h 的 datetime 保留时分秒。
        """

        def _keeps_intraday_time(value: str) -> bool:
            """判断周期编码是否保留日内时间；输入周期，返回布尔值，无副作用。"""
            freq = str(value or "").strip().lower()
            if freq == "1h":
                return True
            if "minute" in freq or "min" in freq:
                return True
            return freq.endswith("m") and freq[:-1].isdigit()

        def _str_format(date_obj):
            """按请求周期编码 datetime；输入日期对象，返回字符串或原值，无副作用。"""
            if date_obj and isinstance(date_obj, datetime):
                return date_obj.strftime(
                    "%Y-%m-%d %H:%M:%S" if _keeps_intraday_time(frequency) else "%Y-%m-%d"
                )
            return date_obj

        payload = {
            "security": security,
            "start": _str_format(start_date),
            "end": _str_format(end_date),
            "frequency": frequency,
            "fields": fields,
            "skip_paused": skip_paused,
            "fq": fq,
            "count": count,
            "panel": panel,
            "fill_paused": fill_paused,
            "pre_factor_ref_date": _str_format(pre_factor_ref_date),
        }

        resp = self._connection.request("data.history", payload)
        return _dataframe_from_payload(resp)

    def get_trade_days(
        self,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        count: Optional[int] = None,
    ) -> List[pd.Timestamp]:
        payload = {"start": start_date, "end": end_date, "count": count}
        resp = self._connection.request("data.trade_days", payload)
        values = resp.get("value") or resp.get("values") or []
        return [pd.to_datetime(v) for v in values]

    def get_trade_day(self, security: Union[str, List[str]], query_dt: Union[str, datetime]) -> Any:
        try:
            trade_days = self.get_trade_days(end_date=query_dt, count=1)
        except Exception:
            trade_days = []
        if not trade_days:
            last_day = None
        else:
            last_value = trade_days[-1]
            try:
                last_day = pd.to_datetime(last_value).date()
            except Exception:
                last_day = last_value
        if isinstance(security, (list, tuple, set)):
            securities = list(security)
        else:
            securities = [security]
        return {str(sec): last_day for sec in securities}

    def get_all_securities(
        self, types: Union[str, List[str]] = "stock", date: Optional[str] = None
    ) -> pd.DataFrame:
        payload = {"types": types, "date": date}
        resp = self._connection.request("data.get_all_securities", payload)
        return _dataframe_from_payload(resp)

    def get_index_stocks(self, index_symbol: str, date: Optional[str] = None) -> List[str]:
        payload = {"index_symbol": index_symbol, "date": date}
        resp = self._connection.request("data.get_index_stocks", payload)
        return resp.get("values") or []

    def get_split_dividend(
        self,
        security: str,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """输入证券代码及可选日期区间，返回供引擎使用的权益事件列表。

        经远程连接执行只读请求，日期恢复为自然日，份额系数仅计免费送转。
        事件列表不明确、日期或证券标识无效、金额不合法或免费系数无法核验时抛出
        ValueError。远程连接异常原样传播。
        """
        payload = {"security": security, "start": start_date, "end": end_date}
        resp = self._connection.request("data.get_split_dividend", payload)
        if not isinstance(resp, dict) or not isinstance(resp.get("events"), list):
            raise ValueError("QMT server 未返回明确的权益事件列表")
        code = _dividend_security(security)
        records = []
        for event in resp["events"]:
            if not isinstance(event, dict):
                raise ValueError("QMT server 权益事件格式无效")
            _check_dividend_security(event, code)
            day = _dividend_date(event.get("date"))
            if resp.get("schema") == _DIVIDEND_SCHEMA or any(
                field in event for field in _DIVIDEND_FIELDS
            ):
                cash, _, _, _, _, scale = _dividend_values(event, code)
                per_base = _dividend_number(event.get("per_base"), code, "per_base")
                if per_base <= 0 or not per_base.is_integer() or not math.isfinite(cash * per_base):
                    raise ValueError(f"QMT server 权益金额或比例无效：{code}")
                records.append(
                    {**event, "date": day, "scale_factor": scale, "bonus_pre_tax": cash * per_base}
                )
            else:
                if _dividend_number(event.get("scale_factor"), code, "scale_factor") != 1:
                    raise ValueError("QMT server 旧版权益事件无法核验免费送转比例")
                cash = _dividend_number(event.get("bonus_pre_tax"), code, "bonus_pre_tax")
                per_base = _dividend_number(event.get("per_base"), code, "per_base")
                if cash < 0 or per_base <= 0 or not per_base.is_integer():
                    raise ValueError(f"QMT server 权益金额或比例无效：{code}")
                records.append({**event, "date": day})
        return records

    def get_corporate_actions_detail(
        self, security: str, start_date=None, end_date=None
    ) -> pd.DataFrame:
        """输入证券与可选除权日闭区间，返回大 QMT 的每股或每份权益明细表。

        经远程连接执行只读请求。响应缺少明确事件列表、空列表缺少有效 schema、明细
        缺字段或日期、证券标识、数值无效时抛出 ValueError。远程连接异常原样传播。
        """
        start = _dividend_date(start_date) if start_date is not None else None
        end = _dividend_date(end_date) if end_date is not None else None
        payload = {
            "security": security,
            "start": start.isoformat() if start is not None else None,
            "end": end.isoformat() if end is not None else None,
        }
        resp = self._connection.request("data.get_split_dividend", payload)
        if not isinstance(resp, dict) or not isinstance(resp.get("events"), list):
            raise ValueError("QMT server 未返回明确的权益事件列表")
        if not resp["events"] and resp.get("schema") != _DIVIDEND_SCHEMA:
            raise ValueError("QMT server 空权益明细缺少明确的 schema")
        code = _dividend_security(security)
        records = []
        for event in resp["events"]:
            if not isinstance(event, dict):
                raise ValueError("QMT server 权益事件格式无效")
            _check_dividend_security(event, code)
            cash, gift, transfer, rights, price, scale = _dividend_values(event, code)
            day = _dividend_date(event.get("date"))
            if (start is not None and day < start) or (end is not None and day > end):
                continue
            records.append(
                {
                    "canonical_code": code,
                    "action_date": day,
                    "ex_date": day,
                    **{
                        field: None if event.get(field) is None else _dividend_date(event[field])
                        for field in ("announcement_date", "record_date", "payment_date")
                    },
                    "action_type": "rights" if rights > 0 else "dividend" if cash > 0 else "split",
                    "bonus_pre_tax": cash,
                    "share_bonus_ratio": gift,
                    "share_transfer_ratio": transfer,
                    "rights_issue_ratio": rights,
                    "rights_issue_price": price,
                    "scale_factor": scale,
                    "source_name": self.name,
                }
            )
        return pd.DataFrame.from_records(records, columns=CORPORATE_ACTION_COLUMNS)

    def get_security_info(
        self,
        security: str,
        date: Optional[Union[str, datetime]] = None,
    ) -> Dict[str, Any]:
        payload = {"security": security, "date": date}
        resp = self._connection.request("data.security_info", payload)
        if not isinstance(resp, dict):
            return {}
        value = resp.get("value")
        if isinstance(value, dict) and value:
            result = dict(value)
            result.update(
                {
                    key: item
                    for key, item in resp.items()
                    if key not in {"dtype", "value"} and item is not None
                }
            )
            return result
        return {
            key: item
            for key, item in resp.items()
            if key not in {"dtype", "value"} and item is not None
        }

    def set_tick_callback(
        self,
        callback: Callable[..., None],
        context: Optional[Any] = None,
    ) -> None:
        """注册标准 provider tick 回调，并兼容旧版显式上下文。

        Args:
            callback: LiveEngine 使用 ``callback(tick)``；旧 Core API 可使用
                ``callback(context, tick)``。
            context: 旧版调用方绑定的上下文；省略时按标准单参数合同分发。

        Returns:
            None: 仅更新内存中的回调和可选上下文。

        Side Effects:
            后续远程 tick 事件会同步调用已注册回调。
        """

        self._tick_callback = callback
        self._tick_context = context

    def subscribe_ticks(self, symbols: List[str]) -> Dict:
        return self._connection.subscribe(self._subscription_key, symbols)

    def unsubscribe_ticks(self, symbols: Optional[List[str]] = None) -> Dict:
        return self._connection.unsubscribe(self._subscription_key, symbols)

    def get_current_tick(
        self,
        security: str,
        dt: Optional[Union[str, datetime]] = None,
        df: bool = False,
    ) -> Dict[str, Any]:
        _ = dt, df
        payload = {"security": security}
        resp = self._connection.request("data.snapshot", payload)
        return resp or {}

    def get_live_current(self, security: str) -> Dict[str, Any]:
        """通过远端实时行情合同获取目标证券的当前数据。

        Args:
            security: 标准化或兼容格式的证券代码。

        Returns:
            Dict[str, Any]: 服务端 ``data.live_current`` 返回的当前行情字段；
            空响应规范化为空字典。

        Raises:
            Exception: 远端请求失败时原样抛出，禁止回退到弱快照语义。
        """

        payload = {"security": security}
        resp = self._connection.request("data.live_current", payload)
        return resp or {}

    def _handle_tick_event(self, payload: Dict[str, Any]) -> None:
        """规范化远程 tick 事件并按新旧回调合同安全分发。

        Args:
            payload: 远程连接推送的原始 tick 字典。

        Returns:
            None: 无回调、缺证券代码或回调异常时静默返回。

        Side Effects:
            有显式旧版上下文时调用 ``callback(context, tick)``，否则调用
            ``callback(tick)``。
        """

        callback = self._tick_callback
        if not callback:
            return
        symbol = payload.get("symbol") or payload.get("sid")
        if not symbol:
            return
        tick = {
            "sid": self._to_jq_code(symbol),
            "last_price": payload.get("last_price") or payload.get("lastPrice"),
            "dt": payload.get("dt") or payload.get("time"),
        }
        try:
            if self._tick_context is None:
                callback(tick)
            else:
                callback(self._tick_context, tick)
        except Exception:
            pass

    @staticmethod
    def _to_jq_code(symbol: str) -> str:
        if symbol.endswith(".SZ"):
            return symbol.replace(".SZ", ".XSHE")
        if symbol.endswith(".SH"):
            return symbol.replace(".SH", ".XSHG")
        return symbol
