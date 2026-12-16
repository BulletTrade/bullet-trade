"""聚宽研究 RPC 数据提供者。作者 BruceLee。

根据 client.private.json（或 JQ_FIXED_RPC_CONFIG）建立 mTLS 通道，也可用
host、port 和 authkey 连接传统 TCP 服务。将研究端的行情、日历、证券资料和
权益表转换成 BulletTrade 数据接口所需的 DataFrame、记录或日期列表。
"""

from __future__ import annotations

import gzip
import io
import json
import os
import pickle
import socket
import ssl
import struct
import sys
import threading
import time
import types
import warnings
from datetime import date as Date, datetime
from multiprocessing.connection import answer_challenge, deliver_challenge
from pathlib import Path

import numpy as np
import pandas as pd

from ..pickle_compat import install_pickle_compat_shims
from .base import CORPORATE_ACTION_COLUMNS, DataProvider, _per_share_from_ten

__all__ = ["JQDataRpcProvider"]

_HANDSHAKE_LIMIT = 65536
_FRAME_LIMIT = 128 * 1024 * 1024
_DECOMPRESSED_LIMIT = 256 * 1024 * 1024
_DEFAULT_TIMEOUT = 60
_MARKET_CHANNEL = {"module": "market", "version": "v1", "mode": "raw"}

try:
    from numpy.exceptions import VisibleDeprecationWarning
except ImportError:
    from numpy import VisibleDeprecationWarning


def _restore_security_code(code):
    """接收 pickle 中的标的代码 code，返回只含该代码的证券资料字典。"""
    return {"code": code}


class _RpcUnpickler(pickle.Unpickler):
    """兼容只记录代码、依赖聚宽研究运行环境重建的 Security 对象。"""

    def find_class(self, module, name):
        """根据模块名 module 和对象名 name 返回 pickle 所需的全局对象。

        聚宽的证券查找函数用本地代码还原函数替代。其他对象加载失败时抛出
        ImportError 或 AttributeError。
        """
        if (module, name) == ("jqdata.models.security", "security_by_code"):
            return _restore_security_code
        return super().find_class(module, name)


def _pickle_loads(data):
    """接收已解压的响应字节 data，安装兼容模块别名并返回还原后的对象。

    字节超过上限时抛出 ValueError，损坏或不兼容的数据抛出反序列化异常。
    """
    if len(data) > _DECOMPRESSED_LIMIT:
        raise ValueError("聚宽 RPC 响应解压后超过 256 MiB 上限")
    install_pickle_compat_shims()
    if "_mysql_exceptions" not in sys.modules:
        module = types.ModuleType("_mysql_exceptions")
        for name in (
            "Warning",
            "Error",
            "InterfaceError",
            "DatabaseError",
            "DataError",
            "OperationalError",
            "IntegrityError",
            "InternalError",
            "ProgrammingError",
            "NotSupportedError",
        ):
            setattr(module, name, type(name, (Exception,), {"__module__": module.__name__}))
        sys.modules.setdefault(module.__name__, module)
    with warnings.catch_warnings():
        warnings.filterwarnings(
            "ignore",
            message=r"dtype\(\): align should be passed as Python or NumPy boolean.*",
            category=VisibleDeprecationWarning,
        )
        return _RpcUnpickler(io.BytesIO(data)).load()


def _normalize_payload(value):
    """递归转换请求参数 value，返回远端可读取的 Python 值。

    pandas 时间保留时区并转换到 datetime 的微秒精度，自引用容器会触发 RecursionError。
    """
    if isinstance(value, np.generic):
        return _normalize_payload(value.item())
    if isinstance(value, np.ndarray):
        return _normalize_payload(value.tolist())
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime(warn=False)
    if isinstance(value, dict):
        return {key: _normalize_payload(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return type(value)(_normalize_payload(item) for item in value)
    return value


class _SocketConnection:
    """封装已打开的套接字，提供按截止时间精确读取字节和关闭连接的操作。"""

    def __init__(self, sock):
        """接管已打开的套接字 sock，返回 None。"""
        self._sock = sock

    def _set_timeout(self, deadline):
        """将单调时钟截止时间 deadline 设为套接字剩余超时，返回 None。

        输入 None 时取消超时，截止时间已过时抛出 TimeoutError，套接字设置失败抛出 OSError。
        """
        remaining = None if deadline is None else deadline - time.monotonic()
        if remaining is not None and remaining <= 0:
            raise TimeoutError("聚宽 RPC 传输超时")
        self._sock.settimeout(remaining)

    def _read_exact(self, size, deadline):
        """在截止时间 deadline 前返回恰好 size 字节。

        deadline 为 None 时阻塞读取。对端提前关闭抛出 EOFError，超时抛出 TimeoutError，
        其他套接字读取错误抛出 OSError。
        """
        data = bytearray()
        while len(data) < size:
            self._set_timeout(deadline)
            try:
                chunk = self._sock.recv(min(size - len(data), 65536))
            except socket.timeout as exc:
                raise TimeoutError("聚宽 RPC 接收超时") from exc
            if not chunk:
                raise EOFError("聚宽 RPC 对端关闭了连接")
            data.extend(chunk)
        return bytes(data)

    def _send_all(self, data):
        """在当前套接字的超时设置下发送 data，返回 None。

        写入失败时抛出 OSError，超时时统一抛出 TimeoutError。
        """
        try:
            self._sock.sendall(data)
        except socket.timeout as exc:
            raise TimeoutError("聚宽 RPC 发送超时") from exc

    def close(self):
        """释放此实例接管的套接字，返回 None，系统关闭失败时抛出 OSError。"""
        self._sock.close()


class _TlsConnection(_SocketConnection):
    """在已验证的 TLS 套接字上收发带 8 字节大端长度头的消息。"""

    def send(self, payload, timeout):
        """在 timeout 秒内发送带长度头的字节 payload，返回 None。

        非正 timeout 使用阻塞写入。超长帧抛出 ValueError，超时抛出 TimeoutError，
        其他写入错误抛出 OSError。
        """
        if len(payload) > _FRAME_LIMIT:
            raise ValueError("聚宽 RPC 请求帧长度超限")
        self._sock.settimeout(timeout if timeout > 0 else None)
        self._send_all(struct.pack("!Q", len(payload)) + payload)

    def read_handshake(self, timeout):
        """在 timeout 秒内读取单行握手回执，返回解析后的 JSON 对象。

        后续二进制帧仍留在套接字中。超长或无效的回执抛出 ValueError，
        对端关闭抛出 EOFError，超时抛出 TimeoutError，其他读取错误抛出 OSError。
        """
        deadline = time.monotonic() + timeout
        line = bytearray()
        while len(line) < _HANDSHAKE_LIMIT:
            byte = self._read_exact(1, deadline)
            line.extend(byte)
            if byte == b"\n":
                return json.loads(line)
        raise ValueError("聚宽 RPC 握手回执长度超限")

    def recv(self, timeout):
        """在 timeout 秒内返回 TLS 响应帧的字节负载。

        非正 timeout 使用阻塞读取。超长帧或读取失败抛出 OSError，
        对端提前关闭抛出 EOFError，超时抛出 TimeoutError。
        """
        deadline = time.monotonic() + timeout if timeout > 0 else None
        (length,) = struct.unpack("!Q", self._read_exact(8, deadline))
        if length > _FRAME_LIMIT:
            raise OSError("聚宽 RPC 响应帧长度超限")
        return self._read_exact(length, deadline)


class _LegacyConnection(_SocketConnection):
    """按 multiprocessing TCP 协议认证，并收发包裹在 pickle 中的字节负载。"""

    def authenticate(self, authkey, deadline):
        """用字节密钥 authkey 在单调时钟截止时间 deadline 前完成双向认证，返回 None。

        标准库负责兼容旧版 HMAC-MD5。密钥类型错误抛出 ValueError，签名不匹配
        抛出 AuthenticationError，无效挑战可能触发协议异常。对端关闭抛出 EOFError，
        超时抛出 TimeoutError，其他套接字错误抛出 OSError。
        """
        self._auth_deadline = deadline
        answer_challenge(self, authkey)
        deliver_challenge(self, authkey)

    def _send_frame(self, payload, deadline):
        """在单调时钟截止时间 deadline 前发送带传统长度头的字节 payload，返回 None。

        超长帧抛出 ValueError，超时抛出 TimeoutError，其他写入错误抛出 OSError。
        """
        if len(payload) > _FRAME_LIMIT:
            raise ValueError("聚宽 RPC 请求帧长度超限")
        self._set_timeout(deadline)
        self._send_all(struct.pack("!i", len(payload)) + payload)

    def _recv_frame(self, deadline, limit):
        """在单调时钟截止时间 deadline 前返回不大于 limit 字节的传统帧负载。

        无效长度抛出 ValueError，对端关闭抛出 EOFError，
        超时抛出 TimeoutError，其他读取错误抛出 OSError。
        """
        (length,) = struct.unpack("!i", self._read_exact(4, deadline))
        if length == -1:
            (length,) = struct.unpack("!Q", self._read_exact(8, deadline))
        if not 0 <= length <= limit:
            raise ValueError("聚宽 RPC 响应帧长度非法或超限")
        return self._read_exact(length, deadline)

    def send_bytes(self, payload):
        """在认证截止时间前发送原始字节 payload，返回 None。

        超长帧抛出 ValueError，超时抛出 TimeoutError，其他写入错误抛出 OSError。
        """
        self._send_frame(payload, self._auth_deadline)

    def recv_bytes(self, maxlength):
        """在认证截止时间前返回长度不超过 maxlength 的原始帧字节。

        无效长度抛出 ValueError，对端关闭抛出 EOFError，
        超时抛出 TimeoutError，其他读取错误抛出 OSError。
        """
        return self._recv_frame(self._auth_deadline, maxlength)

    def send(self, payload, timeout):
        """在 timeout 秒内发送 multiprocessing pickle 编码的字节 payload，返回 None。

        非正 timeout 使用默认时限。超长帧抛出 ValueError，超时抛出 TimeoutError，
        其他写入错误抛出 OSError。
        """
        deadline = time.monotonic() + (timeout if timeout > 0 else _DEFAULT_TIMEOUT)
        self._send_frame(pickle.dumps(payload), deadline)

    def recv(self, timeout):
        """在 timeout 秒内读取整帧并返回其中的字节对象。

        非正 timeout 使用默认时限。超时抛出 TimeoutError，对端关闭抛出 EOFError，
        无效帧或响应类型错误抛出 ValueError 或反序列化异常。
        """
        deadline = time.monotonic() + (timeout if timeout > 0 else _DEFAULT_TIMEOUT)
        frame = self._recv_frame(deadline, _FRAME_LIMIT)
        try:
            payload = pickle.loads(frame)
        except EOFError as exc:
            raise ValueError("聚宽 RPC 传统 TCP 响应帧缺少完整的 pickle 对象") from exc
        if not isinstance(payload, bytes):
            raise ValueError("聚宽 RPC 传统 TCP 响应必须是字节对象")
        return payload


class _RpcTransport:
    """维护一条聚宽 RPC 连接并串行执行完整的请求与响应。"""

    def __init__(self, config=None):
        """保存可选的 config 字典并初始化连接状态，返回 None。

        配置数值无法解析或重试次数为负时抛出 ValueError，配置类型错误抛出 TypeError。
        实际建连延迟到认证或查询。
        """
        self._rpc_config = dict(config or {})
        if "fixed_rpc_config" in self._rpc_config:
            self.fixed_rpc_config = self._rpc_config.get("fixed_rpc_config") or None
        elif any(self._rpc_config.get(key) for key in ("host", "port", "authkey")):
            self.fixed_rpc_config = None
        else:
            self.fixed_rpc_config = os.environ.get("JQ_FIXED_RPC_CONFIG") or None
        self.recv_timeout = float(self._rpc_config.get("recv_timeout", _DEFAULT_TIMEOUT))
        self.max_retries = int(self._rpc_config.get("max_retries", 2))
        if self.max_retries < 0:
            raise ValueError("聚宽 RPC max_retries 必须非负")
        self._connection = None
        self._lock = threading.RLock()
        self.globals = {}

    def _open_connection(self):
        """按实例配置建立并返回通过认证的 TCP 或 mTLS 通道。

        读取实例的服务地址和认证配置。配置、认证、网络和握手异常直接抛出，
        已打开的失败连接随即关闭。
        """
        if not self.fixed_rpc_config:
            config = self._rpc_config
            if not all(config.get(key) for key in ("host", "port", "authkey")):
                raise ValueError("聚宽 RPC 需要 fixed_rpc_config 或 host、port、authkey")
            authkey = config["authkey"]
            if isinstance(authkey, str):
                authkey = authkey.encode("utf-8")
            timeout = self.recv_timeout if self.recv_timeout > 0 else _DEFAULT_TIMEOUT
            deadline = time.monotonic() + timeout
            sock = socket.create_connection((config["host"], int(config["port"])), timeout=timeout)
            connection = _LegacyConnection(sock)
            try:
                connection.authenticate(authkey, deadline)
            except BaseException:
                connection.close()
                raise
            return connection

        config = json.loads(Path(self.fixed_rpc_config).expanduser().read_text(encoding="utf-8"))
        host = config["host"]
        timeout = float(config.get("timeout", 100))
        if timeout <= 0:
            raise ValueError("聚宽 RPC mTLS 握手 timeout 必须为正")
        ctx = ssl.create_default_context(cafile=config["ca"])
        ctx.load_cert_chain(config["cert"], config["key"])
        raw = socket.create_connection((host, int(config.get("port", 80))), timeout=timeout)
        try:
            sock = ctx.wrap_socket(raw, server_hostname=config.get("server_name") or host)
        except BaseException:
            raw.close()
            raise
        connection = _TlsConnection(sock)
        try:
            sock.settimeout(timeout)
            request = {"kind": "open", "account": config["account"], **_MARKET_CHANNEL}
            sock.sendall(
                json.dumps(request, ensure_ascii=True, allow_nan=False).encode("utf-8") + b"\n"
            )
            reply = connection.read_handshake(timeout)
            if not isinstance(reply, dict) or reply.get("ok") is not True:
                reason = (
                    (reply.get("error") or reply.get("reason")) if isinstance(reply, dict) else None
                )
                detail = f"（{str(reason)[:200]}）" if reason else ""
                raise RuntimeError(f"聚宽 RPC market raw 握手被拒绝{detail}")
            if any(reply.get(key) != value for key, value in _MARKET_CHANNEL.items()):
                raise ValueError("聚宽 RPC market raw 握手回执不匹配")
        except BaseException:
            connection.close()
            raise
        return connection

    def _exchange(self, payload):
        """发送已序列化的请求 payload，返回解压和反序列化后的响应对象。

        传输失败抛出底层异常；解压大小超限或响应内容提前结束时抛出 ValueError。
        """
        connection = self._connection
        connection.send(payload, self.recv_timeout)
        response = connection.recv(self.recv_timeout)
        try:
            with gzip.GzipFile(fileobj=io.BytesIO(response), mode="rb") as compressed:
                decoded = compressed.read(_DECOMPRESSED_LIMIT + 1)
            return _pickle_loads(decoded)
        except EOFError as exc:
            raise ValueError("聚宽 RPC 响应内容不完整") from exc

    def _load_globals(self):
        """在刚建立的连接中读取并保存公开方法清单，返回 None。

        传输异常原样抛出，服务报错或清单格式无效时抛出 RuntimeError。
        """
        available = self._exchange(pickle.dumps(("get_globals", (), {}), protocol=4))
        if isinstance(available, Exception):
            raise RuntimeError("聚宽 RPC 无法获取远端方法清单") from available
        if not isinstance(available, dict):
            raise RuntimeError("聚宽 RPC 远端方法清单格式错误")
        self.globals = available

    def auth(self, user=None, pwd=None, host=None, port=None):
        """按通道配置认证并加载方法清单，返回 None。

        首次认证传统 TCP 时可用 host 和 port 覆盖地址，user 和 pwd 保留接口兼容。
        配置、认证、连接或方法清单读取失败时抛出相应异常。
        """
        with self._lock:
            if self._connection is None and not self.fixed_rpc_config:
                if host is not None:
                    self._rpc_config["host"] = host
                if port is not None:
                    self._rpc_config["port"] = port
            self._request(None)

    def _request(self, payload):
        """按需建连并执行已序列化的 payload，返回远端对象。payload 为 None 时只认证。

        建连的网络错误、收发时的 EOFError 或连接重置可以重试。
        纯认证返回 None。请求发出后超时会关闭连接并抛出 TimeoutError，
        其他错误或重试耗尽时抛出对应异常。
        """
        for attempt in range(self.max_retries + 1):
            opening = self._connection is None
            if opening:
                try:
                    self._connection = self._open_connection()
                except (ConnectionError, TimeoutError, EOFError, socket.gaierror, socket.timeout):
                    if attempt == self.max_retries:
                        raise
                    continue
            try:
                if opening:
                    self._load_globals()
                return None if payload is None else self._exchange(payload)
            except (ConnectionResetError, EOFError):
                self.close()
                if attempt == self.max_retries:
                    raise
            except BaseException:
                self.close()
                raise

    def _call(self, method, *args, **kwargs):
        """规范化 args 和 kwargs 后串行调用远端方法 method，返回业务结果。

        序列化和传输错误原样抛出，远端返回的异常对象也作为异常抛出。
        """
        payload = pickle.dumps(
            (method, _normalize_payload(args), _normalize_payload(kwargs)), protocol=4
        )
        with self._lock:
            result = self._request(payload)
        if isinstance(result, Exception):
            raise result
        return result

    def close(self):
        """关闭底层连接并清除远端方法清单，返回 None，可重复调用。

        底层关闭失败时抛出 OSError。
        """
        with self._lock:
            connection, self._connection = self._connection, None
            self.globals = {}
            if connection is not None:
                connection.close()


class JQDataRpcProvider(_RpcTransport, DataProvider):
    """通过聚宽研究端读取行情和权益数据，连接及公开方法清单由实例持有。"""

    name = "jqdata_rpc"

    def __init__(self, config=None):
        """输入可选 RPC 配置，初始化连接状态和实例名录缓存；无返回，配置无效时抛 ValueError。"""
        super().__init__(config)
        self._security_masters = {}

    def get_price(
        self,
        security,
        start_date=None,
        end_date=None,
        frequency="daily",
        fields=None,
        skip_paused=False,
        fq="pre",
        count=None,
        panel=True,
        fill_paused=True,
        pre_factor_ref_date=None,
        prefer_engine=False,
        force_no_engine=False,
    ) -> pd.DataFrame:
        """按证券、频率、字段和日期区间或条数读取行情，返回单证券表或多证券长表/宽表。

        skip_paused、fill_paused 控制停牌行，pre_factor_ref_date 仅用于前复权。
        原价查询中的 factor 表示累计后复权因子。行情均由远端提供，兼容引擎参数。
        起始日期与条数互斥，两次查询的行情键不一致时抛 ValueError，远端异常原样传播。
        """
        if start_date is not None and count is not None:
            raise ValueError("get_price 不能同时指定 start_date 和 count")
        multi = not isinstance(security, str)
        options = {}
        if fq == "pre" and pre_factor_ref_date is not None:
            options["pre_factor_ref_date"] = pre_factor_ref_date
        options.update(
            security=security,
            start_date=start_date,
            end_date=end_date,
            frequency=frequency,
            skip_paused=skip_paused,
            count=count,
            panel=False if multi else panel,
            fill_paused=fill_paused,
        )
        if isinstance(fq, str) and fq.lower() == "none":
            fq = None
        requested = [fields] if isinstance(fields, str) else fields
        if fq is None and requested is not None and "factor" in requested:
            raw_fields = [field for field in requested if field != "factor"]
            if raw_fields:
                frame = self._call("get_price", fields=raw_fields, fq=None, **options).copy()
                factors = self._call("get_price", fields=["factor"], fq="post", **options)
                keys = ["time", "code"]
                raw_index = frame.set_index(keys).index if multi else frame.index
                factor_index = factors.set_index(keys).index if multi else factors.index
                if (
                    not raw_index.is_unique
                    or not factor_index.is_unique
                    or len(raw_index) != len(factor_index)
                ):
                    raise ValueError("聚宽 RPC 行情与复权因子的行键不一致")
                positions = factor_index.get_indexer(raw_index)
                if (positions < 0).any():
                    raise ValueError("聚宽 RPC 行情与复权因子的行键不一致")
                frame["factor"] = factors["factor"].iloc[positions].to_numpy()
                frame = frame[[c for c in frame if c not in requested] + list(requested)]
            else:
                frame = self._call("get_price", fields=["factor"], fq="post", **options)
        else:
            frame = self._call("get_price", fields=fields, fq=fq, **options)
        if multi and panel:
            values = [c for c in frame.columns if c not in ("code", "time")]
            wide = frame.pivot(index="time", columns="code", values=values)
            columns = pd.MultiIndex.from_product([values, security], names=["field", "code"])
            return wide.reindex(columns=columns)
        return frame

    def get_trade_days(self, start_date=None, end_date=None, count=None) -> list:
        """按日期区间或条数查询交易日，将远端日期数组转换为 datetime 列表。"""
        if start_date is None and end_date is None and count is None:
            end_date = Date.today()
        days = self._call("get_trade_days", start_date=start_date, end_date=end_date, count=count)
        return [pd.Timestamp(day).to_pydatetime() for day in days]

    def get_all_securities(self, types="stock", date=None) -> pd.DataFrame:
        """查询给定类型和日期的证券名录，保留远端表的代码索引。"""
        return self._call("get_all_securities", types=types, date=date)

    def get_security_info(self, security, date=None) -> dict:
        """输入证券代码和可选日期，返回证券资料字典；远端查询或日期解析异常向上传递。

        旧内核仅传代码时，按优先类型及日期缓存名录。指定日期未命中时先查该类完整名录。
        """
        info = self._call("get_security_info", security, date=date)
        if info is None:
            return {}
        if isinstance(info, dict):
            result = dict(info)
            if result.keys() == {"code"}:
                code = result["code"]
                if (code.startswith("000") and code.endswith(".XSHG")) or (
                    code.startswith("399") and code.endswith(".XSHE")
                ):
                    first = "index"
                elif code.startswith(("51", "56", "58", "15", "16")):
                    first = "fund"
                elif code.startswith(("11", "12")):
                    first = "conbond"
                else:
                    first = "stock"
                dates = (pd.Timestamp(date).date(), None) if date is not None else (None,)
                for kind in dict.fromkeys((first, "stock", "fund", "index", "conbond")):
                    for day in dates:
                        key = (kind, day)
                        with self._lock:
                            if key not in self._security_masters:
                                self._security_masters[key] = self.get_all_securities([kind], day)
                            master = self._security_masters[key]
                        if code in master.index:
                            result.update(master.loc[code].to_dict())
                            return result
        else:
            keys = (
                "type",
                "subtype",
                "name",
                "display_name",
                "start_date",
                "end_date",
                "parent",
                "price_decimals",
                "tick_size",
            )
            result = {key: getattr(info, key) for key in keys if hasattr(info, key)}
        result.setdefault("code", security)
        return result

    def get_index_stocks(self, index_symbol, date=None) -> list:
        """按指数和日期查询成份股，返回代码列表。"""
        return list(self._call("get_index_stocks", index_symbol, date=date))

    def get_index_weights(self, index_id, date=None) -> pd.DataFrame:
        """按指数和日期读取成份权重，保留远端表结构。"""
        return self._call("get_index_weights", index_id, date=date)

    def get_ticks(
        self, security, end_dt, start_dt=None, count=None, fields=None, skip=False, df=False
    ):
        """按时间区间或条数获取逐笔行情，根据 df 返回记录数组或数据表。"""
        return self._call(
            "get_ticks",
            security,
            end_dt=end_dt,
            start_dt=start_dt,
            count=count,
            fields=fields,
            skip=skip,
            df=df,
        )

    def get_current_tick(self, security, dt=None, df=False):
        """取指定时刻或当前时刻之前的一条 tick，按 df 返回单行表或记录。"""
        ticks = self.get_ticks(
            security, end_dt=dt if dt is not None else datetime.now(), count=1, df=df
        )
        return ticks if df else (ticks[-1] if len(ticks) else None)

    def _finance_rows(self, table_name, code, date_field):
        """输入财务表名、证券代码与日期列，返回按该列排序的 DataFrame。

        服务端缺少表查询接口时抛 NotImplementedError，非表响应抛 RuntimeError。
        """
        self.auth()
        if "run_table_query" not in self.globals:
            raise NotImplementedError(
                "当前聚宽 RPC 服务端未提供 run_table_query，无法查询已实施权益明细"
            )
        frame = self._call(
            "run_table_query",
            "finance",
            table_name,
            filters={"code": code},
            order_by=date_field,
            limit=None,
        )
        if not isinstance(frame, pd.DataFrame):
            raise RuntimeError("聚宽 RPC 权益查询未返回数据表")
        return frame

    @staticmethod
    def _stock_ratio(row, prefix):
        """输入财务记录和送股或转增字段前缀，返回每股数量；无法换算的非数值字段抛异常。"""
        for field in (prefix + "_ratio", "stock_" + prefix + "_ratio"):
            if row.get(field) is not None:
                return _per_share_from_ten(row[field])
        base = row.get("distributed_share_base_implement")
        if base is not None and float(base) > 0:
            return float(row.get(prefix + "_number") or 0) / float(base)
        return 0.0

    def get_corporate_actions_detail(
        self, security, start_date=None, end_date=None
    ) -> pd.DataFrame:
        """输入证券及可选除权日闭区间，返回已实施的每股或每份权益表。

        证券不匹配或类型未知抛 ValueError，缺查询接口或货基每日收益能力抛
        NotImplementedError。鉴权、表查询及字段解析异常直接向上传递。
        """
        code = security.upper().replace(".SH", ".XSHG").replace(".SZ", ".XSHE")
        info = self.get_security_info(code, date=end_date)
        kind = str(info.get("type")).lower()
        money_funds = {"mmf", "money_market_fund"}
        if kind in money_funds or str(info.get("subtype")).lower() in money_funds:
            raise NotImplementedError("聚宽 RPC 尚未支持 FUND_MF_DAILY_PROFIT 货币基金每日收益查询")
        if kind == "stock":
            table, key = "STK_XR_XD", code
            dates = ("a_xr_date", "implementation_pub_date", "a_registration_date", "a_bonus_date")
        elif kind in {
            "fund",
            "etf",
            "lof",
            "reits",
            "fja",
            "fjb",
            "fjm",
            "open_fund",
            "bond_fund",
            "stock_fund",
            "qdii_fund",
            "mixture_fund",
        }:
            table, key = "FUND_DIVIDEND", code.split(".")[0]
            dates = ("ex_date", "pub_date", "record_date", "pay_date")
        else:
            raise ValueError(f"无法查询该证券的股票或基金权益明细：{code} ({kind})")
        frame = self._finance_rows(table, key, dates[0])
        lower = pd.Timestamp(start_date).date() if start_date is not None else None
        upper = pd.Timestamp(end_date).date() if end_date is not None else None
        records = []
        for row in frame.astype(object).where(frame.notna(), None).to_dict("records"):
            if row["code"] != key:
                raise ValueError("聚宽权益表返回了其他证券")
            day = row[dates[0]]
            if day is None:
                continue
            day = pd.Timestamp(day).date()
            if (lower and day < lower) or (upper and day > upper):
                continue
            announcement, record, payment = (row.get(k) for k in dates[1:])
            if kind == "stock":
                progress = (row["plan_progress"] or "").strip()
                if row["bonus_cancel_pub_date"] is not None or not (
                    progress in ("实施方案", "已实施")
                    or (not progress and announcement is not None)
                ):
                    continue
                cash = _per_share_from_ten(row["bonus_ratio_rmb"] or 0)
                bonus = self._stock_ratio(row, "dividend")
                transfer = self._stock_ratio(row, "transfer")
                scale = 1.0 + bonus + transfer
            else:
                implemented = row["process_id"] == 405002 or (
                    row["process_id"] is None and (row["process"] or "").strip() == "实施方案"
                )
                if day.year >= 2200 or row["dividend_cancel_date"] is not None or not implemented:
                    continue
                cash = float(row["proportion"] or 0)
                bonus = transfer = None
                scale = float(row["split_ratio"] or 1.0)
                payment = payment or row.get("fund_paid_date")
            records.append(
                (
                    code,
                    day,
                    day,
                    *(
                        pd.Timestamp(v).date() if v is not None else None
                        for v in (announcement, record, payment)
                    ),
                    "split" if not cash and scale != 1.0 else "dividend",
                    cash,
                    bonus,
                    transfer,
                    None,
                    None,
                    scale,
                    self.name,
                )
            )
        result = pd.DataFrame.from_records(records, columns=CORPORATE_ACTION_COLUMNS)
        result.attrs["security_type"] = "stock" if kind == "stock" else "fund"
        return result

    def get_split_dividend(self, security, start_date=None, end_date=None) -> list:
        """输入证券和可选除权日闭区间，返回引擎每股事件列表，普通基金按基金税类入账。

        证券、日期或来源数据无效时传播查询异常，货基每日收益尚未接入时抛 NotImplementedError。
        """
        details = self.get_corporate_actions_detail(security, start_date, end_date)
        return [
            {
                "security": security,
                "date": row.ex_date,
                "per_base": 1,
                "security_type": details.attrs["security_type"],
                "scale_factor": row.scale_factor,
                "bonus_pre_tax": row.bonus_pre_tax,
            }
            for row in details.itertuples()
        ]
