"""聚宽 RPC 数据源的离线协议与数据合同测试。作者 BruceLee。

使用内存套接字、虚拟认证配置与财务表驱动 provider 和工厂，校验请求帧、
连接生命周期及业务返回值。测试无需研究端、证书文件或真实账号。
"""

import gzip
import json
import pickle
import struct
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import Mock

import numpy as np
import pandas as pd
import pytest

from bullet_trade.data.providers import jqdata_rpc
from bullet_trade.data.providers.jqdata_rpc import _RpcTransport


def _response(value):
    """按照远端协议编码响应。"""
    return gzip.compress(pickle.dumps(value, protocol=4))


def _frame(payload):
    """给现有负载加上 TLS 帧头。"""
    return struct.pack("!Q", len(payload)) + payload


def _tcp_config(**kwargs):
    """返回连接到虚拟旧版服务端的配置。"""
    return {"host": "rpc.test", "port": "1234", "authkey": "test-key", **kwargs}


def test_unpickle_research_security_without_jqdata():
    """保留聚宽研究 Security pickle 中唯一携带的证券代码。"""
    payload = b"cjqdata.models.security\nsecurity_by_code\n(V000001.XSHE\ntR."
    assert jqdata_rpc._pickle_loads(payload) == {"code": "000001.XSHE"}


class _MockTlsSocket:
    """允许短读的内存套接字，用来模拟 TLS 握手和帧传输。"""

    def __init__(self, incoming):
        """加载服务端回执与帧，记录客户端的发送内容和所设的超时。"""
        self.incoming = incoming
        self.outgoing = []
        self.timeout = None
        self.closed = False

    def recv(self, length):
        """每次最多返回三个字节，模拟长度头和负载的分片。"""
        size = min(length, 3)
        data, self.incoming = self.incoming[:size], self.incoming[size:]
        return data

    def sendall(self, data):
        """记录一次完整的写操作。"""
        self.outgoing.append(data)

    def settimeout(self, timeout):
        """保存最近设置的套接字超时。"""
        self.timeout = timeout

    def close(self):
        """标记该 TLS 套接字已释放。"""
        self.closed = True


@pytest.fixture
def fixed_rpc(tmp_path, monkeypatch):
    """提供配置文件和可注入握手回执的双向 TLS 模拟。"""
    path = tmp_path / "client.private.json"
    path.write_text(
        json.dumps(
            {
                "host": "rpc.test",
                "port": 8888,
                "account": "test",
                "ca": "ca.pem",
                "cert": "client.pem",
                "key": "key.pem",
                "server_name": "market.test",
                "timeout": 5,
            }
        ),
        encoding="utf-8",
    )
    tls_context = Mock()
    make_context = Mock(return_value=tls_context)
    raw = Mock()
    make_connection = Mock(return_value=raw)
    monkeypatch.setattr(jqdata_rpc.ssl, "create_default_context", make_context)
    monkeypatch.setattr(jqdata_rpc.socket, "create_connection", make_connection)

    def open_mock(reply, *responses):
        """为新套接字编排握手回执和后续响应帧。"""
        incoming = json.dumps(reply).encode("utf-8") + b"\n"
        incoming += b"".join(_frame(_response(value)) for value in responses)
        sock = _MockTlsSocket(incoming)
        tls_context.wrap_socket.return_value = sock
        return sock

    return path, open_mock, make_context, tls_context, make_connection, raw


def test_fixed_rpc_mtls_handshake_and_frames(fixed_rpc, monkeypatch):
    """验证环境变量配置、双向证书、握手字段、分片收帧和关闭。"""
    path, open_mock, make_context, ctx, dial, raw = fixed_rpc
    monkeypatch.setenv("JQ_FIXED_RPC_CONFIG", str(path))
    channel = {"module": "market", "version": "v1", "mode": "raw"}
    globals_ = {"get_trade_days": "<class 'function'>"}
    sock = open_mock({"ok": True, **channel}, globals_, ["2026-11-02"])
    transport = _RpcTransport()
    transport.auth()
    assert transport.globals == globals_
    assert transport._call("get_trade_days", count=np.int64(1)) == ["2026-11-02"]

    make_context.assert_called_once_with(cafile="ca.pem")
    ctx.load_cert_chain.assert_called_once_with("client.pem", "key.pem")
    dial.assert_called_once_with(("rpc.test", 8888), timeout=5)
    ctx.wrap_socket.assert_called_once_with(raw, server_hostname="market.test")
    handshake, bootstrap, query = sock.outgoing
    assert handshake.endswith(b"\n")
    assert json.loads(handshake) == {"kind": "open", "account": "test", **channel}
    for frame in (bootstrap, query):
        assert struct.unpack("!Q", frame[:8])[0] == len(frame[8:])
    assert pickle.loads(bootstrap[8:]) == ("get_globals", (), {})
    assert pickle.loads(query[8:]) == ("get_trade_days", (), {"count": 1})

    transport.close()
    transport.close()
    assert sock.closed
    assert transport._connection is None
    assert transport.globals == {}


@pytest.mark.parametrize(
    "override, error",
    [
        ({"ok": 1}, RuntimeError),
        ({"module": "files"}, ValueError),
        ({"version": "v2"}, ValueError),
        ({"mode": "json"}, ValueError),
    ],
)
def test_fixed_rpc_rejects_bad_acknowledgement(fixed_rpc, override, error):
    """拒绝非布尔成功值和不匹配的通道字段，关闭握手失败的套接字。"""
    path, open_mock, *_ = fixed_rpc
    reply = {"ok": True, "module": "market", "version": "v1", "mode": "raw"}
    reply.update(override)
    sock = open_mock(reply)
    transport = _RpcTransport({"fixed_rpc_config": path})
    with pytest.raises(error, match="握手"):
        transport.auth()
    assert sock.closed
    assert transport._connection is None
    assert len(sock.outgoing) == 1


@pytest.mark.parametrize("field", ["reason", "error"])
def test_fixed_rpc_rejection_includes_first_200_reason_characters(fixed_rpc, field):
    """用 fixed_rpc 在 field 指定的回执字段中注入拒绝原因。

    原因截取和关闭行为符合预期时返回 None，异常类型、文本或关闭状态不符时测试失败。
    """
    path, open_mock, *_ = fixed_rpc
    reason = "拒" * 200 + "后续内容"
    sock = open_mock({"ok": False, field: reason})
    transport = _RpcTransport({"fixed_rpc_config": path})

    with pytest.raises(RuntimeError) as raised:
        transport.auth()

    assert str(raised.value) == f"聚宽 RPC market raw 握手被拒绝（{reason[:200]}）"
    assert sock.closed


def test_legacy_tcp_auth_and_normalization(monkeypatch):
    """用 monkeypatch 注入传统通道，验证单次初始化、参数转换和资源释放。

    通过时返回 None，业务异常未透传或请求参数不符时测试失败。
    """
    connection = Mock()
    connection.recv.side_effect = [
        _response({"get_price": "<class 'function'>"}),
        _response("ok"),
        _response(ValueError("remote argument error")),
    ]
    client = Mock(return_value=connection)
    monkeypatch.delenv("JQ_FIXED_RPC_CONFIG", raising=False)
    transport = _RpcTransport(_tcp_config())
    monkeypatch.setattr(transport, "_open_connection", client)
    transport.auth()
    transport.auth()
    client.assert_called_once_with()
    result = transport._call(
        "get_price",
        np.array(["000001.XSHE"]),
        options={"start_date": pd.Timestamp("2026-11-01"), "skip_paused": np.bool_(True)},
    )
    assert result == "ok"
    requests = [pickle.loads(call.args[0]) for call in connection.send.call_args_list]
    assert requests == [
        ("get_globals", (), {}),
        (
            "get_price",
            (["000001.XSHE"],),
            {
                "options": {"start_date": datetime(2026, 11, 1), "skip_paused": True},
            },
        ),
    ]
    with pytest.raises(ValueError, match="remote argument error"):
        transport._call("get_price")
    connection.recv.assert_called_with(60)
    assert client.call_count == 1
    transport.close()
    connection.close.assert_called_once_with()


def test_legacy_tcp_timeout_closes_without_resending(monkeypatch):
    """用 monkeypatch 注入业务请求的接收超时。

    抛出原始 TimeoutError 且通道只使用一次时返回 None，行为不符时测试失败。
    """
    connection = Mock()
    timeout = TimeoutError("接收超时")
    connection.recv.side_effect = [_response({}), timeout]
    client = Mock(return_value=connection)
    monkeypatch.delenv("JQ_FIXED_RPC_CONFIG", raising=False)
    transport = _RpcTransport(_tcp_config(recv_timeout=0.25))
    monkeypatch.setattr(transport, "_open_connection", client)
    with pytest.raises(TimeoutError) as raised:
        transport._call("get_price")
    assert raised.value is timeout
    client.assert_called_once_with()
    assert transport._connection is None
    assert [pickle.loads(call.args[0])[0] for call in connection.send.call_args_list] == [
        "get_globals",
        "get_price",
    ]
    connection.recv.assert_called_with(0.25)
    connection.close.assert_called_once_with()


def test_rpc_lock_spans_send_and_receive(monkeypatch):
    """用 monkeypatch 注入模拟通道并启动两个线程验证请求串行。

    收发顺序符合预期时返回 None，线程异常、超时或顺序不符时测试失败。
    """
    first_receiving = threading.Event()
    release_first = threading.Event()
    second_started = threading.Event()
    call_order = []
    current_method = None

    def send(payload, timeout):
        """接收负载 payload 和超时参数 timeout，记录请求名称并返回 None。

        无效负载会抛出反序列化异常。
        """
        nonlocal current_method
        current_method = pickle.loads(payload)[0]
        call_order.append(("send", current_method))

    def recv(timeout):
        """接收超时参数 timeout 并返回压缩响应，首个业务请求等待测试放行。

        测试未及时放行时触发 AssertionError。
        """
        method = current_method
        if method == "first":
            first_receiving.set()
            assert release_first.wait(3)
        call_order.append(("recv", method))
        return _response({} if method == "get_globals" else method)

    connection = Mock()
    connection.send.side_effect = send
    connection.recv.side_effect = recv
    monkeypatch.delenv("JQ_FIXED_RPC_CONFIG", raising=False)
    transport = _RpcTransport(_tcp_config())
    monkeypatch.setattr(transport, "_open_connection", Mock(return_value=connection))

    def second_call():
        """通过闭包事件通知第二个线程已开始，返回其 RPC 调用结果。

        RPC 调用失败时抛出对应异常。
        """
        second_started.set()
        return transport._call("second")

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(transport._call, "first")
        try:
            assert first_receiving.wait(3)
            second = pool.submit(second_call)
            assert second_started.wait(3)
            assert isinstance(transport._lock, type(threading.RLock()))
            assert not transport._lock.acquire(blocking=False)
        finally:
            release_first.set()
        assert first.result(timeout=3) == "first"
        assert second.result(timeout=3) == "second"

    assert call_order == [
        ("send", "get_globals"),
        ("recv", "get_globals"),
        ("send", "first"),
        ("recv", "first"),
        ("send", "second"),
        ("recv", "second"),
    ]
    transport.close()


@pytest.fixture
def rpc_provider(monkeypatch):
    """创建配置固定的 RPC provider，并替换认证和传输以禁止联网。"""
    from bullet_trade.data.providers.jqdata_rpc import JQDataRpcProvider

    monkeypatch.delenv("JQ_FIXED_RPC_CONFIG", raising=False)
    provider = JQDataRpcProvider(_tcp_config())
    call = Mock()
    monkeypatch.setattr(provider, "_call", call)
    monkeypatch.setattr(provider, "auth", Mock())
    return provider, call


@pytest.mark.unit
def test_jqdata_rpc_provider_factory(monkeypatch):
    """用 monkeypatch 注入连接，通过数据源工厂建立并认证聚宽 RPC 客户端。

    初始化请求和关闭行为符合预期时返回 None，行为不符时测试失败。
    """
    from bullet_trade.data import api
    from bullet_trade.data.providers.jqdata_rpc import JQDataRpcProvider

    monkeypatch.delenv("JQ_FIXED_RPC_CONFIG", raising=False)
    connection = Mock()
    connection.recv.return_value = _response({"get_trade_days": "<class 'function'>"})
    provider = api._create_provider("jqdata_rpc", _tcp_config())
    assert isinstance(provider, JQDataRpcProvider)
    assert provider.name == "jqdata_rpc"
    client = Mock(return_value=connection)
    monkeypatch.setattr(provider, "_open_connection", client)
    provider.auth()
    client.assert_called_once_with()
    assert pickle.loads(connection.send.call_args.args[0]) == ("get_globals", (), {})
    provider.close()
    connection.close.assert_called_once()


@pytest.mark.unit
@pytest.mark.parametrize("frequency", ["daily", "1d", "1m"])
@pytest.mark.parametrize("fq", [None, "pre", "post"])
def test_rpc_get_price_single(rpc_provider, frequency, fq):
    """输入模拟远端、频率和复权口径，断言原价与累计因子请求；无返回，违约时断言失败。"""
    provider, call = rpc_provider
    day = pd.Timestamp("2025-01-06")
    reference = date(2025, 1, 8)
    fields = ["close", "paused", "pre_close", "high_limit", "low_limit", "factor"]
    bar = pd.DataFrame([[9.8, False, 10.0, 11.0, 9.0, 1.0]], index=[day], columns=fields)

    def prices(method, **kwargs):
        """输入远端方法和行情参数，返回所请求字段；未知方法触发断言。"""
        assert method == "get_price"
        return bar[kwargs["fields"]]

    call.side_effect = prices
    result = provider.get_price(
        "600000.XSHG",
        end_date=day,
        frequency=frequency,
        fields=fields,
        fq=fq,
        count=1,
        pre_factor_ref_date=reference,
        force_no_engine=True,
        prefer_engine=True,
    )
    pd.testing.assert_frame_equal(result, bar)
    args, kwargs = call.call_args_list[0]
    if fq is None:
        assert call.call_count == 2
        assert call.call_args.kwargs["fq"] == "post"
        assert call.call_args.kwargs["fields"] == ["factor"]
    assert args[0] == "get_price"
    assert kwargs["fq"] == fq
    assert kwargs["frequency"] in ({"1m", "minute"} if frequency == "1m" else {"daily", "1d"})
    assert kwargs["fields"] == (fields[:-1] if fq is None else fields)
    assert kwargs["count"] == 1
    assert pd.Timestamp(kwargs["end_date"]) == day
    assert not {"force_no_engine", "prefer_engine"} & kwargs.keys()
    if fq == "pre":
        assert kwargs["pre_factor_ref_date"] == reference
    else:
        assert "pre_factor_ref_date" not in kwargs
    with pytest.raises(ValueError):
        provider.get_price("600000.XSHG", start_date=day, end_date=day, count=1)


@pytest.mark.unit
def test_rpc_get_price_multi(rpc_provider):
    """多标的向上游查询长表，按 panel 参数返回长表或字段与证券双层宽表。"""
    provider, call = rpc_provider
    codes = ["600000.XSHG", "510300.XSHG"]
    day = pd.Timestamp("2025-01-06")
    long = pd.DataFrame({"time": [day, day], "code": codes, "close": [9.8, 4.0]})
    call.return_value = long
    result = provider.get_price(codes, start_date=day, end_date=day, fields=["close"], panel=False)
    pd.testing.assert_frame_equal(result, long)
    assert call.call_args.kwargs["panel"] is False
    assert pd.Timestamp(call.call_args.kwargs["start_date"]) == day
    result = provider.get_price(codes, start_date=day, end_date=day, fields=["close"])
    assert call.call_args.kwargs["panel"] is False
    assert isinstance(result.columns, pd.MultiIndex)
    assert result.index.tolist() == [day]
    assert result["close"][codes[0]].tolist() == [9.8]
    assert result["close"][codes[1]].tolist() == [4.0]


@pytest.mark.unit
def test_rpc_security_calendar_and_index_methods(rpc_provider):
    """校历返回 Python datetime，证券资料接受远端对象或字典，指数查询保留数据结构。"""
    provider, call = rpc_provider
    code, index = "600000.XSHG", "000300.XSHG"
    day = date(2025, 1, 6)
    securities = pd.DataFrame({"display_name": ["浦发银行"]}, index=[code])
    weights = pd.DataFrame({"weight": [1.2]}, index=[code])
    call.side_effect = [
        np.array([day]),
        securities,
        SimpleNamespace(type="stock", display_name="浦发银行"),
        {"type": "stock", "display_name": "浦发银行"},
        np.array([code]),
        weights,
    ]
    trade_days = provider.get_trade_days(end_date=day, count=1)
    assert trade_days == [datetime(2025, 1, 6)]
    assert type(trade_days[0]) is datetime
    pd.testing.assert_frame_equal(provider.get_all_securities("stock", date=day), securities)
    for _ in range(2):
        info = provider.get_security_info(code, date=day)
        assert isinstance(info, dict)
        assert (
            info["code"] == code and info["type"] == "stock" and info["display_name"] == "浦发银行"
        )
    assert provider.get_index_stocks(index, date=day) == [code]
    pd.testing.assert_frame_equal(provider.get_index_weights(index, date=day), weights)
    assert [item.args[0] for item in call.call_args_list] == [
        "get_trade_days",
        "get_all_securities",
        "get_security_info",
        "get_security_info",
        "get_index_stocks",
        "get_index_weights",
    ]


@pytest.mark.unit
def test_rpc_ticks(rpc_provider):
    """核对逐笔行情与当前 tick 按请求时间透传。"""
    provider, call = rpc_provider
    code = "600000.XSHG"
    when = datetime(2025, 1, 6, 10, 0)
    ticks = pd.DataFrame({"time": [when], "current": [9.8]})
    call.return_value = ticks
    result = provider.get_ticks(code, end_dt=when, count=1, fields=["current"], df=True)
    pd.testing.assert_frame_equal(result, ticks)
    assert call.call_args.args[0] == "get_ticks"
    assert call.call_args.kwargs["count"] == 1
    assert call.call_args.kwargs["end_dt"] == when
    result = provider.get_current_tick(code, dt=when, df=True)
    assert result["current"].tolist() == [9.8]
    if call.call_args.args[0] == "get_ticks":
        assert call.call_args.kwargs["count"] == 1
        assert call.call_args.kwargs["end_dt"] == when


@pytest.mark.unit
@pytest.mark.parametrize(
    "code, kind, table_name, event, expected",
    [
        (
            "600000.XSHG",
            "stock",
            "STK_XR_XD",
            {
                "a_xr_date": "2025-01-06",
                "a_registration_date": "2025-01-03",
                "implementation_pub_date": "2025-01-02",
                "plan_progress": "实施方案",
                "bonus_ratio_rmb": 0.55,
                "dividend_ratio": 0.55,
                "transfer_ratio": 0.55,
                "bonus_cancel_pub_date": None,
                "a_bonus_date": None,
            },
            (0.055, 0.055, 0.055, 1.11),
        ),
        (
            "510300.XSHG",
            "etf",
            "FUND_DIVIDEND",
            {
                "ex_date": "2025-01-06",
                "record_date": "2025-01-03",
                "pub_date": "2025-01-02",
                "process_id": 405002,
                "proportion": 0.2,
                "split_ratio": 1.0,
                "dividend_cancel_date": None,
                "pay_date": None,
            },
            (0.2, None, None, 1.0),
        ),
    ],
)
def test_rpc_corporate_actions(rpc_provider, code, kind, table_name, event, expected):
    """输入模拟服务、权益表与预期值，断言逐股精度、日期和入账税类；无返回，违约时断言失败。"""
    from bullet_trade.data.providers.base import CORPORATE_ACTION_COLUMNS

    provider, call = rpc_provider
    provider.globals["run_table_query"] = "<class 'function'>"
    ex_date_field = "a_xr_date" if kind == "stock" else "ex_date"
    code_filter = code if kind == "stock" else code.split(".")[0]
    event_day = date(2025, 1, 6)
    raw = pd.DataFrame([event, {**event, ex_date_field: "2025-01-07"}]).assign(code=code_filter)

    def remote(method, *args, **kwargs):
        """输入请求名及查询条件，返回证券资料或完整权益表；意外的表名或条件触发断言。"""
        if method == "get_security_info":
            return {"type": kind}
        assert method == "run_table_query"
        assert table_name in (*args, *kwargs.values())
        assert kwargs["filters"] == {"code": code_filter}
        return raw

    call.side_effect = remote
    frame = provider.get_corporate_actions_detail(code, start_date=event_day, end_date=event_day)
    assert frame.columns.tolist() == list(CORPORATE_ACTION_COLUMNS)
    assert len(frame) == 1
    event = frame.iloc[0]
    assert event.canonical_code == code
    assert pd.Timestamp(event.action_date).date() == pd.Timestamp(event.ex_date).date() == event_day
    assert pd.Timestamp(event.announcement_date).date() == date(2025, 1, 2)
    assert pd.Timestamp(event.record_date).date() == date(2025, 1, 3)
    assert pd.isna(event.payment_date)
    assert event.action_type == "dividend" and event.source_name == "jqdata_rpc"
    assert event.bonus_pre_tax == expected[0]
    if kind == "stock":
        assert event.share_bonus_ratio == expected[1]
        assert event.share_transfer_ratio == expected[2]
    assert event.scale_factor == pytest.approx(expected[3])

    (split_dividend,) = provider.get_split_dividend(code, start_date=event_day, end_date=event_day)
    assert split_dividend["date"] == event_day
    assert split_dividend["security_type"] == ("stock" if kind == "stock" else "fund")
    assert split_dividend["per_base"] == 1
    assert split_dividend["bonus_pre_tax"] == pytest.approx(expected[0])
    assert split_dividend["scale_factor"] == pytest.approx(expected[3])
    empty = provider.get_corporate_actions_detail(code, end_date="2025-01-03")
    assert empty.empty and empty.columns.tolist() == list(CORPORATE_ACTION_COLUMNS)


@pytest.mark.unit
def test_rpc_corporate_actions_unavailable(rpc_provider):
    """权益查询功能缺失时返回明确异常，防止把能力缺失当作无事件。"""
    provider, call = rpc_provider
    call.return_value = {"type": "stock"}
    with pytest.raises((NotImplementedError, RuntimeError), match="run_table_query|finance"):
        provider.get_corporate_actions_detail("600000.XSHG")


def test_legacy_finance_without_table_query(rpc_provider):
    """输入仅有 finance 的旧服务，断言本地明确拒绝查询；无返回，发起远端调用即失败。"""
    provider, call = rpc_provider
    provider.globals = {"finance": "<class 'Finance'>"}
    with pytest.raises(
        NotImplementedError,
        match="当前聚宽 RPC 服务端未提供 run_table_query，无法查询已实施权益明细",
    ):
        provider._finance_rows("STK_XR_XD", "600000.XSHG", "a_xr_date")
    call.assert_not_called()


def test_security_code_only_pickle_uses_remote_master(rpc_provider):
    """当旧内核只序列化代码时，使用同一日期的证券名录还原真实资料。"""
    provider, call = rpc_provider
    code = "510300.XSHG"
    ref = date(2025, 1, 6)
    master = pd.DataFrame({"type": ["etf"], "display_name": ["沪深300ETF"]}, index=[code])
    call.side_effect = [{"code": code}, master]
    assert provider.get_security_info(code, ref) == {
        "code": code,
        "display_name": "沪深300ETF",
        "type": "etf",
    }
    assert call.call_args.args == ("get_all_securities",)
    assert call.call_args.kwargs["date"] == ref


@pytest.mark.parametrize("field_list", [["factor"], ["factor", "close"]])
@pytest.mark.parametrize("multi", [True, False])
def test_unadjusted_prices_with_real_factor(rpc_provider, field_list, multi):
    """输入模拟远端、字段及单多标的模式，断言逆序累计因子按键对齐；无返回，错位时失败。"""
    provider, call = rpc_provider
    codes = ["600000.XSHG", "000001.XSHE"]
    days = pd.to_datetime(["2025-01-06", "2025-01-07"])
    raw = pd.DataFrame({"close": [9.2, 7.7], "factor": [1.0, 1.0]}, index=days)
    post = pd.DataFrame({"close": [18.4, 23.1], "factor": [2.0, 3.0]}, index=days)
    if multi:
        for table in (raw, post):
            table["time"] = days[0]
            table["code"] = codes
            table.reset_index(drop=True, inplace=True)

    def prices(method, **kwargs):
        """输入远端方法及字段，按复权口径返回顺序不同的表；未知方法触发断言。"""
        assert method == "get_price"
        table = raw if kwargs["fq"] is None else post.iloc[::-1]
        keys = ["time", "code"] if multi else []
        return table[keys + kwargs["fields"]]

    call.side_effect = prices
    result = provider.get_price(
        codes if multi else codes[0], fields=field_list, fq=None, panel=False
    )
    if "close" in field_list:
        assert result["close"].tolist() == [9.2, 7.7]
        assert result["factor"].tolist() == [2.0, 3.0]
        assert result.columns.tolist()[-2:] == field_list
        assert call.call_count == 2
    else:
        assert result["factor"].tolist() == [3.0, 2.0]
        assert call.call_count == 1
    assert call.call_args.kwargs["fields"] == ["factor"]
    assert call.call_args.kwargs["fq"] == "post"


def test_mixed_factor_mismatched_dates(rpc_provider):
    """输入缺少对应日期的累计因子，断言混合行情请求抛 ValueError；无返回，吞错时失败。"""
    provider, call = rpc_provider
    call.side_effect = [
        pd.DataFrame({"open": [10.0]}, index=[pd.Timestamp("2025-01-06")]),
        pd.DataFrame({"factor": [2.0]}, index=[pd.Timestamp("2025-01-07")]),
    ]
    with pytest.raises(ValueError, match="行键不一致"):
        provider.get_price("600000.XSHG", fields=["open", "factor"], fq=None)


@pytest.mark.parametrize(
    "code,kind",
    [
        ("000001.XSHG", "index"),
        ("399001.XSHE", "index"),
        ("113001.XSHG", "conbond"),
        ("123001.XSHE", "conbond"),
        ("000001.XSHE", "stock"),
        ("300001.XSHE", "stock"),
        ("600000.XSHG", "stock"),
        ("688001.XSHG", "stock"),
        ("510300.XSHG", "fund"),
        ("560000.XSHG", "fund"),
        ("588000.XSHG", "fund"),
        ("159001.XSHE", "fund"),
        ("160001.XSHE", "fund"),
    ],
)
def test_rpc_delisted_security_narrow_master_cache(rpc_provider, code, kind):
    """输入退市证券和预期类型，验证按日查窄名录、退市回查和缓存；无返回，额外查询触发失败。"""
    provider, call = rpc_provider
    ref = date(2025, 1, 6)
    master = pd.DataFrame({"type": [kind]}, index=[code])
    call.side_effect = [{"code": code}, master.iloc[:0], master, {"code": code}]
    assert provider.get_security_info(code, ref)["type"] == kind
    assert provider.get_security_info(code, pd.Timestamp(ref))["type"] == kind
    assert [c.kwargs for c in call.call_args_list if c.args == ("get_all_securities",)] == [
        {"types": [kind], "date": ref},
        {"types": [kind], "date": None},
    ]


def test_rpc_master_tries_only_common_narrow_types(rpc_provider):
    """输入无匹配资料的代码，断言只查四个常见窄类型；无返回，查询范围有误时失败。"""
    provider, call = rpc_provider
    code = "XYZ"
    call.side_effect = [{"code": code}, *[pd.DataFrame() for _ in range(4)]]
    assert provider.get_security_info(code) == {"code": code}
    assert [c.kwargs["types"] for c in call.call_args_list[1:]] == [
        ["stock"],
        ["fund"],
        ["index"],
        ["conbond"],
    ]


@pytest.mark.parametrize(
    "info", [{"type": "mmf"}, {"type": "money_market_fund"}, {"type": "fund", "subtype": "mmf"}]
)
@pytest.mark.parametrize("method", ["get_corporate_actions_detail", "get_split_dividend"])
def test_rpc_money_fund_does_not_report_no_dividends(rpc_provider, info, method):
    """输入货基类型或子类型与查询入口，断言缺每日收益能力时抛错；无返回，误报空结果时失败。"""
    provider, call = rpc_provider
    call.return_value = info
    with pytest.raises(NotImplementedError, match="FUND_MF_DAILY_PROFIT"):
        getattr(provider, method)("511880.XSHG")
    call.assert_called_once()


def test_rpc_master_reused_for_two_codes_after_type_miss(rpc_provider):
    """输入同日同类的两个非典型基金代码，断言按类型回查并跨代码复用名录；无返回，冗余查询即失败。"""
    provider, call = rpc_provider
    codes = ["501001.XSHG", "501002.XSHG"]
    day = date(2025, 1, 6)
    funds = pd.DataFrame({"type": ["lof", "lof"]}, index=codes)
    call.side_effect = [
        {"code": codes[0]},
        pd.DataFrame(),
        pd.DataFrame(),
        funds,
        {"code": codes[1]},
    ]
    for code in codes:
        assert provider.get_security_info(code, day) == {"code": code, "type": "lof"}
    assert [c.kwargs for c in call.call_args_list if c.args == ("get_all_securities",)] == [
        {"types": ["stock"], "date": day},
        {"types": ["stock"], "date": None},
        {"types": ["fund"], "date": day},
    ]
