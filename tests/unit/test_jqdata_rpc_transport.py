"""聚宽 RPC 传输回归测试。作者 BruceLee。

用本地套接字对与预制响应测试旧版 TCP 认证、帧格式、超时重试和解压上限。
验证客户端与标准库 multiprocessing 服务端可交换数据，无需远端服务或证书。
"""

import gzip
import pickle
import socket
import struct
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from multiprocessing.connection import Connection, answer_challenge, deliver_challenge
from unittest.mock import Mock

import pandas as pd
import pytest

from bullet_trade.data.providers import jqdata_rpc

pytestmark = pytest.mark.unit


def _response(value):
    """将响应对象 value 序列化成 gzip 字节，序列化失败时抛出异常。"""
    return gzip.compress(pickle.dumps(value, protocol=4))


@pytest.mark.parametrize(
    "frequency, stamp",
    [
        ("daily", pd.Timestamp("2026-11-02")),
        ("1m", pd.Timestamp("2026-11-02 09:31:37.123456", tz="Asia/Shanghai")),
    ],
)
def test_price_dates_through_multiprocessing_protocol(monkeypatch, frequency, stamp):
    """通过 monkeypatch 接入本地服务，以 frequency 和 stamp 验证行情时间精度。

    通过时返回 None，协议或时间断言错误时抛出异常。
    """
    key = b"test-key"
    config = {"host": "rpc.test", "port": "1234", "authkey": "test-key", "recv_timeout": 2}
    client, server = socket.socketpair()
    peer = Connection(server.detach())
    dial = Mock(return_value=client)
    monkeypatch.setattr(jqdata_rpc.socket, "create_connection", dial)
    monkeypatch.delenv("JQ_FIXED_RPC_CONFIG", raising=False)
    provider = jqdata_rpc.JQDataRpcProvider(config)
    bars = pd.DataFrame({"close": [10.5]}, index=[stamp])

    def serve():
        """通过闭包中的 peer 和 key 完成服务端认证，发送 bars 并返回实际业务请求。

        认证、收发或引导请求断言失败时抛出相应异常。
        """
        deliver_challenge(peer, key)
        answer_challenge(peer, key)
        assert pickle.loads(peer.recv()) == ("get_globals", (), {})
        peer.send(_response({}))
        request = pickle.loads(peer.recv())
        peer.send(_response(bars))
        return request

    with ThreadPoolExecutor(max_workers=1) as executor:
        response = executor.submit(serve)
        try:
            actual = provider.get_price("000001.XSHE", end_date=stamp, frequency=frequency, count=1)
            method, args, params = response.result(timeout=3)
        finally:
            provider.close()
            client.close()
            peer.close()

    dial.assert_called_once_with(("rpc.test", 1234), timeout=2)
    pd.testing.assert_frame_equal(actual, bars)
    assert (method, args, params["frequency"]) == ("get_price", (), frequency)
    times = {
        "daily": datetime(2026, 11, 2),
        "1m": datetime(2026, 11, 2, 9, 31, 37, 123456, timezone(timedelta(hours=8))),
    }
    assert type(params["end_date"]) is datetime
    assert params["end_date"] == times[frequency]


def test_legacy_partial_auth_frame_has_deadline(monkeypatch):
    """用 monkeypatch 注入只发送部分长度头的认证套接字。

    观察到 TimeoutError 且套接字已关闭时返回 None，否则测试失败。
    """
    client, peer = socket.socketpair()
    dial = Mock(return_value=client)
    monkeypatch.setattr(jqdata_rpc.socket, "create_connection", dial)
    monkeypatch.delenv("JQ_FIXED_RPC_CONFIG", raising=False)
    config = {"host": "rpc.test", "port": 1234, "authkey": b"key", "recv_timeout": 0.05}
    transport = jqdata_rpc._RpcTransport({**config, "max_retries": 0})

    with client, peer:
        peer.sendall(b"\x00\x00")
        with pytest.raises(TimeoutError):
            transport.auth()
        assert client.fileno() == -1

    dial.assert_called_once_with(("rpc.test", 1234), timeout=0.05)


@pytest.mark.parametrize("extended", [False, True])
def test_legacy_partial_body_has_deadline(extended):
    """按 extended 选择普通或扩展长度头，并发送不完整帧。

    收帧按预期抛出 TimeoutError 时返回 None，否则测试失败。
    """
    client, peer = socket.socketpair()
    header = struct.pack("!iQ", -1, 10) if extended else struct.pack("!i", 10)
    with client, peer:
        peer.sendall(header + b"12345")
        with pytest.raises(TimeoutError):
            jqdata_rpc._LegacyConnection(client).recv(0.05)


@pytest.mark.parametrize("failure", [ConnectionResetError, EOFError])
def test_transport_retries_connection_loss(monkeypatch, failure):
    """用 monkeypatch 注入 failure 指定的连接错误。

    重新建连并取得新响应时返回 None，重试次数或响应错误时断言失败。
    """
    first = Mock()
    first.recv.side_effect = [_response({}), failure()]
    second = Mock()
    second.recv.side_effect = [_response({}), _response("ok")]
    transport = jqdata_rpc._RpcTransport({"max_retries": 1})
    dial = Mock(side_effect=[first, second])
    monkeypatch.setattr(transport, "_open_connection", dial)

    assert transport._call("query") == "ok"
    assert dial.call_count == 2
    first.close.assert_called_once_with()
    assert pickle.loads(second.send.call_args.args[0]) == ("query", (), {})


def test_transport_retries_dial_timeout(monkeypatch):
    """用 monkeypatch 注入初次建连超时，验证重试成功后只发送引导请求。

    通过时返回 None，建连或发送次数不符时断言失败。
    """
    connection = Mock()
    connection.recv.return_value = _response({})
    dial = Mock(side_effect=[TimeoutError(), connection])
    transport = jqdata_rpc._RpcTransport({"max_retries": 1})
    monkeypatch.setattr(transport, "_open_connection", dial)

    transport.auth()

    assert dial.call_count == 2
    connection.send.assert_called_once()


@pytest.mark.parametrize("oversize", [False, True])
def test_transport_caps_gzip_output_before_unpickling(monkeypatch, oversize):
    """用 monkeypatch 缩小解压上限，按 oversize 构造上限内或超限的响应。

    通过时返回 None，超限后反序列化、未抛出 ValueError 或错误重试时测试失败。
    """
    available = {"query": "method"}
    limit = len(pickle.dumps(available, protocol=4))
    monkeypatch.setattr(jqdata_rpc, "_DECOMPRESSED_LIMIT", limit)
    compressed = _response(available)
    if oversize:
        compressed += gzip.compress(b"x")
    connection = Mock()
    connection.recv.return_value = compressed
    dial = Mock(return_value=connection)
    transport = jqdata_rpc._RpcTransport()
    monkeypatch.setattr(transport, "_open_connection", dial)
    decode = Mock(wraps=jqdata_rpc._RpcUnpickler)
    monkeypatch.setattr(jqdata_rpc, "_RpcUnpickler", decode)

    if oversize:
        with pytest.raises(ValueError, match="解压后超过"):
            transport.auth()
        decode.assert_not_called()
        connection.close.assert_called_once_with()
    else:
        transport.auth()
        assert transport.globals == available
        decode.assert_called_once()
    dial.assert_called_once_with()


def test_transport_does_not_retry_corrupt_gzip(monkeypatch):
    """通过 monkeypatch 注入截断的 gzip 响应。

    收到 ValueError 且通道关闭时返回 None，吞掉异常或重复请求时测试失败。
    """
    connection = Mock()
    connection.recv.return_value = _response({})[:-1]
    dial = Mock(return_value=connection)
    transport = jqdata_rpc._RpcTransport()
    monkeypatch.setattr(transport, "_open_connection", dial)

    with pytest.raises(ValueError, match="响应内容不完整"):
        transport.auth()

    dial.assert_called_once_with()
    connection.send.assert_called_once()
    connection.close.assert_called_once_with()
