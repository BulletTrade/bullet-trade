import importlib.util
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
from tornado.httputil import HTTPHeaders

from bullet_trade.data.providers.remote_qmt import _dataframe_from_payload


TEST_ACCOUNT_ID = "test_account_id"


def _load_helper():
    path = Path(__file__).resolve().parents[2] / "helpers" / "big_qmt_gateway_strategy_sample.py"
    spec = importlib.util.spec_from_file_location(
        "bt_big_qmt_gateway_strategy_sample_for_test", str(path)
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_big_qmt_helper_source_keeps_gbk_encoding():
    """验证嵌入大 QMT 的策略源码保持 GBK 声明和真实字节编码。

    Returns:
        None。
    """

    path = Path(__file__).parents[2] / "helpers" / "big_qmt_gateway_strategy_sample.py"
    raw = path.read_bytes()

    assert raw.startswith(b"#encoding:gbk\n")
    assert "补齐单证券快照" in raw.decode("gbk")
    with pytest.raises(UnicodeDecodeError):
        raw.decode("utf-8")


class _FakeValues:
    def __init__(self, rows):
        self._rows = rows

    def tolist(self):
        return self._rows


class _FakeIndex:
    name = None

    def tolist(self):
        return ["20260701", "20260702"]


class _FakeStimeIndex:
    name = "stime"

    def tolist(self):
        return ["20260701093000"]


class _FakeFrame:
    columns = ["open", "close"]
    index = _FakeIndex()
    values = _FakeValues([[1.0, 2.0]])


class _FakeFrameWithStime:
    columns = ["open", "close"]
    index = _FakeStimeIndex()
    values = _FakeValues([[1.0, 2.0]])

    def __getitem__(self, columns):
        indexes = [self.columns.index(column) for column in columns]
        rows = [[row[index] for index in indexes] for row in self.values.tolist()]
        return _FakeFrameSelected(columns, rows, index=self.index)


class _FakeFrameSelected:
    def __init__(self, columns, rows, index=None):
        self.columns = list(columns)
        self.index = index or _FakeIndex()
        self.values = _FakeValues(rows)


class _FakeContext:
    def __init__(self):
        self.full_tick_codes = None
        self.history_call = None
        self.trade_days_call = None
        self.security_info_call = None
        self.sector_calls = []

    def get_full_tick(self, stock_code=None):
        self.full_tick_codes = list(stock_code or [])
        return {"000001.SZ": {"last_price": 12.3}}

    def get_market_data_ex(self, fields, stock_code, **kwargs):
        self.history_call = (fields, stock_code, kwargs)
        return {stock_code[0]: _FakeFrame()}

    def get_trading_dates(self, security, start, end, count, period):
        self.trade_days_call = (security, start, end, count, period)
        return ["20260701"]

    def get_instrument_detail(self, security, is_complete=True):
        self.security_info_call = (security, is_complete)
        return {
            "InstrumentName": "Ping An Bank",
            "InstrumentID": security.split(".", 1)[0],
            "ProductType": "stock",
            "OpenDate": 19910403,
            "ExpireDate": 99999999,
        }

    def get_stock_list_in_sector(self, sector):
        self.sector_calls.append(sector)
        return ["000001.XSHE", "000002.XSHE"]

    def get_divid_factors(self, security):
        return {
            "20190101": [0.1, 0.0, 0.0, 0.0, 0.0, 0.0, 0.9],
            "20200101": [0.1, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0],
        }


class _FakeContextWithIndexWeight(_FakeContext):
    def __init__(self):
        super().__init__()
        self.index_weight_call = None

    def get_index_weight(self, index_symbol):
        self.index_weight_call = index_symbol
        return {"600000.SH": 0.4, "000001.SZ": 0.6}


class _FakeContextTradeDaysFallback(_FakeContext):
    def get_trading_dates(self, security, start, end, count, period):
        self.trade_days_call = (security, start, end, count, period)
        return []


class _FakeContextHistoryWithStime(_FakeContext):
    def get_market_data_ex(self, fields, stock_code, **kwargs):
        self.history_call = (fields, stock_code, kwargs)
        return {stock_code[0]: _FakeFrameWithStime()}


class _FakeAccount:
    m_dAvailable = 123.0
    m_dBalance = 456.0
    m_dInstrumentValue = 78.0


class _FakeOrder:
    def __init__(self, order_id, code="000001", exchange="SZ", volume=100, traded=0, remark="fake"):
        self.m_strOrderSysID = order_id
        self.m_strInstrumentID = code
        self.m_strExchangeID = exchange
        self.m_nOrderStatus = 50
        self.m_nVolumeTotal = volume - traded
        self.m_nVolumeTotalOriginal = volume
        self.m_nVolumeTraded = traded
        self.m_dTradedPrice = 0.0
        self.m_dLimitPrice = 10.0
        self.m_strRemark = remark


class _FakeTrade:
    def __init__(self, trade_id, order_id, code="000001", exchange="SZ", volume=100, remark=""):
        self.m_strTradeID = trade_id
        self.m_strOrderSysID = order_id
        self.m_strInstrumentID = code
        self.m_strExchangeID = exchange
        self.m_nVolume = volume
        self.m_dTradePrice = 10.1
        self.m_dPrice = 10.2
        self.m_strRemark = remark


def test_big_qmt_helper_keeps_current_tick_as_snapshot_capability():
    helper = _load_helper()
    context = _FakeContext()

    response = helper._dispatch_qmt_action(
        context,
        "current_tick",
        {"security": "000001.XSHE", "request_id": "r-current"},
    )

    assert response["ok"] is True
    assert response["value"]["ticks"]["000001.XSHE"]["last_price"] == 12.3
    assert response["value"]["qmt_codes"] == ["000001.SZ"]
    assert context.full_tick_codes == ["000001.SZ"]


def test_big_qmt_helper_preserves_live_observation_metadata():
    """验证 helper 保留源时间、查询完成时间和一档盘口。

    Returns:
        None。
    """

    helper = _load_helper()
    context = _FakeContext()
    context.get_full_tick = lambda stock_code=None: {
        "000001.SZ": {
            "lastPrice": 12.3,
            "timetag": "20260827 09:31:00",
            "bidPrice": [12.29],
            "askPrice": [12.31],
            "openInt": 13,
        }
    }

    result = helper._get_full_tick(context, {"security": "000001.XSHE"})
    tick = result["ticks"]["000001.XSHE"]

    assert tick["source"] == "big_qmt_full_tick"
    assert tick["source_time"] == "20260827 09:31:00"
    assert tick["query_completed_time"] == result["query_completed_time"]
    assert tick["age_seconds"] >= 0.0
    assert tick["feed_health"]["status"] == "healthy"
    assert tick["bid_price1"] == 12.29
    assert tick["ask_price1"] == 12.31


def test_big_qmt_helper_computes_tick_age_in_same_clock_domain():
    """验证 helper 用源时间与查询完成时间计算事件年龄，不读取当前时间伪造。

    Returns:
        None。
    """

    helper = _load_helper()

    tick = helper._enrich_tick(
        None,
        "000001.SZ",
        {"lastPrice": 12.3, "timetag": "20260827 09:31:00"},
        "2026-08-27T09:31:08+08:00",
    )

    assert tick["source_time"] == "20260827 09:31:00"
    assert tick["received_time"] == "2026-08-27T09:31:08+08:00"
    assert tick["age_seconds"] == pytest.approx(8.0)


def test_big_qmt_helper_does_not_invent_age_for_unparseable_source_time():
    """验证源时间不可解析时保持缺失，使上游按合同失败关闭。

    Returns:
        None。
    """

    helper = _load_helper()

    tick = helper._enrich_tick(
        None,
        "000001.SZ",
        {
            "lastPrice": 12.3,
            "timetag": "unknown",
            "age_seconds": 0.0,
            "received_time": "old-received-time",
        },
        "2026-08-27T09:31:08+08:00",
    )

    assert "age_seconds" not in tick
    assert tick["received_time"] == "2026-08-27T09:31:08+08:00"


def test_big_qmt_helper_overwrites_raw_observation_metadata():
    """验证原始 tick 中的旧观察字段不能覆盖本次查询证据。

    Returns:
        None。
    """

    helper = _load_helper()

    tick = helper._enrich_tick(
        None,
        "000001.SZ",
        {
            "lastPrice": 12.3,
            "timetag": "20260827 09:31:00",
            "age_seconds": 0.0,
            "received_time": "old-received-time",
            "query_completed_time": "old-query-time",
            "source": "old-source",
            "feed_health": {"status": "stale"},
        },
        "2026-08-27T09:31:08+08:00",
    )

    assert tick["age_seconds"] == pytest.approx(8.0)
    assert tick["received_time"] == "2026-08-27T09:31:08+08:00"
    assert tick["query_completed_time"] == "2026-08-27T09:31:08+08:00"
    assert tick["source"] == "big_qmt_full_tick"
    assert tick["feed_health"]["status"] == "healthy"


def test_big_qmt_helper_does_not_clamp_future_event_time_to_zero():
    """验证事件时间晚于接收时间时不伪造零年龄。

    Returns:
        None。
    """

    helper = _load_helper()

    tick = helper._enrich_tick(
        None,
        "000001.SZ",
        {"lastPrice": 12.3, "timetag": "20260827 09:31:09"},
        "2026-08-27T09:31:08+08:00",
    )

    assert "age_seconds" not in tick


def test_big_qmt_helper_prefers_average_open_price_over_negative_diluted_cost():
    """验证持仓平均成本优先采用 QMT 平均开仓价并拒绝负摊薄字段。

    Returns:
        None。
    """

    helper = _load_helper()
    position = SimpleNamespace(
        m_strInstrumentID="159967",
        m_strExchangeID="SZ",
        m_nVolume=300,
        m_nCanUseVolume=300,
        m_dAvgOpenPrice=0.81,
        m_dOpenPrice=-58.64929996666666,
        m_dMarketValue=240.0,
        m_dLastPrice=0.80,
    )

    result = helper._position_to_dict(position)

    assert result["avg_cost"] == pytest.approx(0.81)
    assert result["cost_basis"] == pytest.approx(0.81)


def test_big_qmt_helper_replaces_all_invalid_cost_fields_with_zero():
    """验证所有成本候选均为负数时不把非法成本送入父账户同步。

    Returns:
        None。
    """

    helper = _load_helper()
    position = SimpleNamespace(
        m_strInstrumentID="159967",
        m_strExchangeID="SZ",
        m_nVolume=300,
        m_nCanUseVolume=300,
        m_dAvgOpenPrice=-1.0,
        m_dOpenPrice=-58.0,
    )

    result = helper._position_to_dict(position)

    assert result["avg_cost"] == 0.0
    assert result["cost_basis"] == 0.0


def test_big_qmt_gateway_handler_reads_request_headers():
    helper = _load_helper()
    handler = object.__new__(helper._GatewayHandler)
    handler.request = SimpleNamespace(
        headers=HTTPHeaders({"X-BulletTrade-Request-Id": "r-headers"})
    )

    assert handler._request_id() == "r-headers"


def test_runtime_health_reports_gateway_build_id():
    """核对健康信息的 helper 构建号；无输入，返回 None，不启动服务。"""
    helper = _load_helper()
    runtime = helper._GatewayRuntime()

    health = runtime.health()

    assert helper.GATEWAY_BUILD_ID == "20261214_log_fallback_v1"
    assert health["gateway_build_id"] == helper.GATEWAY_BUILD_ID


def test_helper_uses_daily_log_rotation_with_five_backups():
    helper = _load_helper()

    handlers = [
        handler
        for handler in helper.LOGGER.handlers
        if isinstance(handler, TimedRotatingFileHandler)
    ]

    assert handlers
    assert helper.LOG_ROTATE_WHEN == "midnight"
    assert helper.LOG_ROTATE_INTERVAL == 1
    assert helper.LOG_BACKUP_COUNT == 5
    assert handlers[0].backupCount == 5

    health = helper._GatewayRuntime().health()
    assert health["log_rotate_when"] == "midnight"
    assert health["log_rotate_interval"] == 1
    assert health["log_backup_count"] == 5
    assert health["log_rotate_utc"] is False
    assert health["log_file_size_bytes"] >= 0


def test_helper_denied_log_open_keeps_native_output(monkeypatch, capsys):
    """用补丁与捕获夹具验证首次打开受限只告警一次，重载可恢复写入，返回 None。"""
    attempts = []

    def deny_open(handler):
        """接收文件处理器，记录尝试并抛出权限异常，不创建文件，无返回值。"""
        attempts.append(handler.baseFilename)
        raise PermissionError("Forbidden fileIO")

    with monkeypatch.context() as patch:
        patch.setattr(TimedRotatingFileHandler, "_open", deny_open)
        helper = _load_helper()
        helper._emit("info", "第一条请求")
        helper._emit("warning", "第二条请求")

    output = capsys.readouterr()
    assert attempts == [helper.LOG_FILE]
    assert output.out.count("文件日志权限被拒") == 1
    assert "第一条请求" in output.out and "第二条请求" in output.out
    assert "Logging error" not in output.err
    reloaded = _load_helper()
    handlers = [h for h in reloaded.LOGGER.handlers if getattr(h, "baseFilename", None) == helper.LOG_FILE]
    assert len(handlers) == 1
    assert handlers[0].stream is not None


def test_helper_denied_rollover_preserves_other_logs(tmp_path, monkeypatch, capsys):
    """用临时目录和补丁验证跨日拒绝仅影响该文件，正常写入与其他错误仍可观察，返回 None。"""
    helper = _load_helper()
    path = tmp_path / "daily.log"
    handler = helper._QmtLogHandler(str(path), when="midnight", encoding="utf-8", delay=True)
    record = helper.LOGGER.makeRecord("qmt", 20, __file__, 1, "正常写入", (), None)
    attempts = []

    def deny_rollover():
        """无参数，记录轮转次数并抛出权限异常以模拟 QMT 拒绝，无返回值。"""
        attempts.append(1)
        raise PermissionError("Forbidden fileIO")

    try:
        handler.handle(record)
        assert path.read_text(encoding="utf-8").strip() == "正常写入"
        monkeypatch.setattr(handler, "doRollover", deny_rollover)
        handler.rolloverAt = 0
        handler.handle(record)
        handler.handle(record)
        assert attempts == [1]
        output = capsys.readouterr()
        assert output.out.count("文件日志权限被拒") == 1
        assert "Logging error" not in output.err
        helper._emit("info", "原生日志仍可用")
        assert "原生日志仍可用" in capsys.readouterr().out
    finally:
        handler.close()


def test_helper_non_permission_log_errors_are_visible(tmp_path, monkeypatch, capsys):
    """用临时路径、补丁和捕获夹具核实普通 I/O 错误不会被误判为权限限制，返回 None。"""
    helper = _load_helper()
    path = tmp_path / "recover.log"
    handler = helper._QmtLogHandler(str(path), delay=True, encoding="utf-8")
    record = helper.LOGGER.makeRecord("qmt", 20, __file__, 1, "恢复写入", (), None)

    def fail_open():
        """无参数，模拟临时设备故障抛出 OSError，无返回值。"""
        raise OSError("temporary failure")

    try:
        with monkeypatch.context() as patch:
            patch.setattr(handler, "_open", fail_open)
            handler.handle(record)
        assert "temporary failure" in capsys.readouterr().err
        handler.handle(record)
        assert path.read_text(encoding="utf-8").strip() == "恢复写入"
    finally:
        handler.close()


def test_runtime_reports_context_missing_for_current_tick_without_context():
    helper = _load_helper()
    runtime = helper._GatewayRuntime()
    runtime.direct_dispatch = True

    response = runtime.submit(
        "current_tick", {"security": "000001.XSHE", "request_id": "r-no-context"}
    )

    assert response["ok"] is False
    assert response["code"] == "QMT_CONTEXT_NOT_READY"
    assert runtime.request_queue.qsize() == 0
    health = runtime.health()
    assert health["current_action"] is None
    assert health["last_action"] == "current_tick"
    assert health["last_action_request_id"] == "r-no-context"
    assert health["last_action_elapsed_ms"] >= 0.0


def test_runtime_dispatches_account_actions_without_context(monkeypatch):
    helper = _load_helper()
    monkeypatch.setattr(helper, "ACCOUNT_ID", "change_me_account_id")
    runtime = helper._GatewayRuntime()
    runtime.direct_dispatch = True

    monkeypatch.setattr(
        helper,
        "get_trade_detail_data",
        lambda account_id, account_type, detail_type, *args: [_FakeAccount()]
        if detail_type == "account"
        else [],
        raising=False,
    )

    response = runtime.submit("account", {"request_id": "r-account"})

    assert response["ok"] is False
    assert response["code"] == "ACCOUNT_NOT_CONFIGURED"
    assert runtime.request_queue.qsize() == 0

    response = runtime.submit("account", {"request_id": "r-account-2", "account_id": "demo"})

    assert response["ok"] is True
    assert response["value"]["account_id"] == "demo"
    assert response["value"]["available_cash"] == 123.0
    assert response["value"]["total_value"] == 456.0


def test_runtime_bypasses_queue_for_account_actions_even_with_context(monkeypatch):
    helper = _load_helper()
    runtime = helper._GatewayRuntime()
    runtime.direct_dispatch = False
    runtime.context_info = _FakeContext()

    monkeypatch.setattr(
        helper,
        "get_trade_detail_data",
        lambda account_id, account_type, detail_type, *args: [_FakeAccount()]
        if detail_type == "account"
        else [],
        raising=False,
    )

    response = runtime.submit("account", {"request_id": "r-account-direct", "account_id": "demo"})

    assert response["ok"] is True
    assert response["value"]["account_id"] == "demo"
    assert runtime.request_queue.qsize() == 0


def test_runtime_does_not_queue_when_context_missing_even_in_queue_mode():
    helper = _load_helper()
    runtime = helper._GatewayRuntime()
    runtime.direct_dispatch = False

    response = runtime.submit("history", {"security": "000001.XSHE", "request_id": "r-history"})

    assert response["ok"] is False
    assert response["code"] == "QMT_CONTEXT_NOT_READY"
    assert runtime.request_queue.qsize() == 0


def test_big_qmt_helper_dispatches_non_tick_data_apis(monkeypatch):
    """核对非 tick 路由和旧事件字段；输入替身夹具，返回 None，仅调用假 QMT 上下文。"""
    helper = _load_helper()
    context = _FakeContext()
    download_calls = []
    monkeypatch.setattr(
        helper,
        "download_history_data",
        lambda *args, **kwargs: download_calls.append((args, kwargs)),
        raising=False,
    )

    history = helper._dispatch_qmt_action(
        context,
        "history",
        {"security": "000001.XSHE", "fields": "open,close", "frequency": "daily"},
    )
    assert history["ok"] is True
    assert history["value"]["dtype"] == "dataframe"
    assert history["value"]["columns"] == ["index", "open", "close"]
    assert history["value"]["records"] == [["20260701", 1.0, 2.0]]
    assert history["value"]["index_columns"] == ["index"]
    assert history["value"]["index_names"] == [None]
    assert context.history_call[0] == ["open", "close"]
    assert context.history_call[1] == ["000001.SZ"]
    assert context.history_call[2]["period"] == "1d"
    assert download_calls[0][0] == ("000001.SZ", "1d", "", "")

    trade_days = helper._dispatch_qmt_action(
        context, "trade_days", {"security": "000001.XSHE", "count": 1}
    )
    assert trade_days["ok"] is True
    assert trade_days["value"]["values"] == ["20260701"]
    assert context.trade_days_call[0] == "000001.SZ"

    security_info = helper._dispatch_qmt_action(
        context, "security_info", {"security": "000001.XSHE"}
    )
    assert security_info["ok"] is True
    assert security_info["value"]["display_name"] == "Ping An Bank"
    assert security_info["value"]["qmt_security"] == "000001.SZ"
    assert security_info["value"]["qmt_code"] == "000001.SZ"
    assert security_info["value"]["code"] == "000001.XSHE"
    assert security_info["value"]["start_date"] == "1991-04-03T00:00:00"
    assert security_info["value"]["end_date"] == "2200-01-01T00:00:00"
    assert context.security_info_call[0] == "000001.SZ"

    cache = helper._dispatch_qmt_action(
        context,
        "ensure_cache",
        {"security": "000001.XSHE", "frequency": "minute", "start": "20260701", "end": "20260701"},
    )
    assert cache["ok"] is True
    assert download_calls[1][0] == ("000001.SZ", "1m", "20260701", "20260701")

    all_securities = helper._dispatch_qmt_action(context, "all_securities", {"types": ["stock"]})
    assert all_securities["ok"] is True
    assert all_securities["value"]["columns"] == [
        "display_name",
        "name",
        "start_date",
        "end_date",
        "type",
        "qmt_code",
    ]
    assert all_securities["value"]["records"][0][0] == "000001.XSHE"
    assert all_securities["value"]["records"][0][1] == "Ping An Bank"
    assert all_securities["value"]["records"][0][3] == "1991-04-03T00:00:00"
    assert all_securities["value"]["records"][0][4] is None
    assert all_securities["value"]["records"][0][5] == "stock"

    etf_securities = helper._dispatch_qmt_action(context, "all_securities", {"types": ["etf"]})
    assert etf_securities["ok"] is True
    assert context.sector_calls[-1] == "\u6caa\u6df1ETF"
    assert etf_securities["value"]["records"][0][5] == "etf"

    index_stocks = helper._dispatch_qmt_action(
        context, "index_stocks", {"index_symbol": "000300.XSHG"}
    )
    assert index_stocks["ok"] is True
    assert index_stocks["value"]["stocks"] == ["000001.XSHE", "000002.XSHE"]
    assert index_stocks["value"]["source"] == "sector_fallback"

    split_dividend = helper._dispatch_qmt_action(
        context,
        "split_dividend",
        {"security": "000001.XSHE", "start": "20200101", "end": "20201231"},
    )
    assert split_dividend["ok"] is True
    legacy_fields = ("security", "date", "security_type", "scale_factor", "bonus_pre_tax", "per_base")
    assert [
        {field: event[field] for field in legacy_fields}
        for event in split_dividend["value"]["events"]
    ] == [
        {
            "security": "000001.XSHE",
            "date": "2020-01-01",
            "security_type": "stock",
            "scale_factor": 1.0,
            "bonus_pre_tax": 1.0,
            "per_base": 10,
        }
    ]


def test_big_qmt_helper_history_preserves_stime_index(monkeypatch):
    helper = _load_helper()
    context = _FakeContextHistoryWithStime()
    monkeypatch.setattr(
        helper, "download_history_data", lambda *args, **kwargs: None, raising=False
    )

    history = helper._dispatch_qmt_action(
        context,
        "history",
        {"security": "000001.XSHE", "fields": ["open", "close"], "count": 1},
    )

    assert history["ok"] is True
    assert history["value"]["columns"] == ["stime", "open", "close"]
    assert history["value"]["records"] == [["20260701093000", 1.0, 2.0]]
    assert history["value"]["index_columns"] == ["stime"]
    assert history["value"]["index_names"] == ["stime"]


def test_big_qmt_helper_history_normalizes_standard_dates_without_losing_minute_time(
    monkeypatch,
):
    """验证标准日期可供 QMT 使用，分钟时间不会被截成当天零点。

    Args:
        monkeypatch: pytest 提供的运行时替换工具。

    Returns:
        None。
    """

    helper = _load_helper()
    context = _FakeContext()
    download_calls = []
    monkeypatch.setattr(
        helper,
        "download_history_data",
        lambda *args, **kwargs: download_calls.append((args, kwargs)),
        raising=False,
    )

    daily = helper._dispatch_qmt_action(
        context,
        "history",
        {
            "security": "000001.XSHE",
            "fields": ["open"],
            "frequency": "daily",
            "start": "2026-07-01",
            "end": "2026-07-02",
        },
    )

    assert daily["ok"] is True
    assert download_calls[0][0] == ("000001.SZ", "1d", "20260701", "20260702")
    assert context.history_call[2]["start_time"] == "20260701"
    assert context.history_call[2]["end_time"] == "20260702"

    minute = helper._dispatch_qmt_action(
        context,
        "history",
        {
            "security": "000001.XSHE",
            "fields": ["open"],
            "frequency": "minute",
            "start": "2026-07-01 09:31:00",
            "end": "2026-07-01 09:32:00",
        },
    )

    assert minute["ok"] is True
    assert download_calls[1][0] == (
        "000001.SZ",
        "1m",
        "20260701093100",
        "20260701093200",
    )
    assert context.history_call[2]["start_time"] == "20260701093100"
    assert context.history_call[2]["end_time"] == "20260701093200"


def test_big_qmt_helper_history_maps_money_to_amount_and_restores_time_index(monkeypatch):
    """验证 public money 映射到 QMT amount，并在客户端恢复时间索引。

    Args:
        monkeypatch: pytest 提供的运行时替换工具。

    Returns:
        None。
    """

    helper = _load_helper()
    context = _FakeContext()

    def _get_market_data_ex(fields, stock_code, **kwargs):
        """返回带未命名时间索引和 QMT amount 字段的模拟历史行情。

        Args:
            fields: QMT 原生字段列表。
            stock_code: QMT 证券代码列表。
            **kwargs: QMT 历史行情查询参数。

        Returns:
            dict: 按 QMT 证券代码组织的 DataFrame。
        """

        context.history_call = (fields, stock_code, kwargs)
        frame = pd.DataFrame(
            {"open": [10.0], "amount": [123456.0]},
            index=pd.DatetimeIndex(["2026-07-01"]),
        )
        return {stock_code[0]: frame}

    context.get_market_data_ex = _get_market_data_ex
    monkeypatch.setattr(
        helper, "download_history_data", lambda *args, **kwargs: None, raising=False
    )

    history = helper._dispatch_qmt_action(
        context,
        "history",
        {"security": "000001.XSHE", "fields": ["open", "money"], "count": 1},
    )

    assert history["ok"] is True
    assert context.history_call[0] == ["open", "amount"]
    assert history["value"]["columns"] == ["index", "open", "money"]
    assert history["value"]["records"] == [["2026-07-01T00:00:00", 10.0, 123456.0]]

    restored = _dataframe_from_payload(history["value"])
    assert isinstance(restored.index, pd.DatetimeIndex)
    assert restored.index.tolist() == [pd.Timestamp("2026-07-01")]
    assert restored.columns.tolist() == ["open", "money"]
    assert restored.iloc[0]["money"] == 123456.0


def test_big_qmt_helper_history_uses_miniqmt_ratio_dividend_types(monkeypatch):
    helper = _load_helper()
    context = _FakeContext()
    monkeypatch.setattr(
        helper, "download_history_data", lambda *args, **kwargs: None, raising=False
    )

    helper._dispatch_qmt_action(
        context,
        "history",
        {"security": "000001.XSHE", "fields": ["open"], "fq": "pre", "count": 1},
    )
    assert context.history_call[2]["dividend_type"] == "front_ratio"

    helper._dispatch_qmt_action(
        context,
        "history",
        {"security": "000001.XSHE", "fields": ["open"], "fq": "post", "count": 1},
    )
    assert context.history_call[2]["dividend_type"] == "back_ratio"


def test_big_qmt_helper_history_returns_error_when_auto_ensure_fails():
    helper = _load_helper()
    context = _FakeContext()

    history = helper._dispatch_qmt_action(
        context,
        "history",
        {"security": "000001.XSHE", "fields": ["open"], "count": 1},
    )

    assert history["ok"] is False
    assert history["code"] == "QMT_API_NOT_READY"
    assert context.history_call is None


def test_big_qmt_helper_history_ignores_auto_download_false_for_correctness(monkeypatch):
    helper = _load_helper()
    context = _FakeContext()
    download_calls = []
    monkeypatch.setattr(
        helper,
        "download_history_data",
        lambda *args, **kwargs: download_calls.append((args, kwargs)),
        raising=False,
    )

    history = helper._dispatch_qmt_action(
        context,
        "history",
        {"security": "000001.XSHE", "fields": ["open"], "count": 1, "auto_download": False},
    )

    assert history["ok"] is True
    assert len(download_calls) == 1
    assert context.history_call[1] == ["000001.SZ"]


def test_big_qmt_helper_index_stocks_prefers_index_weight(monkeypatch):
    helper = _load_helper()
    context = _FakeContextWithIndexWeight()
    download_calls = []
    monkeypatch.setattr(
        helper,
        "download_index_weight",
        lambda *args, **kwargs: download_calls.append(args),
        raising=False,
    )

    response = helper._dispatch_qmt_action(context, "index_stocks", {"index_symbol": "000300.XSHG"})

    assert response["ok"] is True
    assert response["value"]["stocks"] == ["600000.XSHG", "000001.XSHE"]
    assert response["value"]["values"] == ["600000.XSHG", "000001.XSHE"]
    assert response["value"]["source"] == "get_index_weight"
    assert context.index_weight_call == "000300.SH"
    assert context.sector_calls == []
    assert download_calls == [()]


def test_big_qmt_helper_history_rounds_adjusted_prices_like_miniqmt():
    helper = _load_helper()

    stock = helper._normalize_history_payload(
        {
            "dtype": "dataframe",
            "columns": ["open", "high", "low", "close", "volume"],
            "records": [[10.51463626, 10.53400023, 10.4178164, 10.42749839, 747632.0]],
        },
        "000001.XSHE",
    )
    etf = helper._normalize_history_payload(
        {
            "dtype": "dataframe",
            "columns": ["open", "high", "low", "close", "volume"],
            "records": [[6.15851537, 6.20554635, 6.15215984, 6.19156417, 9597201.0]],
        },
        "510300.XSHG",
    )

    assert stock["records"] == [[10.51, 10.53, 10.42, 10.43, 747632.0]]
    assert etf["records"] == [[6.159, 6.206, 6.152, 6.192, 9597201.0]]


def test_big_qmt_helper_minute_history_uses_miniqmt_volume_unit():
    helper = _load_helper()

    minute = helper._normalize_history_payload(
        {
            "dtype": "dataframe",
            "columns": ["open", "close", "volume"],
            "records": [[10.29, 10.29, 7724.0]],
        },
        "000001.XSHE",
        "1m",
    )

    assert minute["records"] == [[10.29, 10.29, 772400.0]]


def test_big_qmt_helper_trade_days_falls_back_to_daily_history_index():
    helper = _load_helper()
    context = _FakeContextTradeDaysFallback()

    response = helper._dispatch_qmt_action(
        context,
        "trade_days",
        {"security": "000001.XSHE", "start": "20260701", "end": "20260702", "count": 2},
    )

    assert response["ok"] is True
    assert response["value"]["values"] == ["20260701", "20260702"]


def test_big_qmt_helper_trade_days_normalizes_dash_dates_for_qmt():
    helper = _load_helper()
    context = _FakeContext()

    response = helper._dispatch_qmt_action(
        context,
        "trade_days",
        {"security": "000001.XSHE", "start": "2026-07-03", "end": "2026-07-03", "count": 1},
    )

    assert response["ok"] is True
    assert context.trade_days_call == ("000001.SZ", "20260703", "20260703", 1, "1d")


def test_big_qmt_helper_trade_days_fallback_uses_normalized_dates():
    helper = _load_helper()
    context = _FakeContextTradeDaysFallback()

    response = helper._dispatch_qmt_action(
        context,
        "trade_days",
        {"security": "000001.XSHE", "start": "2026-07-01", "end": "2026-07-02", "count": 2},
    )

    assert response["ok"] is True
    assert context.history_call[2]["start_time"] == "20260701"
    assert context.history_call[2]["end_time"] == "20260702"


def test_big_qmt_helper_trade_days_uses_default_security_when_missing_symbol():
    helper = _load_helper()
    context = _FakeContext()

    response = helper._dispatch_qmt_action(
        context,
        "trade_days",
        {"start": "20260701", "end": "20260702", "count": 2},
    )

    assert response["ok"] is True
    assert context.trade_days_call[0] == "000001.SZ"


def test_big_qmt_helper_merges_order_and_trade_sources(monkeypatch):
    helper = _load_helper()
    qmt_order = _FakeOrder("order-qmt")
    manual_order = _FakeOrder("order-manual", code="600000", exchange="SH")
    qmt_trade = _FakeTrade("trade-qmt", "order-qmt")
    manual_trade = _FakeTrade("trade-manual", "order-manual", code="600000", exchange="SH")

    def fake_getter(account_id, account_type, detail_type, *args):
        source = args[0] if args else None
        if detail_type == "order" and source == "qmt":
            return [qmt_order]
        if detail_type == "order" and source is None:
            return [qmt_order, manual_order]
        if detail_type == "deal" and source == "qmt":
            return [qmt_trade]
        if detail_type == "trade" and source is None:
            return [manual_trade]
        return []

    monkeypatch.setattr(helper, "get_trade_detail_data", fake_getter, raising=False)

    orders = helper._query_orders("demo", "stock")
    trades = helper._query_trades("demo", "stock")

    assert [item["order_id"] for item in orders] == ["order-qmt", "order-manual"]
    assert [item["trade_id"] for item in trades] == ["trade-qmt", "trade-manual"]
    assert orders[1]["security"] == "600000.XSHG"


def test_big_qmt_helper_debug_scans_trade_detail_combinations(monkeypatch):
    helper = _load_helper()

    def fake_getter(account_id, account_type, detail_type, *args):
        source = args[0] if args else None
        if detail_type == "order" and source == "qmt":
            return [_FakeOrder("order-qmt")]
        if detail_type == "order" and source is None:
            return [_FakeOrder("order-default")]
        if detail_type == "deal":
            return [_FakeTrade("trade", "order-qmt")]
        return []

    monkeypatch.setattr(helper, "get_trade_detail_data", fake_getter, raising=False)

    response = helper._dispatch_qmt_action(
        None,
        "debug_trade_detail",
        {
            "account_id": "demo",
            "detail_types": "order,deal",
            "sources": "qmt,default",
            "limit": 1,
            "request_id": "r-debug",
        },
    )

    assert response["ok"] is True
    results = response["value"]["results"]
    by_key = {(item["detail_type"], item["source"]): item for item in results}
    assert by_key[("order", "qmt")]["row_count"] == 1
    assert by_key[("order", "default")]["samples"][0]["m_strOrderSysID"] == "order-default"
    assert by_key[("deal", "qmt")]["row_count"] == 1


def test_big_qmt_helper_accepts_article_order_payload(monkeypatch):
    helper = _load_helper()
    calls = []

    def fake_passorder(*args):
        calls.append(args)
        return "order-ref-1"

    monkeypatch.setattr(helper, "passorder", fake_passorder, raising=False)

    response = helper._dispatch_qmt_action(
        _FakeContext(),
        "place_order",
        {
            "stock": "000001.SZ",
            "volume": 100,
            "price": 10.0,
            "prType": 5,
            "side": "BUY",
            "account_id": TEST_ACCOUNT_ID,
            "request_id": "r-order",
        },
    )

    assert response["ok"] is True
    assert response["value"]["order_ref"] == "order-ref-1"
    assert response["value"]["passorder_return_type"] == "str"
    assert response["value"]["security"] == "000001.XSHE"
    assert response["value"]["qmt_security"] == "000001.SZ"
    assert calls[0][0] == 23
    assert calls[0][1] == 1101
    assert calls[0][2] == TEST_ACCOUNT_ID
    assert calls[0][3] == "000001.SZ"
    assert calls[0][4] == 5
    assert calls[0][5] == 10.0
    assert calls[0][6] == 100
    assert calls[0][7] == "qmt"
    assert calls[0][8] == helper.PASSORDER_QUICK_TRADE
    assert str(calls[0][9]).startswith("BT")
    assert isinstance(calls[0][10], _FakeContext)
    assert response["value"]["passorder_signature"] == "official_user_order_id"


def test_big_qmt_helper_marks_zero_passorder_return_submit_unknown(monkeypatch, tmp_path):
    helper = _load_helper()

    monkeypatch.setattr(helper, "LOG_FILE", str(tmp_path / "gateway.log"))
    helper.ORDER_TAG_STORE_LOADED = False
    helper.ORDER_TAGS_BY_ID = {}
    helper.PENDING_ORDER_TAGS = []
    monkeypatch.setattr(helper, "passorder", lambda *args: 0, raising=False)

    response = helper._dispatch_qmt_action(
        _FakeContext(),
        "place_order",
        {
            "stock": "000001.SZ",
            "volume": 100,
            "price": 10.0,
            "prType": 11,
            "side": "BUY",
            "account_id": TEST_ACCOUNT_ID,
            "sub_account_id": "sub-a",
            "order_remark": "bt:zero",
            "qmt_user_order_id": "BTZERO",
            "request_id": "r-order-zero",
        },
    )

    assert response["ok"] is True
    assert response["value"]["status"] == "submit_unknown"
    assert response["value"]["submit_unknown"] is True
    assert response["value"]["order_id"] == ""
    assert response["value"]["passorder_return"] == 0
    assert response["value"]["quick_trade"] == helper.PASSORDER_QUICK_TRADE
    assert response["value"]["order_tag_recorded"] is True
    assert helper.PENDING_ORDER_TAGS[-1]["order_remark"] == "sub:sub-a|bt:zero"
    assert helper.PENDING_ORDER_TAGS[-1]["qmt_user_order_id"] == "BTZERO"


def test_big_qmt_helper_allows_request_quick_trade_override(monkeypatch):
    helper = _load_helper()
    calls = []

    def fake_passorder(*args):
        calls.append(args)
        return "order-ref-quick"

    monkeypatch.setattr(helper, "passorder", fake_passorder, raising=False)

    response = helper._dispatch_qmt_action(
        _FakeContext(),
        "place_order",
        {
            "stock": "000001.SZ",
            "volume": 100,
            "price": 10.0,
            "prType": 11,
            "side": "BUY",
            "account_id": TEST_ACCOUNT_ID,
            "quick_trade": 0,
            "request_id": "r-order-quick",
        },
    )

    assert response["ok"] is True
    assert response["value"]["quick_trade"] == 0
    assert calls[0][8] == 0


def test_big_qmt_helper_encodes_virtual_account_and_sends_qmt_user_order_id(monkeypatch, tmp_path):
    helper = _load_helper()
    calls = []

    def fake_passorder(*args):
        calls.append(args)
        return "order-ref-sub"

    monkeypatch.setattr(helper, "LOG_FILE", str(tmp_path / "gateway.log"))
    helper.ORDER_TAG_STORE_LOADED = False
    helper.ORDER_TAGS_BY_ID = {}
    helper.PENDING_ORDER_TAGS = []
    monkeypatch.setattr(helper, "passorder", fake_passorder, raising=False)

    response = helper._dispatch_qmt_action(
        _FakeContext(),
        "place_order",
        {
            "security": "000001.XSHE",
            "amount": 100,
            "price": 10.0,
            "side": "BUY",
            "account_id": TEST_ACCOUNT_ID,
            "sub_account_id": "sub-a",
            "order_remark": "bt:alpha:abcd1234",
            "qmt_user_order_id": "QMT-USER-1",
            "request_id": "r-order-sub",
        },
    )

    assert response["ok"] is True
    assert response["value"]["order_remark"] == "sub:sub-a|bt:alpha:abcd1234"
    assert response["value"]["qmt_user_order_id"] == "QMT-USER-1"
    assert response["value"]["passorder_signature"] == "official_user_order_id"
    assert response["value"]["sub_account_id"] == "sub-a"
    assert response["value"]["order_tag_recorded"] is True
    assert len(calls[0]) == 11
    assert calls[0][7] == "qmt"
    assert calls[0][9] == "QMT-USER-1"


def test_big_qmt_helper_falls_back_to_article_passorder_signature_for_remark(monkeypatch, tmp_path):
    helper = _load_helper()
    calls = []

    def fake_passorder(*args):
        calls.append(args)
        if len(args) == 11:
            raise TypeError("old passorder signature")
        return "order-ref-old"

    monkeypatch.setattr(helper, "LOG_FILE", str(tmp_path / "gateway.log"))
    helper.ORDER_TAG_STORE_LOADED = False
    helper.ORDER_TAGS_BY_ID = {}
    helper.PENDING_ORDER_TAGS = []
    monkeypatch.setattr(helper, "PASSORDER_USE_REMARK_SIGNATURE", True)
    monkeypatch.setattr(helper, "passorder", fake_passorder, raising=False)

    response = helper._dispatch_qmt_action(
        _FakeContext(),
        "place_order",
        {
            "security": "000001.XSHE",
            "amount": 100,
            "price": 10.0,
            "side": "BUY",
            "account_id": TEST_ACCOUNT_ID,
            "sub_account_id": "sub-a",
            "order_remark": "bt:alpha:abcd1234",
            "request_id": "r-order-old",
        },
    )

    assert response["ok"] is True
    assert [len(item) for item in calls] == [11, 10]
    assert calls[-1][7] == "qmt"
    assert response["value"]["passorder_signature"] == "article"
    assert response["value"]["passorder_fallback_error"] == "old passorder signature"


def test_big_qmt_helper_filters_orders_and_trades_by_virtual_account(monkeypatch, tmp_path):
    helper = _load_helper()
    order_a = _FakeOrder("order-a", remark="sub:sub-a|bt:a")
    order_b = _FakeOrder("order-b", code="600000", exchange="SH", remark="sub:sub-b|bt:b")
    trade_a = _FakeTrade("trade-a", "order-a", remark="")
    trade_b = _FakeTrade("trade-b", "order-b", code="600000", exchange="SH", remark="")

    def fake_getter(account_id, account_type, detail_type, *args):
        source = args[0] if args else None
        if source == "qmt":
            return []
        if detail_type == "order":
            return [order_a, order_b]
        if detail_type == "deal":
            return [trade_a, trade_b]
        return []

    monkeypatch.setattr(helper, "get_trade_detail_data", fake_getter, raising=False)

    orders = helper._dispatch_qmt_action(
        None,
        "orders",
        {"account_id": "demo", "sub_account_id": "sub-a", "request_id": "r-orders-sub"},
    )
    trades = helper._dispatch_qmt_action(
        None,
        "trades",
        {"account_id": "demo", "sub_account_id": "sub-a", "request_id": "r-trades-sub"},
    )

    assert [item["order_id"] for item in orders["value"]["orders"]] == ["order-a"]
    assert orders["value"]["orders"][0]["sub_account_id"] == "sub-a"
    assert [item["trade_id"] for item in trades["value"]["trades"]] == ["trade-a"]
    assert trades["value"]["trades"][0]["order_remark"] == "sub:sub-a|bt:a"
    assert trades["value"]["trades"][0]["sub_account_id"] == "sub-a"


def test_big_qmt_helper_matches_pending_virtual_order_tag_when_qmt_remark_is_short_id(
    monkeypatch, tmp_path
):
    helper = _load_helper()
    order = _FakeOrder("order-new", volume=100, traded=0, remark="BTSHORTID")
    order.m_dLimitPrice = 1.0
    trade = _FakeTrade("trade-new", "order-new", remark="BTSHORTID")

    monkeypatch.setattr(helper, "LOG_FILE", str(tmp_path / "gateway.log"))
    helper.ORDER_TAG_STORE_LOADED = False
    helper.ORDER_TAGS_BY_ID = {}
    helper.PENDING_ORDER_TAGS = []
    helper._remember_order_tag(
        None,
        {
            "security": "000001.XSHE",
            "qmt_security": "000001.SZ",
            "side": "BUY",
            "amount": 100,
            "price": 1.0,
            "qmt_user_order_id": "BTSHORTID",
            "order_remark": "sub:sub-a|bt:a",
            "remark": "sub:sub-a|bt:a",
            "strategy_name": "alpha",
            "sub_account_id": "sub-a",
            "virtual_account_id": "sub-a",
        },
    )

    def fake_getter(account_id, account_type, detail_type, *args):
        source = args[0] if args else None
        if source == "qmt":
            return []
        if detail_type == "order":
            return [order]
        if detail_type == "deal":
            return [trade]
        return []

    monkeypatch.setattr(helper, "get_trade_detail_data", fake_getter, raising=False)

    orders = helper._dispatch_qmt_action(
        None,
        "orders",
        {"account_id": "demo", "sub_account_id": "sub-a", "request_id": "r-orders-pending"},
    )
    trades = helper._dispatch_qmt_action(
        None,
        "trades",
        {"account_id": "demo", "sub_account_id": "sub-a", "request_id": "r-trades-pending"},
    )

    assert [item["order_id"] for item in orders["value"]["orders"]] == ["order-new"]
    assert orders["value"]["orders"][0]["order_remark"] == "sub:sub-a|bt:a"
    assert orders["value"]["orders"][0]["qmt_user_order_id"] == "BTSHORTID"
    assert orders["value"]["orders"][0]["sub_account_id"] == "sub-a"
    assert [item["trade_id"] for item in trades["value"]["trades"]] == ["trade-new"]
    assert trades["value"]["trades"][0]["order_remark"] == "sub:sub-a|bt:a"
    assert trades["value"]["trades"][0]["qmt_user_order_id"] == "BTSHORTID"
    assert trades["value"]["trades"][0]["sub_account_id"] == "sub-a"


def test_big_qmt_helper_uses_deal_price_fallback():
    helper = _load_helper()
    trade = _FakeTrade("trade-price", "order-price")
    trade.m_dTradePrice = 0.0
    trade.m_dPrice = 8.75

    result = helper._trade_to_dict(trade)

    assert result["price"] == 8.75


def test_big_qmt_helper_date_filter_accepts_epoch_milliseconds():
    helper = _load_helper()

    assert helper._date_digits("673113600000") == "19910502"
    assert helper._date_in_range("673113600000", "19900101", "19991231") is True
    assert helper._date_in_range("673113600000", "20100101", "20260701") is False
    assert helper._date_in_range("20260701000000", "20260101", "20260701") is True


def test_big_qmt_helper_split_dividend_filters_epoch_millisecond_keys(monkeypatch):
    """用完整七字段事件验证毫秒日期筛选；输入替身夹具，返回 None，不访问外部 QMT。"""
    helper = _load_helper()

    class _Context:
        """仅提供固定除权事件的假上下文，无服务器或交易状态。"""

        def get_divid_factors(self, qmt_security):
            """检查请求代码并返回事件；输入证券代码，返回完整七字段字典，无外部副作用。"""
            assert qmt_security == "000001.SZ"
            return {
                "673113600000": [1, 2, 3, 0, 0, 0, 1],
                "1278000000000": [4, 5, 6, 0, 0, 0, 1],
            }

    result = helper._dispatch_qmt_action(
        _Context(),
        "split_dividend",
        {
            "security": "000001.XSHE",
            "start": "20100101",
            "end": "20260701",
            "request_id": "r-dividend-filter",
        },
    )

    assert result["ok"] is True
    assert [item["date"] for item in result["value"]["events"]] == [
        helper._date_iso("1278000000000")
    ]
    assert result["value"]["events"][0]["bonus_pre_tax"] == 40.0
    assert result["value"]["events"][0]["per_base"] == 10


@pytest.mark.parametrize("price", [0.0, 0.762, 0.773, 0.774])
def test_bigqmt_market_tag_uses_exact_customer_identity(monkeypatch, tmp_path, price):
    """验证市价差异不丢失精确标签；输入临时目录和成交价，返回空并核对冲突。"""
    helper = _load_helper()
    monkeypatch.setattr(helper, "LOG_FILE", str(tmp_path / "helper.log"))
    helper.ORDER_TAG_STORE_LOADED = True
    tag = dict(
        security="159967.XSHE",
        side="SELL",
        amount=62900,
        price=0.762,
        pr_type=44,
        qmt_user_order_id="BT-exact",
        sub_account_id="b4-test",
        order_remark="sub:b4-test|signal:286/exec:176",
    )
    row = dict(
        order_id="real-filled",
        security="159967.XSHE",
        side="SELL",
        amount=62900,
        order_price=price,
        qmt_user_order_id="BT-exact",
        order_remark="BT-exact",
    )
    assert helper._order_matches_tag(row, tag)
    assert not helper._order_matches_tag(dict(row, qmt_user_order_id="BT-other"), tag)
    assert not helper._order_matches_tag(dict(row, side="BUY"), tag)
    assert not helper._order_matches_tag(dict(row, amount=100), tag)
    assert not helper._order_matches_tag(dict(row, sub_account_id="another"), tag)
    monkeypatch.setattr(helper, "_parse_order_epoch", lambda value: 1000)
    assert not helper._order_matches_tag(row, dict(tag, created_at=2000))
    if price in (0.773, 0.774):
        assert not helper._order_matches_tag(row, dict(tag, pr_type=11))
    helper.PENDING_ORDER_TAGS = [tag]
    helper.ORDER_TAGS_BY_ID = {}
    ambiguous = helper._attach_virtual_tags_to_orders([dict(row), dict(row, order_id="other")])
    assert all(not item.get("sub_account_id") for item in ambiguous)
    assert not helper.ORDER_TAGS_BY_ID
    helper.PENDING_ORDER_TAGS = [tag, dict(tag, sub_account_id="conflicting")]
    assert not helper._attach_virtual_tags_to_orders([dict(row)])[0].get("sub_account_id")
    helper.PENDING_ORDER_TAGS = [tag]
    result = helper._attach_virtual_tags_to_orders([dict(row)])[0]
    assert result["sub_account_id"] == "b4-test"
    helper.ORDER_TAG_STORE_LOADED = False
    helper.PENDING_ORDER_TAGS = []
    helper.ORDER_TAGS_BY_ID = {}
    assert helper._attach_virtual_tags_to_orders([dict(row)])[0]["sub_account_id"] == "b4-test"


@pytest.mark.parametrize("bound", [False, True])
@pytest.mark.parametrize("identity_case", ["missing", "conflict", "raw_conflict"])
def test_bigqmt_helper_never_fabricates_or_overrides_broker_identity(
    monkeypatch, tmp_path, bound, identity_case
):
    """验证已绑定和待绑定都保留身份缺口；输入绑定状态和冲突种类，返回空并核对标签。"""
    helper = _load_helper()
    monkeypatch.setattr(helper, "LOG_FILE", str(tmp_path / "helper.log"))
    helper.ORDER_TAG_STORE_LOADED = True
    tag = dict(
        security="159967.XSHE",
        side="SELL",
        amount=62900,
        price=0.762,
        pr_type=44,
        qmt_user_order_id="BT-local",
        sub_account_id="b4-test",
        order_remark="sub:b4-test|signal:286/exec:176",
    )
    row = dict(
        order_id="untrusted-order",
        security="159967.XSHE",
        side="SELL",
        amount=62900,
        order_price=0.762,
        qmt_user_order_id="",
        order_remark="",
    )
    if identity_case == "conflict":
        row["qmt_user_order_id"] = "BT-another"
    elif identity_case == "raw_conflict":
        row["qmt_user_order_id"] = "BT-local"
        row["raw"] = {"m_strUserOrderId": "BT-another"}
    helper.PENDING_ORDER_TAGS = [tag]
    helper.ORDER_TAGS_BY_ID = {row["order_id"]: dict(tag)} if bound else {}
    result = helper._attach_virtual_tags_to_orders([dict(row)])[0]
    assert not result.get("sub_account_id")
    assert not result.get("order_remark")
    assert result["qmt_user_order_id"] == row["qmt_user_order_id"]


def test_bigqmt_helper_keeps_unkeyed_legacy_tag_without_creating_identity(monkeypatch, tmp_path):
    """验证两端无客户键的历史标签兼容；输入临时目录，返回空并保证不会合成强身份。"""
    helper = _load_helper()
    monkeypatch.setattr(helper, "LOG_FILE", str(tmp_path / "helper.log"))
    helper.ORDER_TAG_STORE_LOADED = True
    helper.ORDER_TAGS_BY_ID = {}
    helper.PENDING_ORDER_TAGS = [
        dict(
            security="159967.XSHE",
            side="SELL",
            amount=62900,
            price=0.762,
            pr_type=11,
            sub_account_id="legacy-sub",
            order_remark="legacy-remark",
        )
    ]
    row = dict(
        order_id="legacy-order",
        security="159967.XSHE",
        side="SELL",
        amount=62900,
        order_price=0.762,
    )
    result = helper._attach_virtual_tags_to_orders([row])[0]
    assert result["sub_account_id"] == "legacy-sub"
    assert not result.get("qmt_user_order_id")
