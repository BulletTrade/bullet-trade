"""EasyTdxProvider 离线单元测试。作者：BruceLee。"""

from __future__ import annotations

from datetime import date
from unittest.mock import Mock

import pandas as pd
import pytest

from bullet_trade.data.providers.base import CORPORATE_ACTION_COLUMNS
from bullet_trade.data.providers.easy_tdx import EasyTdxProvider


class FakeMacClient:
    """模拟 easy_tdx.MacClient，用于离线验证 online 模式。"""

    def __init__(self, *args, **kwargs) -> None:
        """记录初始化参数。"""
        self.args = args
        self.kwargs = kwargs
        self.connected = False

    @classmethod
    def from_best_host(cls, *args, **kwargs):
        """模拟自动选择行情服务器。"""
        return cls(*args, **kwargs)

    def connect(self) -> None:
        """标记连接成功。"""
        self.connected = True

    def get_stock_kline(self, **kwargs) -> pd.DataFrame:
        """返回两行 K 线数据。"""
        _ = kwargs
        return pd.DataFrame(
            [
                {
                    "datetime": "2024-01-02 09:31:00",
                    "open": 10.0,
                    "high": 10.2,
                    "low": 9.9,
                    "close": 10.1,
                    "vol": 12.0,
                    "amount": 1212.0,
                },
                {
                    "datetime": "2024-01-02 09:32:00",
                    "open": 10.1,
                    "high": 10.3,
                    "low": 10.0,
                    "close": 10.2,
                    "vol": 13.0,
                    "amount": 1326.0,
                },
            ]
        )

    def get_stock_quotes(self, symbols) -> pd.DataFrame:
        """返回实时行情快照。"""
        _ = symbols
        return pd.DataFrame(
            [
                {
                    "price": 10.25,
                    "open": 10.0,
                    "high": 10.4,
                    "low": 9.9,
                    "vol": 100.0,
                    "amount": 102500.0,
                    "pre_close": 10.0,
                    "limit_up": 11.0,
                    "limit_down": 9.0,
                    "trading_status": 0,
                }
            ]
        )

    def get_stock_quotes_list(self, category, count=5000) -> pd.DataFrame:
        """返回证券列表。"""
        _ = category, count
        return pd.DataFrame([{"market": 0, "code": "000001", "name": "平安银行"}])


class RecordingMacClient(FakeMacClient):
    """记录 K 线请求参数，用于验证长区间请求不会被 8000 条截断。"""

    calls = []

    def get_stock_kline(self, **kwargs) -> pd.DataFrame:
        """记录请求并返回空数据，避免单测构造大量 K 线。"""
        self.__class__.calls.append(kwargs)
        return pd.DataFrame()


class FailingMacClient(FakeMacClient):
    """模拟连接失败的 MacClient。"""

    def connect(self) -> None:
        """抛出连接失败异常。"""
        raise OSError("connect failed")


class FactorMacClient(FakeMacClient):
    """返回跨除权日的未复权日线，用于验证 factor 构造。"""

    def get_stock_kline(self, **kwargs) -> pd.DataFrame:
        """返回两天日线，除权日前收盘价为 10 元。"""
        _ = kwargs
        return pd.DataFrame(
            [
                {
                    "datetime": "2024-01-02",
                    "open": 10.0,
                    "high": 10.0,
                    "low": 10.0,
                    "close": 10.0,
                    "vol": 1000.0,
                    "amount": 10000.0,
                },
                {
                    "datetime": "2024-01-03",
                    "open": 9.0,
                    "high": 9.0,
                    "low": 9.0,
                    "close": 9.0,
                    "vol": 1000.0,
                    "amount": 9000.0,
                },
            ]
        )


class FactorTdxClient:
    """模拟 TdxClient 除权除息接口。"""

    def __init__(self, *args, **kwargs) -> None:
        """记录构造参数；测试中不建立真实连接。"""
        self.args = args
        self.kwargs = kwargs

    def connect(self) -> None:
        """模拟连接成功。"""

    def close(self) -> None:
        """模拟关闭连接。"""

    def get_xdxr_info(self, market, code) -> pd.DataFrame:
        """输入市场和证券代码，返回每股派息 1 元的固定事件表，无网络请求或预期异常。"""
        return pd.DataFrame(
            [
                {
                    "date": pd.Timestamp("2024-01-03"),
                    "market": market,
                    "code": code,
                    "category": 1,
                    "fenhong": 1.0,
                    "songzhuangu": 0.0,
                    "peigu": 0.0,
                    "peigujia": 0.0,
                }
            ]
        )


def _stub_provider() -> EasyTdxProvider:
    """创建显式 stub 模式 provider。"""
    return EasyTdxProvider({"use_stub": True})


def _fake_provider() -> EasyTdxProvider:
    """创建注入 fake client 的 provider。"""
    return EasyTdxProvider({"mac_client_cls": FakeMacClient, "timeout": 1.0})


@pytest.mark.unit
def test_easy_tdx_stub_mode_is_explicit() -> None:
    """stub 只能显式 use_stub=True 开启。"""
    provider = _stub_provider()

    provider.auth()
    df = provider.get_price("000001.XSHE", count=2, fields=["close"])

    assert provider.requires_live_data is False
    assert not df.empty
    assert list(df.columns) == ["close"]


@pytest.mark.unit
def test_easy_tdx_multi_panel_shape_is_field_code() -> None:
    """多证券 panel=True 应返回 (field, code) MultiIndex。"""
    provider = _stub_provider()

    df = provider.get_price(
        ["000001.XSHE", "600519.XSHG"],
        count=2,
        fields=["open", "close"],
        panel=True,
    )

    assert isinstance(df.columns, pd.MultiIndex)
    assert df.columns.names == ["field", "code"]
    assert ("close", "600519.XSHG") in df.columns


@pytest.mark.unit
def test_easy_tdx_panel_false_returns_time_code_long_table() -> None:
    """panel=False 应返回 time/code 长表。"""
    provider = _stub_provider()

    df = provider.get_price(
        ["000001.XSHE", "600519.XSHG"],
        count=1,
        fields=["close"],
        panel=False,
    )

    assert list(df.columns) == ["time", "code", "close"]
    assert set(df["code"]) == {"000001.XSHE", "600519.XSHG"}


@pytest.mark.unit
def test_easy_tdx_fake_online_price_normalizes_volume_and_shape() -> None:
    """fake online 模式应保持 K 线 volume=股，并返回单证券字段列。"""
    provider = _fake_provider()

    df = provider.get_price(
        "000001.XSHE",
        start_date="2024-01-02 09:31:00",
        end_date="2024-01-02 09:32:00",
        frequency="1m",
        fields=["close", "volume"],
        fq="none",
    )

    assert list(df.columns) == ["close", "volume"]
    assert df.iloc[0]["volume"] == 12.0
    assert df.index[0] == pd.Timestamp("2024-01-02 09:31:00")


@pytest.mark.unit
def test_easy_tdx_long_range_request_not_capped_at_8000() -> None:
    """长分钟区间请求应允许超过 8000 条，避免只返回最新窗口。"""
    RecordingMacClient.calls = []
    provider = EasyTdxProvider({"mac_client_cls": RecordingMacClient, "timeout": 1.0})

    provider.get_price(
        "000001.XSHE",
        start_date="2026-01-19 09:31:00",
        end_date="2026-06-16 15:00:00",
        frequency="1m",
        fields=["close"],
        fq="none",
    )

    assert RecordingMacClient.calls
    assert RecordingMacClient.calls[-1]["count"] > 8000


@pytest.mark.unit
def test_easy_tdx_old_short_daily_range_fetches_enough_history() -> None:
    """旧日期短日线窗口也应按距今跨度估算请求条数。"""
    RecordingMacClient.calls = []
    provider = EasyTdxProvider({"mac_client_cls": RecordingMacClient, "timeout": 1.0})

    provider.get_price(
        "000001.XSHE",
        start_date="2024-01-01",
        end_date="2024-01-08",
        frequency="daily",
        fields=["close"],
        fq="none",
    )

    assert RecordingMacClient.calls
    assert RecordingMacClient.calls[-1]["count"] > 500


@pytest.mark.unit
def test_easy_tdx_get_bars_wraps_get_price_without_dynamic_anchor(monkeypatch) -> None:
    """get_bars 应复用 get_price，默认 fq_ref_date 不应触发动态锚定限制。"""
    provider = _fake_provider()
    def no_action_factor(client, security, target_index, *, ref_date=None, mode="pre"):
        """接收包装层因子请求，断言默认参考日并返回无公司行为的因子；无副作用。"""
        assert ref_date is None
        assert mode == "pre"
        return pd.Series(1.0, index=target_index)

    monkeypatch.setattr(provider, "_build_factor_for_index", no_action_factor)

    df = provider.get_bars(
        "000001.XSHE",
        count=1,
        unit="1m",
        fields=["date", "close"],
        end_dt="2024-01-02 09:32:00",
        df=True,
    )

    assert list(df.columns) == ["close"]
    assert df.iloc[-1]["close"] == 10.2


@pytest.mark.unit
def test_easy_tdx_real_mode_connection_failure_does_not_use_stub() -> None:
    """真实模式连接失败应抛异常，不能静默返回 stub 假行情。"""
    provider = EasyTdxProvider({"mac_client_cls": FailingMacClient, "timeout": 1.0})

    with pytest.raises(RuntimeError, match="不会自动返回假行情"):
        provider.get_price("000001.XSHE", count=1, fields=["close"])


@pytest.mark.unit
def test_easy_tdx_constructs_factor_from_xdxr_events() -> None:
    """请求 factor 时应由 TDX 除权除息事件构造累计复权因子。"""
    provider = EasyTdxProvider(
        {
            "mac_client_cls": FactorMacClient,
            "tdx_client_cls": FactorTdxClient,
            "timeout": 1.0,
        }
    )

    df = provider.get_price(
        "000001.XSHE",
        start_date="2024-01-02",
        end_date="2024-01-03",
        frequency="daily",
        fields=["factor"],
        fq="pre",
    )

    assert list(df.columns) == ["factor"]
    assert df.iloc[0]["factor"] == pytest.approx(0.9)
    assert df.iloc[1]["factor"] == pytest.approx(1.0)


@pytest.mark.unit
def test_easy_tdx_pre_factor_ref_date_uses_constructed_factor() -> None:
    """pre_factor_ref_date 应按 raw * factor / factor_ref 动态前复权。"""
    provider = EasyTdxProvider(
        {
            "mac_client_cls": FactorMacClient,
            "tdx_client_cls": FactorTdxClient,
            "timeout": 1.0,
        }
    )

    df = provider.get_price(
        "000001.XSHE",
        start_date="2024-01-02",
        end_date="2024-01-03",
        frequency="daily",
        fields=["close", "factor"],
        fq="pre",
        pre_factor_ref_date="2024-01-03",
    )

    assert df.iloc[0]["close"] == pytest.approx(9.0)
    assert df.iloc[1]["close"] == pytest.approx(9.0)
    assert df.iloc[0]["factor"] == pytest.approx(0.9)


@pytest.mark.unit
def test_easy_tdx_live_current_uses_quote_fields() -> None:
    """get_live_current 应直接使用 quote 字段，不需要历史 K 线猜测。"""
    provider = _fake_provider()

    snap = provider.get_live_current("000001.XSHE")

    assert snap == {
        "last_price": 10.25,
        "high_limit": 11.0,
        "low_limit": 9.0,
        "paused": False,
    }


@pytest.mark.unit
def test_easy_tdx_quote_accepts_real_easy_tdx_field_names() -> None:
    """真实 easy_tdx quote 的 close/buy_price_limit/sell_price_limit 应能映射。"""

    class QuoteFieldClient(FakeMacClient):
        def get_stock_quotes(self, symbols) -> pd.DataFrame:
            _ = symbols
            return pd.DataFrame(
                [
                    {
                        "close": 10.26,
                        "open": 10.0,
                        "high": 10.4,
                        "low": 9.9,
                        "vol": 100.0,
                        "amount": 102600.0,
                        "pre_close": 10.0,
                        "buy_price_limit": 11.0,
                        "sell_price_limit": 9.0,
                        "trading_status": 0,
                    }
                ]
            )

    provider = EasyTdxProvider({"mac_client_cls": QuoteFieldClient, "timeout": 1.0})

    snap = provider.get_live_current("000001.XSHE")

    assert snap == {
        "last_price": 10.26,
        "high_limit": 11.0,
        "low_limit": 9.0,
        "paused": False,
    }


@pytest.mark.unit
def test_easy_tdx_get_all_securities_from_fake_quotes_list() -> None:
    """get_all_securities 应能把通达信 market/code 转成聚宽代码。"""
    provider = _fake_provider()

    df = provider.get_all_securities(types="stock")

    assert "000001.XSHE" in df.index
    assert df.loc["000001.XSHE", "display_name"] == "平安银行"


def _security_list_provider(*batches) -> EasyTdxProvider:
    """创建按分类请求顺序返回指定证券列表的离线客户端。作者：BruceLee。"""
    client = Mock(spec=FakeMacClient)
    client.get_stock_quotes_list.side_effect = [
        pd.DataFrame(batch, columns=["market", "code"]) for batch in batches
    ]
    return EasyTdxProvider({"client": client, "use_stub": False})


@pytest.mark.unit
def test_easy_tdx_index_list_audits_source_identity() -> None:
    """沪深指数保留原始代码，板块、非法身份与北交所指数分项计数。作者：BruceLee。"""
    provider = _security_list_provider([
        (1, "000300"), (0, "399006"), (1, "950001"), (0, "980001"),
        (1, "880001"), (1, "881001"), (2, "899050"), (99, "000001"),
        (1, "TDX12"),
    ])

    df = provider.get_all_securities("index")

    assert df.index.tolist() == ["000300.XSHG", "399006.XSHE", "950001.XSHG", "980001.XSHE"]
    assert df.index.name == "code"
    assert (df["type"] == "index").all()
    assert df.attrs["security_list_audit"] == {
        "received_count": 9,
        "accepted_count": 4,
        "excluded_count": 5,
        "excluded_reasons": {
            "tdx_custom_index": 2, "non_sh_sz_index": 1, "unknown_market": 1, "invalid_code": 1,
        },
        "complete": True,
    }


@pytest.mark.unit
@pytest.mark.parametrize(("label", "valid"), [("stock", "000001"), ("fund", "159915")])
def test_easy_tdx_stock_fund_list_checks_raw_identity(label, valid) -> None:
    """股票与基金均拒绝未知市场、短码及含非标准字符的代码。作者：BruceLee。"""
    provider = _security_list_provider([
        (0, valid), (99, valid), (None, valid), (0.5, valid),
        (0, "123"), (0, "TDX123"), (0, "12345-"), (0, "０００００１"), (0, " 000001"),
    ])

    df = provider.get_all_securities(label)

    assert df.index.tolist() == [f"{valid}.XSHE"]
    assert df.attrs["security_list_audit"] == {
        "received_count": 9, "accepted_count": 1, "excluded_count": 8,
        "excluded_reasons": {"unknown_market": 3, "invalid_code": 5},
        "complete": True,
    }


@pytest.mark.unit
@pytest.mark.parametrize("batch", [[], [(False, "399006"), ("bad", "399006")]])
def test_easy_tdx_empty_security_list_preserves_schema_and_audit(batch) -> None:
    """原始空表与全量排除均保留原有空表结构，审计可区分两者。作者：BruceLee。"""
    df = _security_list_provider(batch).get_all_securities("index")

    assert df.empty and df.index.name is None
    assert df.columns.tolist() == ["display_name", "name", "start_date", "end_date", "type"]
    assert df.attrs["security_list_audit"] == {
        "received_count": len(batch), "accepted_count": 0, "excluded_count": len(batch),
        "excluded_reasons": {"unknown_market": 2} if batch else {},
        "complete": True,
    }


@pytest.mark.unit
def test_easy_tdx_list_audit_counts_duplicates_across_categories() -> None:
    """跨分类同码保留首行，非指数分类沿用北交所后缀。作者：BruceLee。"""
    provider = _security_list_provider([(2, "920001"), (0, "000001")], [(0, "000001")])

    df = provider.get_all_securities(["stock", "fund"])

    assert df.index.tolist() == ["920001.XBJG", "000001.XSHE"]
    assert df["type"].tolist() == ["stock", "stock"]
    assert df.attrs["security_list_audit"] == {
        "received_count": 3, "accepted_count": 2, "excluded_count": 1,
        "excluded_reasons": {"duplicate_code": 1},
        "complete": True,
    }


@pytest.mark.unit
def test_easy_tdx_public_code_conversion_remains_compatible() -> None:
    """公开转换方法沿用短码补零与未知市场回退约定。作者：BruceLee。"""
    assert EasyTdxProvider.tdx_to_jq(99, "12") == "000012.XSHE"


@pytest.mark.unit
def test_easy_tdx_security_type_distinguishes_sz_stock_from_sh_index() -> None:
    """000001.XSHE 是深市股票，000001.XSHG 才按指数兜底。"""
    provider = _stub_provider()

    assert provider.get_security_info("000001.XSHE")["type"] == "stock"
    assert provider.get_security_info("000001.XSHG")["type"] == "index"


@pytest.mark.unit
def test_easy_tdx_split_dividend_without_tdx_client_reports_failure(monkeypatch) -> None:
    """用 pytest 补丁器模拟 SDK 缺失，无返回值，接口未抛出 RuntimeError 时失败。"""
    provider = _fake_provider()

    def unavailable():
        """无输入或返回值，抛出 ImportError 模拟 SDK 缺失，无网络请求。"""
        raise ImportError("测试除权接口缺失")

    monkeypatch.setattr(provider, "_resolve_tdx_client_cls", unavailable)
    with pytest.raises(RuntimeError, match="除权接口不可用"):
        provider.get_split_dividend("000001.XSHE")


@pytest.mark.unit
def test_easy_tdx_corporate_actions_detail(monkeypatch) -> None:
    """用补丁器注入权益表，无返回值，闭区间、事件类别或每股权益断言不符时失败。"""
    provider = _fake_provider()
    rows = [
        {"date": "2024-01-01", "category": 1, "fenhong": 0.2},
        {"date": "2024-01-02", "category": 1, "fenhong": 0.3},
        {"date": "2024-01-03", "category": 1, "songzhuangu": 0.4},
        {"date": "2024-01-04", "category": 2, "fenhong": 0.2},
        {"date": "2024-01-05", "category": 1, "fenhong": 0.0},
        {"date": "2024-01-06", "category": 1, "peigu": 0.1, "peigujia": 8.5},
        {"date": "2024-01-07", "category": 1, "fenhong": 0.2},
    ]
    fetch = Mock(return_value=pd.DataFrame([_tdx_action(**row) for row in rows]))
    monkeypatch.setattr(provider, "_fetch_xdxr_events", fetch)

    actions = provider.get_corporate_actions_detail("000001.sz", "2024-01-02 10:30", "2024-01-06")

    fetch.assert_called_once_with("000001.XSHE")
    assert actions.columns.tolist() == list(CORPORATE_ACTION_COLUMNS)
    assert actions.action_date.tolist() == [date(2024, 1, day) for day in (2, 3, 6)]
    assert actions.ex_date.equals(actions.action_date)
    assert actions.canonical_code.tolist() == ["000001.XSHE"] * 3
    assert actions.action_type.tolist() == ["dividend", "split", "rights"]
    assert actions.bonus_pre_tax.tolist() == [0.3, 0.0, 0.0]
    assert actions.share_bonus_ratio.tolist() == [0.0, 0.4, 0.0]
    assert actions.share_transfer_ratio.tolist() == [None] * 3
    assert actions.rights_issue_ratio.tolist() == [0.0, 0.0, 0.1]
    assert actions.rights_issue_price.iloc[2] == 8.5
    assert actions.scale_factor.tolist() == pytest.approx([1.0, 1.4, 1.0])
    assert actions.source_name.tolist() == [provider.name] * 3
    for field in ("announcement_date", "record_date", "payment_date"):
        assert actions[field].tolist() == [None] * 3

    engine_events = provider.get_split_dividend("000001.XSHE", "2024-01-06", "2024-01-06")
    assert len(engine_events) == 1
    assert engine_events[0]["scale_factor"] == 1.0
    assert engine_events[0]["rights_issue_ratio"] == 0.1
    assert engine_events[0]["rights_issue_price"] == 8.5


def _tdx_action(**fields):
    """输入覆盖字段，返回符合 TDX SDK 结构的离线权益行，无网络请求或预期异常。"""
    return {
        "date": "2024-01-03",
        "market": 0,
        "code": "000001",
        "category": 1,
        "fenhong": 0.0,
        "songzhuangu": 0.0,
        "peigu": 0.0,
        "peigujia": 0.0,
        **fields,
    }


@pytest.mark.unit
def test_easy_tdx_corporate_actions_detail_empty(monkeypatch) -> None:
    """用补丁器注入空事件表，无返回值，明细列不全或存在事件时失败。"""
    provider = _fake_provider()
    monkeypatch.setattr(provider, "_fetch_xdxr_events", Mock(return_value=pd.DataFrame()))
    actions = provider.get_corporate_actions_detail("000001.XSHE")
    assert actions.empty
    assert actions.columns.tolist() == list(CORPORATE_ACTION_COLUMNS)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("values", "message"),
    [
        ({"peigu": 0.2, "peigujia": None}, "配股价"),
        ({"peigu": 0.2}, "配股价"),
        ({"songzhuangu": -1.0}, "份额比例"),
        ({"category": 11, "suogu": 0.5}, "category=11"),
    ],
)
def test_easy_tdx_corporate_actions_detail_invalid(monkeypatch, values, message) -> None:
    """用补丁器注入非法事件字段，无返回值，ValueError 未出现或与输入消息不符时失败。"""
    provider = _fake_provider()
    events = pd.DataFrame([_tdx_action(**values)])
    monkeypatch.setattr(provider, "_fetch_xdxr_events", Mock(return_value=events))
    with pytest.raises(ValueError, match=message):
        provider.get_corporate_actions_detail("000001.XSHE")


@pytest.mark.unit
@pytest.mark.parametrize("field", ["fenhong", "songzhuangu", "peigu", "peigujia"])
@pytest.mark.parametrize("raw", [None, True, False, "坏数据", float("nan"), float("inf")])
def test_easy_tdx_rejects_invalid_raw_action_number(monkeypatch, field, raw):
    """用补丁器注入指定字段和非法原值，无返回值，任一入口未抛出 ValueError 时失败。"""
    provider = _fake_provider()
    event = pd.DataFrame([_tdx_action(**{field: raw})])
    monkeypatch.setattr(provider, "_fetch_xdxr_events", Mock(return_value=event))
    with pytest.raises(ValueError, match="金额或比例|配股价"):
        provider.get_corporate_actions_detail("000001.XSHE")
    with pytest.raises(ValueError, match="金额或比例|配股价"):
        provider.get_split_dividend("000001.XSHE")


@pytest.mark.unit
@pytest.mark.parametrize(
    ("fields", "message"),
    [
        ({"market": 1}, "不匹配"),
        ({"market": False}, "不匹配"),
        ({"code": "000002"}, "不匹配"),
        ({"date": None}, "日期无效"),
        ({"date": 0}, "日期无效"),
        ({"date": "NaT"}, "日期无效"),
    ],
)
def test_easy_tdx_fetch_checks_sdk_market_code_and_dates(monkeypatch, fields, message):
    """用补丁器注入错误字段，无返回值，查询参数或 ValueError 消息不符时失败。"""
    provider = _fake_provider()
    monkeypatch.setattr(provider, "_resolve_tdx_client_cls", Mock(return_value=FactorTdxClient))
    fetch = Mock(return_value=pd.DataFrame([_tdx_action(**fields)]))
    monkeypatch.setattr(FactorTdxClient, "get_xdxr_info", fetch)
    with pytest.raises(ValueError, match=message):
        provider.get_corporate_actions_detail("000001.XSHE")
    fetch.assert_called_once_with(0, "000001")


@pytest.mark.unit
def test_easy_tdx_does_not_filter_out_unsupported_expansion(monkeypatch):
    """用补丁器注入扩缩股样本，无返回值，区间内未报错或区间外结果非空时失败。"""
    provider = _fake_provider()
    row = _tdx_action(category=11, suogu=0.5)
    fetch = Mock(return_value=pd.DataFrame([row]))
    monkeypatch.setattr(provider, "_resolve_tdx_client_cls", Mock(return_value=FactorTdxClient))
    monkeypatch.setattr(FactorTdxClient, "get_xdxr_info", fetch)
    assert provider.get_corporate_actions_detail("000001.XSHE", "2024-01-04").empty
    with pytest.raises(ValueError, match="category=11"):
        provider.get_corporate_actions_detail("000001.XSHE", "2024-01-03", "2024-01-03")
    with pytest.raises(ValueError, match="category=11"):
        provider.get_split_dividend("000001.XSHE", "2024-01-03", "2024-01-03")
    fetch.assert_called_once_with(0, "000001")


@pytest.mark.unit
def test_easy_tdx_get_all_securities_paginates_past_5000_and_marks_complete() -> None:
    """无参数或返回值，使用 5002 条离线记录，页数、条数或完整标记不符时失败。"""
    calls = []

    class PaginatedClient:
        """返回两页共 5002 只股票的离线客户端替身。"""

        def get_stock_quotes_list(self, category, start=0, count=80):
            """输入证券类别、起点和条数，记录调用并返回固定分页切片，无预期异常。"""
            calls.append((category, start, count))
            total = 5002
            end = min(total, start + count)
            return [
                {"market": 1, "code": f"{600000 + i:06d}", "name": f"股票{i}"}
                for i in range(start, end)
            ]

    provider = _fake_provider()
    client = PaginatedClient()
    provider._ensure_client = lambda: client
    frame = provider.get_all_securities(types=["stock"])
    assert len(frame) == 5002
    assert len(calls) == 2
    assert calls[0][1:] == (0, 5000)
    assert calls[1][1:] == (5000, 5000)
    assert frame.attrs["security_list_audit"]["complete"] is True
    assert frame.attrs["security_list_audit"]["accepted_count"] == 5002
