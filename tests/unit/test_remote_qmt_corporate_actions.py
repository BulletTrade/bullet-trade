"""远程大 QMT 权益明细离线测试。

作者：BruceLee
职责：验证适配器事件透传和提供者的权益映射。
输入：模拟 helper 与远程连接的权益事件及日期窗口。
输出：兼容性、每股口径和异常行为的断言。
上下游：大 QMT 适配器及远程 QMT 数据提供者。
环境约定：使用模拟请求，测试全程离线。
"""

from __future__ import annotations

import asyncio
from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from bullet_trade.data.providers.base import CORPORATE_ACTION_COLUMNS
from bullet_trade.data.providers.remote_qmt import RemoteQmtProvider
from bullet_trade.server.adapters.big_qmt import BigQmtDataAdapter

pytestmark = pytest.mark.unit
SCHEMA = "big-qmt-dividend-events/v1"
SOURCE = "ContextInfo.get_divid_factors"


def _remote_provider(response):
    """输入固定远程响应，返回离线提供者和请求替身，无网络请求或预期异常。"""
    provider = object.__new__(RemoteQmtProvider)
    request = Mock(return_value=response)
    provider._connection = SimpleNamespace(request=request)
    return provider, request


def _event(day="2024-02-01", **fields):
    """输入事件日期与覆盖字段，返回含新旧权益字段的事件字典，无预期异常。"""
    return {
        "date": day,
        "cash_per_share": 0.0,
        "gift": 0.0,
        "transfer": 0.0,
        "rights": 0.0,
        "rights_price": 0.0,
        "bonus_pre_tax": 9.9,
        "per_base": 10,
        "scale_factor": 10.0,
        **fields,
    }


@pytest.mark.parametrize(
    "helper_response",
    [
        {"events": [{"date": "2024-02-01"}], "schema": SCHEMA, "source": SOURCE},
        {"events": [{"date": "2024-02-01"}]},
        {"events": [], "schema": SCHEMA, "source": SOURCE},
    ],
)
def test_big_qmt_split_dividend_helper_metadata(helper_response):
    """输入 helper 响应，无返回值，适配器请求参数或返回事件及元数据不符时失败。"""
    post = AsyncMock(return_value=helper_response)
    adapter = BigQmtDataAdapter(SimpleNamespace(post=post))
    payload = {"security": "000001.XSHE", "start": "2024-02-01", "end": "2024-02-05"}

    response = asyncio.run(adapter.get_split_dividend(payload))

    post.assert_awaited_once_with("/data/split_dividend", payload)
    assert response == helper_response


@pytest.mark.parametrize("helper_response", [None, [], {}, {"events": None}, {"events": {}}])
def test_big_qmt_split_dividend_rejects_ambiguous_helper_data(helper_response):
    """输入畸形 helper 响应，无返回值，适配器未抛出 ValueError 时失败。"""
    adapter = BigQmtDataAdapter(SimpleNamespace(post=AsyncMock(return_value=helper_response)))
    with pytest.raises(ValueError, match="明确的权益事件列表"):
        asyncio.run(adapter.get_split_dividend({"security": "000001.SZ"}))


@pytest.mark.parametrize("metadata", [{}, {"schema": SCHEMA, "source": SOURCE}])
def test_remote_qmt_stock_corporate_actions_detail(metadata):
    """输入响应元数据，无返回值，事件闭区间、配股价或每股权益不符时失败。"""
    provider, request = _remote_provider({
        "events": [
            _event("2024-01-31", cash_per_share=0.2),
            _event(cash_per_share=0.18, code="000001", security="000001.XSHE"),
            _event("2024-02-02", gift=0.15, transfer=0.1),
            _event("2024-02-05", rights=0.2, rights_price=6.3, record_date="2024-02-02"),
            _event("2024-02-06", cash_per_share=0.2),
        ],
        **metadata,
    })

    frame = provider.get_corporate_actions_detail("000001.SZ", date(2024, 2, 1), datetime(2024, 2, 5))

    request.assert_called_once_with(
        "data.get_split_dividend", {"security": "000001.SZ", "start": "2024-02-01", "end": "2024-02-05"}
    )
    assert frame.columns.tolist() == list(CORPORATE_ACTION_COLUMNS)
    assert frame.canonical_code.tolist() == ["000001.XSHE"] * 3
    assert frame.action_date.tolist() == [date(2024, 2, day) for day in (1, 2, 5)]
    assert frame.ex_date.equals(frame.action_date)
    assert frame.announcement_date.tolist() == [None] * 3
    assert frame.record_date.tolist() == [None, None, date(2024, 2, 2)]
    assert frame.payment_date.tolist() == [None] * 3
    assert frame.action_type.tolist() == ["dividend", "split", "rights"]
    assert frame.bonus_pre_tax.tolist() == [0.18, 0.0, 0.0]
    assert frame.share_bonus_ratio.tolist() == [0.0, 0.15, 0.0]
    assert frame.share_transfer_ratio.tolist() == [0.0, 0.1, 0.0]
    assert frame.rights_issue_ratio.tolist() == [0.0, 0.0, 0.2]
    assert frame.rights_issue_price.iloc[-1] == 6.3
    assert frame.scale_factor.tolist() == pytest.approx([1.0, 1.25, 1.0])
    assert frame.source_name.tolist() == ["qmt-remote"] * 3


def test_remote_qmt_fund_merge_handles_negative_gift():
    """无参数或返回值，使用 ETF 合并样本，份额比例或事件类型不符时失败。"""
    provider, _ = _remote_provider({"events": [_event(gift=-0.6)], "schema": SCHEMA})
    (event,) = provider.get_corporate_actions_detail("510300.XSHG").to_dict("records")
    assert event["action_type"] == "split"
    assert event["share_bonus_ratio"] == -0.6
    assert event["scale_factor"] == pytest.approx(0.4)


def test_remote_qmt_corporate_actions_detail_empty():
    """无参数或返回值，使用带 schema 的空响应，标准列不全或出现事件时失败。"""
    provider, _ = _remote_provider({"events": [], "schema": SCHEMA})
    frame = provider.get_corporate_actions_detail("510300.XSHG")
    assert frame.empty
    assert frame.columns.tolist() == list(CORPORATE_ACTION_COLUMNS)


@pytest.mark.parametrize(
    ("response", "message"),
    [
        ({"events": [{"date": "2024-02-01", "bonus_pre_tax": 1.0, "scale_factor": 1.0}]}, "缺少明细"),
        ({"events": [{"date": "2024-02-01"}], "schema": SCHEMA}, "缺少明细"),
        ({"schema": SCHEMA}, "未返回明确"),
        ({"events": []}, "缺少明确的 schema"),
        ({"events": [], "schema": "unknown"}, "缺少明确的 schema"),
        ({"events": [_event(code="000002")]}, "证券不匹配"),
        ({"events": [_event(code="510300", security="510300.XSHE")]}, "证券不匹配"),
        ({"events": [_event(gift=-1.0)], "schema": SCHEMA}, "金额或比例无效"),
    ],
)
def test_remote_qmt_corporate_actions_detail_rejects_unverified_response(response, message):
    """输入无法核验的响应及报错消息，无返回值，ValueError 未出现或消息不符时失败。"""
    provider, _ = _remote_provider(response)
    with pytest.raises(ValueError, match=message):
        provider.get_corporate_actions_detail("510300.XSHG")


@pytest.mark.parametrize("field", ["cash_per_share", "gift", "transfer", "rights", "rights_price"])
@pytest.mark.parametrize("raw", [None, False, True, "坏值", float("nan"), float("inf")])
def test_remote_qmt_rejects_invalid_raw_action_number(field, raw):
    """输入字段和非法原值，断言有配股的两种权益接口均抛 ValueError；无返回，漏报时失败。"""
    provider, _ = _remote_provider({"events": [_event(**{"rights": 0.2, "rights_price": 5, field: raw})], "schema": SCHEMA})
    with pytest.raises(ValueError, match="金额或比例无效"):
        provider.get_corporate_actions_detail("510300.XSHG")
    with pytest.raises(ValueError, match="金额或比例无效"):
        provider.get_split_dividend("510300.XSHG")


def test_remote_qmt_split_dividend_excludes_subscription_shares():
    """无参数或返回值，使用混合权益样本，免费系数、配股事实或现金口径不符时失败。"""
    event = _event(cash_per_share=0.18, gift=0.2, transfer=0.1, rights=0.2, rights_price=6.3)
    provider, _ = _remote_provider({"events": [event], "schema": SCHEMA})
    (engine_event,) = provider.get_split_dividend("000001.XSHE")
    assert engine_event["date"] == date(2024, 2, 1)
    assert engine_event["scale_factor"] == pytest.approx(1.3)
    assert engine_event["bonus_pre_tax"] == pytest.approx(1.8)
    assert engine_event["rights"] == 0.2
    assert engine_event["rights_price"] == 6.3
    assert event["scale_factor"] == 10.0


def test_remote_qmt_split_dividend_rejects_unverified_legacy_share_change():
    """无参数或返回值，使用旧聚合股份比例，引擎入口未抛出 ValueError 时失败。"""
    event = {"date": "2024-02-01", "scale_factor": 1.2, "bonus_pre_tax": 0.0}
    provider, _ = _remote_provider({"events": [event]})
    with pytest.raises(ValueError, match="无法核验免费送转比例"):
        provider.get_split_dividend("000001.XSHE")


def test_remote_qmt_split_dividend_preserves_legacy_cash_basis():
    """无参数或返回值，使用旧 helper 派息样本，股票或基金的现金基数不符时失败。"""
    for code, base in (("000001.XSHE", 10), ("510300.XSHG", 1)):
        event = {
            "date": "2024-02-01",
            "security": code,
            "scale_factor": 1.0,
            "bonus_pre_tax": 0.18 * base,
            "per_base": base,
        }
        adapter = BigQmtDataAdapter(SimpleNamespace(post=AsyncMock(return_value={"events": [event]})))
        response = asyncio.run(adapter.get_split_dividend({"security": code}))
        provider, _ = _remote_provider(response)
        assert provider.get_split_dividend(code) == [{**event, "date": date(2024, 2, 1)}]


def test_remote_qmt_no_rights_preserves_absent_price():
    """输入无配股且未提供价格的事件，断言保留空价；无返回，价格被填零时失败。"""
    provider, _ = _remote_provider({"events": [_event(cash_per_share=0.2, rights_price=None)]})
    (event,) = provider.get_corporate_actions_detail("000001.XSHE").to_dict("records")
    assert event["rights_issue_price"] is None
    assert event["rights_issue_ratio"] == 0.0
