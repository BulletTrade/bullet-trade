import datetime as dt
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest
import sqlalchemy as sa

import bullet_trade.data.providers.jqdata as jqdata
from bullet_trade.data.providers.jqdata import JQDataProvider


@pytest.mark.unit
class TestJQDataProviderAuth:
    def test_auth_prefers_new_env_names(self, monkeypatch):
        provider = JQDataProvider()
        recorded = {}

        def fake_auth(user, pwd, host=None, port=None):
            payload = {"user": user, "pwd": pwd}
            if host is not None:
                payload["host"] = host
            if port is not None:
                payload["port"] = port
            recorded.update(payload)

        monkeypatch.setattr(jqdata.jq, "auth", fake_auth)

        for legacy_key in ("JQDATA_USER", "JQDATA_PWD"):
            monkeypatch.delenv(legacy_key, raising=False)

        monkeypatch.setenv("JQDATA_USERNAME", "new_user")
        monkeypatch.setenv("JQDATA_PASSWORD", "new_pwd")
        monkeypatch.setenv("JQDATA_SERVER", "srv.test")
        monkeypatch.setenv("JQDATA_PORT", "1234")

        provider.auth()

        assert recorded == {
            "user": "new_user",
            "pwd": "new_pwd",
            "host": "srv.test",
            "port": 1234,
        }

    def test_auth_falls_back_to_legacy_env_names(self, monkeypatch):
        provider = JQDataProvider()
        recorded = {}

        def fake_auth(user, pwd, host=None, port=None):
            payload = {"user": user, "pwd": pwd}
            if host is not None:
                payload["host"] = host
            if port is not None:
                payload["port"] = port
            recorded.update(payload)

        monkeypatch.setattr(jqdata.jq, "auth", fake_auth)

        for new_key in ("JQDATA_USERNAME", "JQDATA_PASSWORD"):
            monkeypatch.delenv(new_key, raising=False)

        monkeypatch.setenv("JQDATA_USER", "legacy_user")
        monkeypatch.setenv("JQDATA_PWD", "legacy_pwd")
        monkeypatch.setenv("JQDATA_SERVER", "")
        monkeypatch.setenv("JQDATA_PORT", "")

        provider.auth()

        assert recorded == {
            "user": "legacy_user",
            "pwd": "legacy_pwd",
        }

    def test_auth_strips_inline_comments_from_port(self, monkeypatch):
        provider = JQDataProvider()
        recorded = {}

        def fake_auth(user, pwd, host=None, port=None):
            payload = {"user": user, "pwd": pwd}
            if host is not None:
                payload["host"] = host
            if port is not None:
                payload["port"] = port
            recorded.update(payload)

        monkeypatch.setattr(jqdata.jq, "auth", fake_auth)

        monkeypatch.setenv("JQDATA_USERNAME", "comment_user")
        monkeypatch.setenv("JQDATA_PASSWORD", "comment_pwd")
        monkeypatch.setenv("JQDATA_SERVER", "srv.test")
        monkeypatch.setenv("JQDATA_PORT", "8087                   # 可选：端口")

        provider.auth()

        assert recorded == {
            "user": "comment_user",
            "pwd": "comment_pwd",
            "host": "srv.test",
            "port": 8087,
        }

    def test_auth_strips_inline_comments_from_host(self, monkeypatch):
        provider = JQDataProvider()
        recorded = {}

        def fake_auth(user, pwd, host=None, port=None):
            payload = {"user": user, "pwd": pwd}
            if host is not None:
                payload["host"] = host
            if port is not None:
                payload["port"] = port
            recorded.update(payload)

        monkeypatch.setattr(jqdata.jq, "auth", fake_auth)

        monkeypatch.setenv("JQDATA_USERNAME", "host_user")
        monkeypatch.setenv("JQDATA_PASSWORD", "host_pwd")
        monkeypatch.setenv("JQDATA_SERVER", "")  # 清空，或设置带注释的测试值
        monkeypatch.setenv("JQDATA_PORT", "")  # 清空

        provider.auth()

        assert recorded == {
            "user": "host_user",
            "pwd": "host_pwd",
        }


class _DummyQuery:
    def filter(self, *args, **kwargs):
        return self


class _DummyFinance:
    """JQData 分红单测专用 finance 假对象，避免访问真实 jqdatasdk finance 模块。"""

    STK_XR_XD = jqdata._FINANCE_TABLE_STUB
    FUND_DIVIDEND = jqdata._FINANCE_TABLE_STUB
    FUND_MF_DAILY_PROFIT = jqdata._FINANCE_TABLE_STUB

    def __init__(self, df):
        """
        初始化假 finance 对象。

        Args:
            df: run_query 需要返回的 DataFrame。

        Returns:
            None。仅保存内存 DataFrame。
        """
        self._df = df

    def run_query(self, q):
        """
        返回预置查询结果。

        Args:
            q: 兼容 finance.run_query 的查询对象，测试中不使用。

        Returns:
            pd.DataFrame: 初始化时传入的分红测试数据。
        """
        _ = q
        return self._df


@pytest.mark.unit
def test_get_split_dividend_prefers_ratio_fields(monkeypatch):
    provider = JQDataProvider({"cache_dir": None})
    monkeypatch.setattr(
        JQDataProvider,
        "_resolve_security_identity",
        lambda self, security, ref_date: (security, "stock"),
    )
    monkeypatch.setattr(jqdata, "query", lambda *args, **kwargs: _DummyQuery())

    df = pd.DataFrame(
        [
            {
                "a_xr_date": dt.date(2015, 7, 27),
                "bonus_ratio_rmb": 5.0,
                "dividend_ratio": 2.0,
                "transfer_ratio": 1.0,
            }
        ]
    )
    monkeypatch.setattr(jqdata, "finance", _DummyFinance(df))

    events = provider.get_split_dividend(
        "601318.XSHG", start_date="2015-07-27", end_date="2015-07-27"
    )

    assert len(events) == 1
    event = events[0]
    assert event["bonus_pre_tax"] == pytest.approx(5.0)
    assert event["scale_factor"] == pytest.approx(1.3)
    assert event["per_base"] == 10


@pytest.mark.unit
def test_get_split_dividend_falls_back_to_share_base(monkeypatch):
    provider = JQDataProvider({"cache_dir": None})
    monkeypatch.setattr(
        JQDataProvider,
        "_resolve_security_identity",
        lambda self, security, ref_date: (security, "stock"),
    )
    monkeypatch.setattr(jqdata, "query", lambda *args, **kwargs: _DummyQuery())

    df = pd.DataFrame(
        [
            {
                "a_xr_date": dt.date(2015, 7, 27),
                "bonus_ratio_rmb": 4.0,
                "dividend_number": 30000.0,
                "transfer_number": 10000.0,
                "distributed_share_base_implement": 100000.0,
            }
        ]
    )
    monkeypatch.setattr(jqdata, "finance", _DummyFinance(df))

    events = provider.get_split_dividend(
        "601318.XSHG", start_date="2015-07-27", end_date="2015-07-27"
    )

    assert len(events) == 1
    event = events[0]
    assert event["bonus_pre_tax"] == pytest.approx(4.0)
    assert event["scale_factor"] == pytest.approx(1.4)


@pytest.mark.unit
def test_get_split_dividend_resolves_sz_etf_suffix(monkeypatch):
    """验证 JQData provider 用 .SZ 查询 ETF 时仍能读取基金拆分事件。"""
    provider = JQDataProvider({"cache_dir": None})

    def fake_get_all_securities(types="stock", date=None):
        """
        返回测试用证券清单，只在 etf 类型下暴露聚宽后缀代码。

        Args:
            types: 查询的证券类型。
            date: 查询参考日期，测试中不使用。

        Returns:
            pd.DataFrame: 指定类型的证券索引。
        """
        _ = date
        if types == "etf":
            return pd.DataFrame(index=["159967.XSHE"])
        return pd.DataFrame()

    monkeypatch.setattr(provider, "get_all_securities", fake_get_all_securities)
    monkeypatch.setattr(jqdata, "query", lambda *args, **kwargs: _DummyQuery())

    df = pd.DataFrame(
        [
            {
                "ex_date": dt.date(2020, 11, 6),
                "record_date": dt.date(2020, 11, 5),
                "proportion": 0.0,
                "split_ratio": 3.63839094,
            }
        ]
    )
    monkeypatch.setattr(jqdata, "finance", _DummyFinance(df))

    events = provider.get_split_dividend(
        "159967.SZ",
        start_date="2020-11-06",
        end_date="2020-11-06",
    )

    assert len(events) == 1
    event = events[0]
    assert event["security"] == "159967.SZ"
    assert event["security_type"] == "etf"
    assert event["scale_factor"] == pytest.approx(3.63839094)
    assert event["per_base"] == 1


@pytest.fixture
def detail_provider(monkeypatch):
    """用内存 SQLite 执行财务查询条件，返回可注入证券类型与源表行的离线工厂。作者 BruceLee。"""
    db = sa.create_engine("sqlite://")

    def build(kind, name, rows):
        """输入类型、表名及原始行，返回仅连接内存库的 provider；数据库错误直接传播。"""
        pd.DataFrame(rows).to_sql(name, db, index=False)
        table = sa.Table(name, sa.MetaData(), autoload_with=db)
        finance = SimpleNamespace(
            **{name: table.c}, run_query=lambda q: pd.read_sql(q.statement, db)
        )
        monkeypatch.setattr(jqdata, "finance", finance)
        monkeypatch.setattr(jqdata, "query", lambda columns: jqdata.jq.query(*columns))
        monkeypatch.setattr(
            jqdata.jq, "get_security_info", Mock(return_value=SimpleNamespace(type=kind))
        )
        return JQDataProvider({"cache_dir": None})

    yield build
    db.dispose()


@pytest.mark.unit
def test_stock_corporate_actions_detail(detail_provider):
    """输入不同进度的股票方案，断言闭区间及每股十进制精度；无返回，违反契约时断言失败。"""
    stock = dict(
        code="601318.XSHG",
        a_xr_date="2025-06-10",
        plan_progress="实施方案",
        bonus_cancel_pub_date=None,
        implementation_pub_date="2025-05-30",
        a_registration_date="2025-06-09",
        a_bonus_date="2025-06-11",
        bonus_ratio_rmb=0.55,
        dividend_ratio=0.55,
        transfer_ratio=0.55,
    )
    provider = detail_provider(
        "stock",
        "STK_XR_XD",
        [
            stock,
            dict(stock, plan_progress="董事会预案"),
            dict(stock, plan_progress="延迟实施"),
            dict(stock, plan_progress="取消分红"),
            dict(stock, bonus_cancel_pub_date="2025-06-02"),
            dict(stock, a_xr_date=None),
            dict(stock, a_xr_date="2025-06-09"),
            dict(stock, a_xr_date="2025-06-11"),
            dict(stock, code="600000.XSHG"),
            dict(stock, plan_progress=None, implementation_pub_date=None),
            dict(stock, plan_progress="", implementation_pub_date=None),
            dict(stock, a_xr_date="2025-06-12", plan_progress=None),
            dict(stock, a_xr_date="2025-06-13", plan_progress=""),
            dict(stock, a_xr_date="2025-06-14", plan_progress="已实施", implementation_pub_date=None),
        ],
    )
    frame = provider.get_corporate_actions_detail("601318.SH", "2025-06-10", "2025-06-10")
    (row,) = frame.to_dict("records")
    assert row["canonical_code"] == stock["code"]
    assert row["ex_date"] == row["action_date"] == dt.date(2025, 6, 10)
    assert row["announcement_date"] == dt.date(2025, 5, 30)
    assert row["record_date"] == dt.date(2025, 6, 9)
    assert row["payment_date"] == dt.date(2025, 6, 11)
    assert [
        row[k]
        for k in ("bonus_pre_tax", "share_bonus_ratio", "share_transfer_ratio")
    ] == [0.055, 0.055, 0.055]
    assert row["scale_factor"] == pytest.approx(1.11)
    later = provider.get_corporate_actions_detail(stock["code"], start_date="2025-06-12")
    assert later["action_date"].tolist() == [
        dt.date(2025, 6, 12),
        dt.date(2025, 6, 13),
        dt.date(2025, 6, 14),
    ]
    empty = provider.get_corporate_actions_detail(stock["code"], end_date="2025-01-01")
    assert empty.empty
    assert (
        list(empty.columns)
        == list(frame.columns)
        == [
            "canonical_code",
            "action_date",
            "ex_date",
            "announcement_date",
            "record_date",
            "payment_date",
            "action_type",
            "bonus_pre_tax",
            "share_bonus_ratio",
            "share_transfer_ratio",
            "rights_issue_ratio",
            "rights_issue_price",
            "scale_factor",
            "source_name",
        ]
    )


@pytest.mark.unit
@pytest.mark.parametrize(
    ("dividend_ratio", "transfer_ratio", "base", "numbers", "expected"),
    [
        (None, None, 100000, (30000, 10000), (0.3, 0.1, 1.4)),
        (0, None, 100000, (30000, 10000), (0, 0.1, 1.1)),
        (None, 0, 100000, (30000, 10000), (0.3, 0, 1.3)),
        (None, None, 0, (3, 1), (0, 0, 1)),
        (None, None, -100000, (3, 1), (0, 0, 1)),
    ],
)
def test_stock_corporate_actions_detail_share_base(
    detail_provider, monkeypatch, dividend_ratio, transfer_ratio, base, numbers, expected
):
    """输入独立的送转比例、股数与股本，断言明细每股比例及同源旧接口的有效回算。"""
    code = "601318.XSHG"
    day = "2025-06-10"
    provider = detail_provider(
        "stock",
        "STK_XR_XD",
        [
            dict(
                code=code,
                a_xr_date=day,
                plan_progress="实施方案",
                bonus_cancel_pub_date=None,
                implementation_pub_date="2025-05-30",
                a_registration_date="2025-06-09",
                a_bonus_date="2025-06-11",
                bonus_ratio_rmb=4,
                dividend_ratio=dividend_ratio,
                transfer_ratio=transfer_ratio,
                dividend_number=numbers[0],
                transfer_number=numbers[1],
                distributed_share_base_implement=base,
                distributed_share_base_board=100000,
            )
        ],
    )
    monkeypatch.setattr(provider, "_resolve_security_identity", Mock(return_value=(code, "stock")))

    (row,) = provider.get_corporate_actions_detail(code, day, day).to_dict("records")
    assert (
        row["share_bonus_ratio"], row["share_transfer_ratio"], row["scale_factor"]
    ) == pytest.approx(expected)
    if base > 0:
        (legacy,) = provider.get_split_dividend(code, day, day)
        assert legacy["scale_factor"] == pytest.approx(row["scale_factor"])
        assert legacy["bonus_pre_tax"] / legacy["per_base"] == pytest.approx(row["bonus_pre_tax"])


@pytest.mark.unit
@pytest.mark.parametrize(
    "kind",
    [
        "fund", "etf", "lof", "mmf", "reits", "fja", "fjb", "fjm", "open_fund",
        "bond_fund", "stock_fund", "QDII_fund", "money_market_fund", "mixture_fund",
    ],
)
def test_fund_corporate_actions_detail(detail_provider, kind):
    """输入基金派息、合并、取消及占位日期，断言每份金额、拆分倍数和三个来源日期。"""
    fund = dict(
        code="159967",
        ex_date="2025-06-10",
        pub_date="2025-05-30",
        record_date="2025-06-09",
        pay_date="2025-06-11",
        fund_paid_date="2025-06-12",
        process_id=405002,
        process=None,
        dividend_cancel_date=None,
        proportion=0.2,
        split_ratio=None,
    )
    provider = detail_provider(
        kind,
        "FUND_DIVIDEND",
        [
            fund,
            dict(
                fund,
                ex_date="2025-06-12",
                proportion=None,
                split_ratio="0.5",
                pay_date=None,
                process_id=None,
                process="实施方案",
                fund_paid_date="2025-06-13",
            ),
            dict(fund, process_id=405001, process="分红预案"),
            dict(fund, process_id=405001, process="实施方案"),
            dict(fund, process_id=405003, process="实施方案"),
            dict(fund, process_id=None, process=None),
            dict(fund, process_id=None, process="分红预案"),
            dict(fund, ex_date=None),
            dict(fund, ex_date="2200-01-01"),
            dict(fund, ex_date="2999-01-01"),
            dict(fund, dividend_cancel_date="2025-06-02"),
            dict(fund, code="159001"),
        ],
    )
    cash, split = provider.get_corporate_actions_detail("159967.SZ").to_dict("records")
    assert cash["canonical_code"] == "159967.XSHE"
    assert cash["action_date"] == cash["ex_date"] == dt.date(2025, 6, 10)
    assert cash["announcement_date"] == dt.date(2025, 5, 30)
    assert cash["record_date"] == dt.date(2025, 6, 9)
    assert cash["payment_date"] == dt.date(2025, 6, 11)
    assert cash["bonus_pre_tax"] == 0.2 and cash["scale_factor"] == 1.0
    assert split["bonus_pre_tax"] == 0.0 and split["scale_factor"] == 0.5
    assert split["payment_date"] == dt.date(2025, 6, 13)


@pytest.mark.unit
@pytest.mark.parametrize("failure", ["auth", "query"])
def test_corporate_actions_detail_propagates_errors(detail_provider, monkeypatch, failure):
    """注入证券鉴权或财务查询故障，断言调用方收到原始异常，且不访问外部服务。"""
    provider = detail_provider(
        "fund",
        "FUND_DIVIDEND",
        [
            dict(
                code="510300",
                ex_date="2025-06-10",
                dividend_cancel_date=None,
                process_id=405002,
                process="实施方案",
            )
        ],
    )
    target, method = (
        (jqdata.jq, "get_security_info") if failure == "auth" else (jqdata.finance, "run_query")
    )
    error = RuntimeError(failure)
    monkeypatch.setattr(target, method, Mock(side_effect=error))
    with pytest.raises(RuntimeError) as exc:
        provider.get_corporate_actions_detail("510300.XSHG")
    assert exc.value is error
