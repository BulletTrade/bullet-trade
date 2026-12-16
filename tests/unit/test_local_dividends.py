"""验证 Parquet 中的本地权益入账及前复权因子接入。

作者: BruceLee
输入为临时发布的权益、行情与证券资料，输出为引擎入账和前复权断言。
通过本地 provider 驱动回测引擎和行情查询，使用真实同步记录验证派生因子。
行情停牌检查使用固定值，测试仅访问临时工作区。
"""

from datetime import date, datetime, time
from types import SimpleNamespace

import pandas as pd
import pytest
from bullet_data.provider import LocalCoverageError, LocalDataProvider
from bullet_data.publisher import V1_CANONICAL_OBJECTS, DatasetPublisher, PublishRequest

from bullet_trade.core.engine import BacktestEngine
from bullet_trade.core.models import Context, Portfolio, Position
from bullet_trade.data import api
from bullet_trade.data.providers.local import LocalBulletDataProvider

requires_action_coverage = pytest.mark.skipif(
    not hasattr(LocalDataProvider, "_corporate_actions_covered"),
    reason="当前 bullet-data 没有权益查询证据接口",
)


def sync_actions(tmp_path, codes, start, end, rows):
    """输入临时目录、证券列表、起止日及合成权益，返回同步成功的维护服务。同步异常原样传播，状态异常时断言失败。"""
    from bullet_data import (
        BulletTradeSyncSource,
        IncrementalSyncRequest,
        MaintenanceService,
        ProviderSyncContract,
    )
    from bullet_data.schema import get_object_spec

    def fetch(security, *, start_date, end_date):
        """输入证券和起止日，返回匹配范围的标准权益表，可为空。合成记录缺筛选字段时抛 KeyError。"""
        return pd.DataFrame.from_records(
            [
                row
                for row in rows
                if row["canonical_code"] == security
                and start_date <= row["action_date"] <= end_date
            ],
            columns=get_object_spec("corporate_actions").columns,
        )

    source = BulletTradeSyncSource(
        SimpleNamespace(get_corporate_actions_detail=fetch),
        source_name="fixture",
        contract=ProviderSyncContract(corporate_actions_detail=True),
        observed_at=end,
    )
    service = MaintenanceService(tmp_path)
    receipt = service.run_incremental(
        IncrementalSyncRequest("sync-actions", "corporate_actions", "fixture", codes, start, end),
        source,
    )
    assert receipt.state == "SUCCEEDED"
    return service


@pytest.fixture
def actions_dataset(tmp_path):
    """输入临时目录，发布股票和基金的主数据及权益并返回只读实例。缺发布能力时跳过，发布或校验失败向上传播。"""
    if "corporate_actions" not in V1_CANONICAL_OBJECTS:
        pytest.skip("当前 bullet-data 不支持发布权益分区")
    publisher = DatasetPublisher(tmp_path)
    config = {"workspace_root": str(tmp_path)}
    master = pd.DataFrame(
        [
            {
                "canonical_code": code,
                "security_type": kind,
                "display_name": code,
                "exchange": "XSHG",
            }
            for code, kind in [("600000.XSHG", "stock"), ("510300.XSHG", "fund")]
        ]
    )
    publisher.publish(PublishRequest("instrument_master", "fixture", "master"), master)
    with pytest.raises(LocalCoverageError) as exc:
        LocalBulletDataProvider(config).get_split_dividend("600000.XSHG")
    assert exc.value.diagnostic["gaps"][0]["reason"] == "MISSING_CORPORATE_ACTIONS"
    rows = [
        dict(
            canonical_code="600000.XSHG",
            action_date="2024-12-20",
            ex_date="2025-01-06",
            action_type="dividend",
            bonus_pre_tax=0.2,
            share_bonus_ratio=0.2,
            share_transfer_ratio=0.1,
            rights_issue_ratio=0.4,
            rights_issue_price=5.0,
            scale_factor=1.7,
            announcement_date="2024-12-20",
            record_date="2025-01-03",
        ),
        dict(
            canonical_code="510300.XSHG",
            action_date="2025-01-06",
            action_type="dividend",
            bonus_pre_tax=0.2,
            scale_factor=1.0,
        ),
        dict(
            canonical_code="510300.XSHG",
            action_date="2025-01-07",
            action_type="split",
            scale_factor=0.5,
            share_bonus_ratio=0.2,
        ),
        dict(
            canonical_code="600003.XSHG",
            action_date="2025-01-07",
            action_type="split",
            scale_factor=0.0,
            share_bonus_ratio=0.2,
        ),
        dict(
            canonical_code="600001.XSHG",
            action_date="2025-01-07",
            action_type="split",
            transfer_ratio=0.1,
        ),
        dict(
            canonical_code="510300.XSHG",
            action_date="2025-01-08",
            ex_date="2025-01-08",
            action_type="split",
            scale_factor=2.0,
        ),
        dict(
            canonical_code="510300.XSHG",
            action_date="2025-01-08",
            ex_date="2025-01-08",
            action_type="dividend",
            bonus_pre_tax=0.2,
        ),
        dict(
            canonical_code="510300.XSHG",
            action_date="2025-01-09",
            action_type="split",
            share_bonus_ratio=-0.719675,
        ),
        dict(
            canonical_code="510300.XSHG",
            action_date="2025-01-10",
            action_type="dividend",
            share_transfer_ratio=-1.0,
            rights_issue_ratio=0.3,
            rights_issue_price=5.0,
            scale_factor=0.3,
        ),
    ]
    for day, field in enumerate(("announcement_date", "record_date", "payment_date"), start=6):
        source_date = date(2025, 1, day).isoformat()
        rows.append(
            {
                "canonical_code": "600002.XSHG",
                "action_date": source_date,
                "action_type": "dividend",
                "bonus_pre_tax": 0.2,
                field: source_date,
            }
        )
    if hasattr(LocalDataProvider, "_corporate_actions_covered"):
        codes = ["510300.XSHG", "600000.XSHG"]
        sync_actions(tmp_path, codes, "2024-12-20", "2025-01-10", rows)
        rows = [row for row in rows if row["canonical_code"] not in codes]
    publisher.publish(
        PublishRequest("corporate_actions", "fixture", "actions-unscoped"),
        pd.DataFrame(rows).assign(source_name="fixture"),
    )
    return LocalBulletDataProvider(config)


@pytest.mark.unit
@pytest.mark.parametrize(
    "code,kind,amount,cash",
    [
        ("600000.XSHG", "stock", 130, 16.0),
        ("510300.XSHG", "fund", 100, 20.0),
    ],
)
def test_local_dividend_booking(actions_dataset, monkeypatch, code, kind, amount, cash):
    """输入本地权益实例、补丁器、证券及其类型和预期股数与现金，验证真实引擎只入账一次。无返回，差异导致断言失败。"""
    trade_day = datetime(2025, 1, 6)
    day = trade_day.date()
    (event,) = actions_dataset.get_split_dividend(code, day, day)
    assert type(event["date"]) is date and event["date"] == day
    assert type(event["bonus_pre_tax"]) is float and event["bonus_pre_tax"] == 0.2
    assert event["per_base"] == 1 and event["security_type"] == kind
    assert event["scale_factor"] == pytest.approx(amount / 100)
    assert event["payment_date"] is None and event["source_name"] == "fixture"
    assert event["action_type"] == "dividend"
    if kind == "stock":
        assert event["announcement_date"] == "2024-12-20" and event["record_date"] == "2025-01-03"
        assert actions_dataset.get_split_dividend(code, end_date="2024-12-31") == []

    # 调用方修改返回记录不应污染同一 manifest 随后的入账查询。
    event["per_base"] = 10
    monkeypatch.setattr(api, "_provider", actions_dataset)
    engine = BacktestEngine()
    monkeypatch.setattr(engine, "_is_security_paused_on_date", lambda *_: False)
    pos = Position(
        security=code,
        total_amount=100,
        closeable_amount=100,
        avg_cost=10,
        buy_time=datetime(2025, 1, 2),
    )
    pos.update_price(10)
    portfolio = Portfolio(available_cash=1000.0, positions={code: pos})
    engine.context = Context(portfolio=portfolio, current_dt=trade_day)
    engine._apply_dividends_for_day(trade_day)
    engine._apply_dividends_for_day(trade_day)
    assert portfolio.available_cash == 1000 + cash
    assert pos.total_amount == pos.closeable_amount == amount


@pytest.mark.unit
def test_local_split_factor_and_missing_master(actions_dataset):
    """输入本地权益实例，验证份额合并、旧转增列及空现金处理。无返回，差异导致断言失败。"""
    (merge,) = actions_dataset.get_split_dividend("510300.XSHG", "2025-01-07", "2025-01-07")
    assert merge["scale_factor"] == 0.5 and merge["bonus_pre_tax"] == 0.0
    (split,) = actions_dataset.get_split_dividend("600001.XSHG")
    assert split["scale_factor"] == pytest.approx(1.1)
    assert split.get("security_type") is None


@pytest.mark.unit
def test_local_free_share_consolidation_requires_positive_scale(actions_dataset):
    """输入本地权益实例，验证负份额变化可缩份及无效折算抛出 ValueError。无返回，差异导致断言失败。"""
    code = "510300.XSHG"
    (event,) = actions_dataset.get_split_dividend(code, "2025-01-09", "2025-01-09")
    assert event["scale_factor"] == pytest.approx(0.280325)
    with pytest.raises(ValueError, match="权益后份额比例必须为有限正数"):
        actions_dataset.get_split_dividend("600003.XSHG")
    with pytest.raises(ValueError, match="权益后份额比例必须为有限正数"):
        actions_dataset.get_split_dividend(code, "2025-01-10", "2025-01-10")


@pytest.mark.unit
@requires_action_coverage
def test_local_dividend_needs_security_window_observation(actions_dataset):
    """输入本地权益实例，验证已核验的空日返回空，缺证券或日期覆盖时抛 LocalCoverageError。无返回，差异导致断言失败。"""
    assert actions_dataset.get_split_dividend("600000.XSHG", "2025-01-07", "2025-01-07") == []
    for code, start, end in [
        ("600001.XSHG", "2025-01-07", "2025-01-07"),
        ("600000.XSHG", "2025-01-07", "2025-01-11"),
    ]:
        with pytest.raises(LocalCoverageError) as error:
            actions_dataset.get_split_dividend(code, start, end)
        assert error.value.diagnostic["gaps"] == [
            {
                "object_name": "corporate_actions",
                "canonical_code": code,
                "start": start,
                "end": end,
                "reason": "MISSING_CORPORATE_ACTIONS_COVERAGE",
            }
        ]


@pytest.mark.unit
def test_local_dividend_without_coverage_checker(actions_dataset, monkeypatch):
    """输入本地权益实例和补丁器，关闭新版覆盖接口以验证已有分区可按窗口读取。无返回，差异导致断言失败。"""
    monkeypatch.setattr(actions_dataset.local, "_corporate_actions_covered", None, raising=False)
    day = "2025-01-07"
    (event,) = actions_dataset.get_split_dividend("600001.XSHG", day, day)
    assert event["scale_factor"] == pytest.approx(1.1)


@pytest.mark.unit
@requires_action_coverage
def test_local_dividend_known_empty_without_actions_partition(tmp_path):
    """输入临时目录，生成空权益同步收据并验证无权益分区时仍返回空记录。无返回，差异导致断言失败。"""
    code, start, end = "600000.XSHG", "2025-01-06", "2025-01-10"
    service = sync_actions(tmp_path, [code], start, end, [])
    service.publisher.publish(
        PublishRequest("instrument_master", "fixture", "master"),
        pd.DataFrame(
            [
                {
                    "canonical_code": code,
                    "security_type": "stock",
                    "display_name": code,
                    "exchange": "XSHG",
                }
            ]
        ),
    )
    provider = LocalBulletDataProvider({"workspace_root": str(tmp_path)})
    assert not provider.local._manifest().partitions_for("corporate_actions")
    assert provider.get_split_dividend(code, start, end) == []


@pytest.mark.unit
@requires_action_coverage
def test_local_dividend_coverage_failure_reaches_backtest_day(actions_dataset, monkeypatch):
    """输入部分覆盖的本地实例和补丁器，验证回测盘前原样传播 LocalCoverageError。无返回，差异导致断言失败。"""
    monkeypatch.setattr(api, "_provider", actions_dataset)
    monkeypatch.setattr(api, "_current_context", None)
    trade_day = datetime(2025, 1, 13)
    code = "600000.XSHG"
    pos = Position(
        security=code,
        total_amount=100,
        closeable_amount=100,
        avg_cost=10,
        buy_time=datetime(2025, 1, 2),
    )
    portfolio = Portfolio(available_cash=1000.0, positions={code: pos})
    engine = BacktestEngine()
    engine.context = Context(portfolio=portfolio, current_dt=trade_day)
    with pytest.raises(LocalCoverageError) as error:
        engine._run_trading_day(trade_day, [(time(9, 30), time(15, 0))])
    assert error.value.diagnostic["gaps"] == [
        {
            "object_name": "corporate_actions",
            "canonical_code": code,
            "start": "2025-01-03",
            "end": "2025-01-13",
            "reason": "MISSING_CORPORATE_ACTIONS_COVERAGE",
        }
    ]
    assert portfolio.available_cash == 1000
    assert pos.total_amount == 100


@pytest.mark.unit
def test_missing_ex_date_with_other_dates_is_not_bookable(actions_dataset):
    """输入本地权益实例，验证仅有公告、登记或支付日期的记录均不生成入账事件。无返回，差异导致断言失败。"""
    assert actions_dataset.get_split_dividend("600002.XSHG") == []


@pytest.mark.unit
@pytest.mark.parametrize("first", ["split", "dividend"])
def test_same_day_split_and_cash_use_original_units(actions_dataset, monkeypatch, first):
    """输入本地权益实例、补丁器及事件首项类型，验证两种事件顺序的现金、份额、成本与重跑结果。无返回，差异导致断言失败。"""
    code = "510300.XSHG"
    trade_day = datetime(2025, 1, 8)
    events = actions_dataset.get_split_dividend(code, trade_day, trade_day)
    assert sorted(event["action_type"] for event in events) == ["dividend", "split"]
    events.sort(key=lambda event: event["action_type"] != first)
    engine = BacktestEngine()
    monkeypatch.setattr(engine, "_load_corporate_actions", lambda *args, **kwargs: events)
    monkeypatch.setattr(engine, "_is_security_paused_on_date", lambda *_: False)
    pos = Position(
        security=code,
        total_amount=100,
        closeable_amount=100,
        avg_cost=10,
        buy_time=datetime(2025, 1, 7),
    )
    pos.update_price(10)
    portfolio = Portfolio(available_cash=1000.0, positions={code: pos})
    engine.context = Context(portfolio=portfolio, current_dt=trade_day)
    for _ in range(2):
        engine._apply_dividends_for_day(trade_day)
        assert portfolio.available_cash == 1020
        assert pos.total_amount == pos.closeable_amount == 200
        assert pos.avg_cost == pos.acc_avg_cost == pytest.approx(4.9)


@pytest.fixture
def adjustment_dataset(tmp_path, request):
    """输入临时目录和用例参数，发布原始行情及可选权益或原生因子，返回查询实例、证券和日期列表。缺派生能力时跳过对应场景，构造失败向上传播。"""
    source = request.param
    native_reference = source in {"legacy", "early_reference", "missing_reference_bridge", "missing_after_reference"}
    if not native_reference and not hasattr(LocalDataProvider, "resolve_adjustment_factors"):
        pytest.skip("当前 bullet-data 不具备派生复权因子接口")
    publisher = DatasetPublisher(tmp_path)
    code = "510300.XSHG"
    days = ["2025-01-08", "2025-01-09", "2025-01-10"]
    objects = {
        "trade_calendar": [{"market": "XSHG", "trade_date": day, "is_open": True} for day in days],
        "instrument_master": [
            {
                "canonical_code": code,
                "security_type": "fund",
                "display_name": code,
                "exchange": "XSHG",
            }
        ],
        "price_bars_1d": [
            {
                "canonical_code": code,
                "trade_date": day,
                "open": price,
                "high": price,
                "low": price,
                "close": price,
                "volume": 100.0,
            }
            for day, price in zip(days, [10.0, 10.0, 9.0])
            if source != "missing_reference" or day != days[-1]
        ],
    }
    if source == "adjustment_factor" or native_reference:
        objects["adjustment_factor"] = [
            {"canonical_code": code, "trade_date": day, "factor": factor}
            for day, factor in zip(days, [1.0, 1.0, 2.0])
        ]
    if source in {"early_reference", "missing_reference_bridge", "missing_after_reference"}:
        code_days = ["2024-12-31", "2025-01-03", "2025-01-07"]
        if source == "missing_after_reference":
            code_days.remove("2025-01-07")
        objects["trade_calendar"] += [
            {"market": "XSHG", "trade_date": day, "is_open": True} for day in code_days
        ]
        if source != "missing_reference_bridge":
            objects["trade_calendar"].append(
                {"market": "XSHG", "trade_date": "2025-01-06", "is_open": False}
            )
        objects["adjustment_factor"] += [
            {"canonical_code": code, "trade_date": day, "factor": 0.5} for day in code_days
        ]
    for name, rows in objects.items():
        publisher.publish(
            PublishRequest(name, "fixture", name),
            pd.DataFrame(rows).assign(source_name="fixture"),
        )
    if source in {"derived", "adjustment_factor", "missing_reference"}:
        from bullet_data import (
            BulletTradeSyncSource,
            IncrementalSyncRequest,
            MaintenanceService,
            ProviderSyncContract,
        )
        from bullet_data.schema import get_object_spec

        def fetch_actions(security, *, start_date, end_date):
            """输入证券和起止日，返回窗口内的标准合成分红表，无匹配时返回空表。"""
            rows = []
            if security == code and start_date <= days[-1] <= end_date:
                rows.append(
                    {
                        "canonical_code": code,
                        "action_date": days[-1],
                        "ex_date": days[-1],
                        "action_type": "dividend",
                        "bonus_pre_tax": 1.0,
                        "source_name": "fixture",
                    }
                )
            return pd.DataFrame.from_records(
                rows, columns=get_object_spec("corporate_actions").columns
            )

        upstream = BulletTradeSyncSource(
            SimpleNamespace(get_corporate_actions_detail=fetch_actions),
            source_name="fixture",
            contract=ProviderSyncContract(corporate_actions_detail=True),
            observed_at=days[-1],
        )
        receipt = MaintenanceService(tmp_path).run_incremental(
            IncrementalSyncRequest(
                "sync-actions", "corporate_actions", "fixture", [code], days[0], days[-1]
            ),
            upstream,
        )
        assert receipt.state == "SUCCEEDED"
    return LocalBulletDataProvider({"workspace_root": str(tmp_path)}), code, days


@pytest.mark.unit
@pytest.mark.parametrize(
    "adjustment_dataset, source, expected_factor",
    [
        ("derived", "derived:corporate_actions", 0.9),
        ("adjustment_factor", "adjustment_factor", 0.5),
    ],
    indirect=["adjustment_dataset"],
)
def test_local_dynamic_adjustment(adjustment_dataset, source, expected_factor):
    """输入复权金样、预期来源和因子，验证原生优先、休市参考日及复权结果。无返回，差异导致断言失败。"""
    provider, code, days = adjustment_dataset
    earlier = provider.get_price(
        code,
        start_date=days[0],
        end_date=days[1],
        fields=["close", "factor"],
        pre_factor_ref_date=days[1],
    )
    assert earlier.close.tolist() == pytest.approx([10.0, 10.0])
    assert earlier.factor.tolist() == pytest.approx([1.0, 1.0])
    result = provider.get_price(
        code,
        start_date=days[0],
        end_date=days[1],
        fields=["close", "factor"],
        pre_factor_ref_date="2025-01-11",
    )
    assert result.close.tolist() == pytest.approx([10.0 * expected_factor] * 2)
    assert result.factor.tolist() == pytest.approx([expected_factor] * 2)
    assert result.attrs["adjustment_source"] == source


@pytest.mark.unit
@pytest.mark.parametrize(
    "adjustment_dataset, expected_gap",
    [("missing", "corporate_actions"), ("missing_reference", "price_bars_1d")],
    indirect=["adjustment_dataset"],
)
def test_local_dynamic_adjustment_requires_verified_coverage(adjustment_dataset, expected_gap):
    """输入有缺口的复权金样和预期缺项，验证查询抛出带诊断的 LocalCoverageError。无返回，差异导致断言失败。"""
    provider, code, days = adjustment_dataset

    with pytest.raises(LocalCoverageError) as error:
        provider.get_price(
            code,
            start_date=days[0],
            end_date=days[1],
            fields=["close", "factor"],
            pre_factor_ref_date=days[2],
        )
    (gap,) = error.value.diagnostic["gaps"]
    assert gap["reason"].startswith("MISSING_ADJUSTMENT_FACTOR:")
    assert expected_gap in gap["reason"]
    assert gap["end"] == days[2]
    assert error.value.diagnostic["fallback_attempted"] is False


@pytest.mark.unit
@pytest.mark.parametrize("adjustment_dataset", ["legacy"], indirect=True)
def test_local_adjustment_without_resolver(adjustment_dataset, monkeypatch):
    """输入原生复权金样和补丁器，关闭新版方法并验证原生因子及来源属性。无返回，差异导致断言失败。"""
    provider, code, days = adjustment_dataset
    monkeypatch.setattr(provider.local, "resolve_adjustment_factors", None, raising=False)
    result = provider.get_price(
        code,
        start_date=days[0],
        end_date=days[1],
        fields=["close", "factor"],
        pre_factor_ref_date="2025-01-11",
    )
    assert result.close.tolist() == pytest.approx([5.0, 5.0])
    assert result.factor.tolist() == pytest.approx([0.5, 0.5])
    assert result.attrs["adjustment_source"] == "adjustment_factor"


@pytest.mark.unit
@pytest.mark.parametrize("adjustment_dataset", ["early_reference"], indirect=True)
def test_local_early_closed_reference_ignores_gaps_before_last_open(adjustment_dataset):
    """输入含早期休市参考日的复权金样，验证结果以最近开市日为基准。无返回，差异导致断言失败。"""
    provider, code, days = adjustment_dataset
    result = provider.get_price(
        code,
        start_date=days[0],
        end_date=days[1],
        fields=["close", "factor"],
        pre_factor_ref_date="2025-01-06",
    )
    assert result.close.tolist() == [20.0, 20.0]
    assert result.factor.tolist() == [2.0, 2.0]


@pytest.mark.unit
@pytest.mark.parametrize(
    "adjustment_dataset, missing",
    [("missing_reference_bridge", "2025-01-06"), ("missing_after_reference", "2025-01-07")],
    indirect=["adjustment_dataset"],
)
def test_local_early_reference_requires_contiguous_calendar(adjustment_dataset, missing):
    """输入有日历缺口的复权金样和预期缺失日期，验证抛出对应的 LocalCoverageError。无返回，差异导致断言失败。"""
    provider, code, days = adjustment_dataset
    with pytest.raises(LocalCoverageError) as error:
        provider.get_price(
            code,
            start_date=days[0],
            end_date=days[1],
            fields=["close", "factor"],
            pre_factor_ref_date="2025-01-06",
        )
    (gap,) = error.value.diagnostic["gaps"]
    assert gap["reason"] == "MISSING_TRADE_CALENDAR"
    assert gap["start"] == gap["end"] == missing
