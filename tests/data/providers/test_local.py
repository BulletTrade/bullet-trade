"""本地标准数据 API 的离线金样。

作者: BruceLee
职责: 验证真实 Parquet 发布、固定版本、标准形状、缺口和未来时点边界。
输入: 临时目录和明确的合成日/分钟量价；输出: 值、版本和无回退断言。
上下游: DatasetPublisher -> LocalBulletDataProvider -> BulletTrade 公共 API。
约定: 全程禁止网络，测试数据不代表供应商或生产数据验收。
"""

import socket
import threading
from datetime import datetime

import pandas as pd
import pytest
from bullet_data.coverage import expected_trade_5m_bars, expected_trade_minutes
from bullet_data.provider import LocalCoverageError
from bullet_data.publisher import DatasetPublisher, PublishRequest

from bullet_trade.data.providers.local import (
    LocalBulletDataProvider,
    _expected_trade_1m_slots_fast,
    _expected_trade_5m_slots_fast,
)

CODES = ["000001.XSHE", "510300.XSHG"]
DATES = ["2025-01-02", "2025-01-03", "2025-01-06"]


def publish(publisher, object_name, frame, run_id=None, **kwargs):
    """输入对象/事实表/发布参数，返回真实 manifest；仅在临时目录发布。"""
    return publisher.publish(
        PublishRequest(
            object_name=object_name,
            source_name="fixture",
            sync_run_id=run_id or object_name,
            **kwargs
        ),
        frame,
    )


@pytest.fixture
def dataset(tmp_path, monkeypatch):
    """输入临时目录与补丁器，发布金样并禁网，返回发布器及固定 provider。"""

    def deny(*args, **kwargs):
        """输入任何联网参数即失败；无返回，阻止意外 SDK 或客户端访问。"""
        raise AssertionError("离线金样禁止联网")

    monkeypatch.setattr(socket.socket, "connect", deny)
    publisher = DatasetPublisher(tmp_path)
    publish(
        publisher,
        "trade_calendar",
        pd.DataFrame([{"market": "XSHG", "trade_date": date, "is_open": True} for date in DATES]),
    )
    publish(
        publisher,
        "instrument_master",
        pd.DataFrame(
            [
                {
                    "canonical_code": code,
                    "display_name": "测试" + code,
                    "name": code,
                    "security_type": "stock" if index == 0 else "fund",
                    "exchange": code.split(".")[1],
                    "list_date": "2020-01-01",
                    "delist_date": None,
                }
                for index, code in enumerate(CODES)
            ]
        ),
    )
    publish(
        publisher,
        "price_bars_1d",
        pd.DataFrame(
            [
                {
                    "canonical_code": code,
                    "trade_date": date,
                    "open": 10.0 + index,
                    "high": 12.0 + index,
                    "low": 9.0 + index,
                    "close": 10.0 + index,
                    "volume": 100.0,
                    "money": 1000.0,
                    "paused": index == 1,
                    "high_limit": 15.0,
                    "low_limit": 5.0,
                }
                for code in CODES
                for index, date in enumerate(DATES)
            ]
        ),
    )
    publish(
        publisher,
        "adjustment_factor",
        pd.DataFrame(
            [
                {
                    "canonical_code": code,
                    "trade_date": date,
                    "factor": factor,
                    "source_name": "fixture",
                }
                for code in CODES
                for date, factor in zip(DATES, [1.0, 2.0, 2.0])
            ]
        ),
    )
    publish(
        publisher,
        "price_bars_1m",
        pd.DataFrame(
            [
                {
                    "canonical_code": CODES[0],
                    "trade_time": "2025-01-02 " + time,
                    "trade_date": DATES[0],
                    "open": price,
                    "close": price,
                    "high": price,
                    "low": price,
                    "volume": 100.0,
                    "money": price * 100,
                }
                for time, price in [("09:31:00", 10.0), ("09:32:00", 10.5)]
            ]
        ),
    )
    provider = LocalBulletDataProvider({"workspace_root": str(tmp_path)})
    return publisher, provider


def test_raw_pre_adjustment_and_fixed_reference(dataset):
    """输入固定数据，验证原始/前复权及因子值，参考日不读取未来因子。"""
    _, provider = dataset
    raw = provider.get_price(
        CODES[0], start_date=DATES[0], end_date=DATES[-1], fields=["close"], fq=None
    )
    adjusted = provider.get_price(
        CODES[0], start_date=DATES[0], end_date=DATES[-1], fields=["close", "factor"]
    )
    earlier = provider.get_price(
        CODES[0], start_date=DATES[0], end_date=DATES[0], fields=["close", "factor"]
    )
    assert raw.close.tolist() == [10.0, 11.0, 12.0]
    assert adjusted.close.tolist() == [5.0, 11.0, 12.0]
    assert adjusted.factor.tolist() == [0.5, 1.0, 1.0]
    assert earlier.close.tolist() == [10.0]
    assert earlier.factor.tolist() == [1.0]
    assert isinstance(raw.index, pd.DatetimeIndex)
    assert raw.attrs["data_source"]["manifest_id"] == provider.manifest_id


def test_multiple_security_shapes_and_count(dataset):
    """输入证券列表，验证标准宽表/长表、字段顺序和倒推条数。"""
    _, provider = dataset
    wide = provider.get_price(
        CODES, end_date=DATES[-1], count=2, fields=["close", "volume"], panel=True, fq=None
    )
    long = provider.get_price(
        CODES, end_date=DATES[-1], count=2, fields=["close"], panel=False, fq=None
    )
    assert wide.columns.names == ["field", "code"]
    assert wide["close"][CODES[0]].tolist() == [11, 12]
    assert long.columns.tolist() == ["time", "code", "close"]
    assert long.code.tolist() == CODES + CODES
    assert long.close.tolist() == [11, 11, 12, 12]


def test_paused_skip_and_nan_fill(dataset):
    """输入明确停牌行，验证跳过与不填充，count 仍取得指定非停牌条数。"""
    _, provider = dataset
    skipped = provider.get_price(
        CODES[0], end_date=DATES[-1], count=2, skip_paused=True, fields=["close", "paused"], fq=None
    )
    unfilled = provider.get_price(
        CODES[0],
        start_date=DATES[0],
        end_date=DATES[-1],
        fill_paused=False,
        fields=["close", "paused"],
        fq=None,
    )
    assert skipped.index.strftime("%Y-%m-%d").tolist() == [DATES[0], DATES[-1]]
    assert skipped.close.tolist() == [10, 12]
    assert pd.isna(unfilled.iloc[1].close)
    assert bool(unfilled.iloc[1].paused)


def test_minute_end_is_exact_and_missing_status_is_not_normal(dataset):
    """输入分钟时间，验证 UTC 换算、截止不越界，缺停牌状态明确报缺。"""
    _, provider = dataset
    frame = provider.get_price(
        CODES[0],
        start_date="2025-01-02 09:31",
        end_date="2025-01-02T01:31:00Z",
        frequency="minute",
        fields=["close"],
        fq=None,
    )
    assert frame.close.tolist() == [10.0]
    with pytest.raises(LocalCoverageError) as error:
        provider.get_price(
            CODES[0],
            start_date="2025-01-02 09:31",
            end_date="2025-01-02 09:32",
            frequency="1m",
            fields=["paused"],
            fq=None,
        )
    assert error.value.diagnostic["gaps"][0]["reason"] == "UNKNOWN_PAUSED_STATE"


def test_calendar_and_instrument_history(dataset):
    """输入日期与类型，验证开市日及证券元数据，不推测历史未知字段。"""
    _, provider = dataset
    assert provider.get_trade_days(end_date=DATES[-1], count=2) == [
        datetime(2025, 1, 3),
        datetime(2025, 1, 6),
    ]
    assert provider.get_all_securities("fund", date=DATES[0]).index.tolist() == [CODES[1]]
    assert (
        provider.get_security_info(CODES[0], date=DATES[0])["start_date"].isoformat()
        == "2020-01-01"
    )
    with pytest.raises(LocalCoverageError):
        provider.get_security_info("UNKNOWN.XSHG", date=DATES[0])
    with pytest.raises(LocalCoverageError):
        provider.get_trade_days(start_date=DATES[0], end_date="2025-01-07")


def test_old_manifest_does_not_follow_new_publication(dataset):
    """发布替换事实后，验证旧实例和指定旧 manifest 查询仍得到原数据。"""
    publisher, provider = dataset
    replacement = provider.local.query(
        object_name="price_bars_1d", codes=[CODES[0]], start=DATES[0], end=DATES[0]
    )
    replacement["close"] = 999.0
    replacement["high"] = 1000.0
    publish(
        publisher,
        "price_bars_1d",
        replacement,
        run_id="replace",
        merge_mode="replace_range",
        scope={"codes": [CODES[0]], "start": DATES[0], "end": DATES[0]},
        confirm_replace_range=True,
    )
    new = LocalBulletDataProvider(
        {"workspace_root": str(publisher.manifest_store.layout.workspace_root)}
    )
    assert new.manifest_id != provider.manifest_id
    assert provider.get_price(
        CODES[0], start_date=DATES[0], end_date=DATES[0], fields=["close"], fq=None
    ).close.tolist() == [10]
    assert new.get_price(
        CODES[0], start_date=DATES[0], end_date=DATES[0], fields=["close"], fq=None
    ).close.tolist() == [999]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"count": True},
        {"count": 0},
        {"start_date": DATES[0], "count": 1},
        {"frequency": "tick"},
        {"fq": "post"},
        {"skip_paused": True, "security": CODES},
        # 参考日晚于查询区间现在是合法前复权语义；超出覆盖时改为明确缺口，
        # 见 test_reference_after_query_end_uses_reference_factor_and_missing_reference_is_gap。
    ],
)
def test_invalid_or_unsupported_parameters_fail_explicitly(dataset, kwargs):
    """输入不支持或冲突参数，验证明确失败而不是空表或假结果。"""
    _, provider = dataset
    arguments = {"security": CODES[0], "end_date": DATES[-1], "fields": ["close"]}
    arguments.update(kwargs)
    with pytest.raises((ValueError, NotImplementedError)):
        provider.get_price(**arguments)


def test_missing_field_count_and_future_calendar_fail(dataset):
    """输入缺字段、超量条数和超出日历请求，验证结构化缺口且不访问远程。"""
    _, provider = dataset
    for options in [{"fields": ["missing"]}, {"count": 4}, {"end_date": "2025-01-07"}]:
        arguments = {"security": CODES[0], "end_date": DATES[-1], "fq": None}
        arguments.update(options)
        with pytest.raises(LocalCoverageError) as error:
            provider.get_price(**arguments)
        assert error.value.diagnostic["fallback_attempted"] is False


def test_public_api_propagates_local_errors_and_factory(dataset, monkeypatch):
    """装配公共 API，验证本地缺口传播，不吞成空表，不导入外部 SDK。"""
    from bullet_trade.data import api

    publisher, provider = dataset
    previous = api._provider
    context = api._current_context
    monkeypatch.setattr(api, "_current_context", None)
    try:
        api.set_data_provider(provider)
        result = api.get_price(
            CODES[0], start_date=DATES[0], end_date=DATES[0], fields=["close"], fq=None
        )
        assert result.close.tolist() == [10]
        with pytest.raises(LocalCoverageError):
            api.get_price(CODES[0], end_date="2025-01-07", fields=["close"], fq=None)
        with pytest.raises(LocalCoverageError):
            api.get_security_info("UNKNOWN.XSHG")
        created = api._create_provider(
            "local",
            {
                "workspace_root": str(publisher.manifest_store.layout.workspace_root),
                "manifest_id": provider.manifest_id,
            },
        )
        assert created.manifest_id == provider.manifest_id
    finally:
        api._provider = previous
        api._current_context = context
        api._security_info_cache.clear()




def test_empty_schema_field_reason_names_the_field(tmp_path, monkeypatch):
    """列已发布但值全空（如来源未提供涨跌停价）时，缺口原因写明字段名，不留空。"""
    monkeypatch.setattr(socket.socket, "connect", lambda *a, **k: (_ for _ in ()).throw(AssertionError("禁网")))
    publisher = DatasetPublisher(tmp_path)
    publish(publisher, "trade_calendar",
            pd.DataFrame([{"market": "XSHG", "trade_date": date, "is_open": True} for date in DATES]))
    publish(publisher, "instrument_master", pd.DataFrame([{
        "canonical_code": "510300.XSHG", "display_name": "300ETF", "name": "300ETF",
        "security_type": "fund", "exchange": "XSHG", "list_date": "2012-05-28", "delist_date": None}]))
    publish(publisher, "price_bars_1d", pd.DataFrame([{
        "canonical_code": "510300.XSHG", "trade_date": date, "open": 4.0, "high": 4.1, "low": 3.9,
        "close": 4.0, "volume": 1.0, "money": 4.0, "paused": False,
        "high_limit": float("nan"), "low_limit": float("nan")} for date in DATES]))
    provider = LocalBulletDataProvider({"workspace_root": str(tmp_path)})
    with pytest.raises(LocalCoverageError) as error:
        provider.get_price(security="510300.XSHG", end_date=DATES[-1], count=1,
                           fields=["close", "high_limit"], fq=None, fill_paused=True)
    reasons = [gap["reason"] for gap in error.value.diagnostic["gaps"]]
    assert reasons == ["MISSING_FIELD:high_limit"]
    assert error.value.diagnostic["fallback_attempted"] is False


def test_reference_after_query_end_uses_reference_factor_and_missing_reference_is_gap(dataset):
    """固定参考日晚于查询区间（回测以结束日为基准）时按参考日因子前复权；超出覆盖则明确缺口。"""
    _, provider = dataset
    early = provider.get_price(
        CODES[0], start_date=DATES[0], end_date=DATES[0], fields=["close", "factor"],
        pre_factor_ref_date=DATES[-1],
    )
    assert early.close.tolist() == [5.0]
    assert early.factor.tolist() == [0.5]
    with pytest.raises(LocalCoverageError) as error:
        provider.get_price(
            CODES[0], start_date=DATES[0], end_date=DATES[0], fields=["close"],
            pre_factor_ref_date="2025-01-08",
        )
    assert error.value.diagnostic["fallback_attempted"] is False


def _full_day_1m_frame(code: str, day: str, base_price: float = 10.0) -> pd.DataFrame:
    """构造指定交易日完整 240 根连续 1 分钟行情表，用于离线验证单日缓存。"""
    rows = []
    idx = 0
    for start_h, start_m, count in ((9, 31, 120), (13, 1, 120)):
        base = pd.Timestamp(f"{day} {start_h:02d}:{start_m:02d}:00")
        for offset in range(count):
            ts = (base + pd.Timedelta(minutes=offset)).strftime("%Y-%m-%d %H:%M:%S")
            px = round(base_price + idx * 0.001, 3)
            rows.append(
                {
                    "canonical_code": code,
                    "trade_time": ts,
                    "trade_date": day,
                    "open": px,
                    "high": px,
                    "low": px,
                    "close": px,
                    "volume": 1000.0,
                    "money": px * 1000.0,
                }
            )
            idx += 1
    return pd.DataFrame(rows)


def test_intraday_read_cache_reuses_manifest_and_isolates_mutation(tmp_path, monkeypatch):
    """同一完整交易日高频逐分钟查询只读盘一次、不泄露未来分钟、且调用方改写返回值不污染缓存。"""
    monkeypatch.setattr(
        socket.socket, "connect", lambda *a, **k: (_ for _ in ()).throw(AssertionError("禁网"))
    )
    publisher = DatasetPublisher(tmp_path)
    publish(
        publisher,
        "trade_calendar",
        pd.DataFrame([{"market": "XSHG", "trade_date": d, "is_open": True} for d in DATES]),
    )
    publish(
        publisher,
        "instrument_master",
        pd.DataFrame(
            [
                {
                    "canonical_code": CODES[0],
                    "display_name": "测试" + CODES[0],
                    "name": CODES[0],
                    "security_type": "stock",
                    "exchange": "XSHE",
                    "list_date": "2020-01-01",
                    "delist_date": None,
                }
            ]
        ),
    )
    publish(publisher, "price_bars_1m", _full_day_1m_frame(CODES[0], DATES[0], 10.0))

    provider = LocalBulletDataProvider({"workspace_root": str(tmp_path)})
    counts = {"calendar": 0, "1m": 0, "preflight": 0}
    real_query = provider.local.query
    real_preflight = provider.local.preflight

    def spy_query(*args, **kwargs):
        obj = kwargs.get("object_name")
        if obj == "trade_calendar":
            counts["calendar"] += 1
        elif obj == "price_bars_1m":
            counts["1m"] += 1
        return real_query(*args, **kwargs)

    def spy_preflight(*args, **kwargs):
        counts["preflight"] += 1
        return real_preflight(*args, **kwargs)

    monkeypatch.setattr(provider.local, "query", spy_query)
    monkeypatch.setattr(provider.local, "preflight", spy_preflight)

    after_first = None
    for minute in range(1, 21):
        ts = f"{DATES[0]} 09:{30 + minute:02d}:00"
        df = provider.get_price(
            CODES[0],
            start_date=ts,
            end_date=ts,
            frequency="1m",
            fields=["close"],
            fq=None,
        )
        assert len(df) == 1
        assert df.index[0] == pd.Timestamp(ts)
        expected_px = round(10.0 + (minute - 1) * 0.001, 3)
        assert df["close"].iloc[0] == pytest.approx(expected_px)
        # 故意原地修改返回 DataFrame，验证不会污染内部只读缓存
        df.iloc[0, 0] = -999.0
        if minute == 1:
            after_first = dict(counts)

    # 再次读取第 1 分钟确认未受污染，且首分钟预热后后续 20 次高频查询底层零读盘、零重复预检
    recheck = provider.get_price(
        CODES[0],
        start_date=f"{DATES[0]} 09:31:00",
        end_date=f"{DATES[0]} 09:31:00",
        frequency="1m",
        fields=["close"],
        fq=None,
    )
    assert recheck["close"].iloc[0] == pytest.approx(10.0)
    assert after_first is not None
    assert counts == after_first
    assert counts["preflight"] == 1


def test_partial_day_gap_not_masked_or_prematurely_raised_by_cache(dataset):
    """单日仅存在局部分钟时，缓存既不因下午缺数提前报错，也不放行缺失分钟查询。"""
    _, provider = dataset
    # dataset 仅发布了 2025-01-02 09:31 与 09:32 两根分钟线
    ok = provider.get_price(
        CODES[0],
        start_date="2025-01-02 09:31:00",
        end_date="2025-01-02 09:32:00",
        frequency="1m",
        fields=["close"],
        fq=None,
    )
    assert ok["close"].tolist() == [10.0, 10.5]
    # 查询缺失的 09:33 仍必须抛出 LocalCoverageError，绝不误放行
    with pytest.raises(LocalCoverageError):
        provider.get_price(
            CODES[0],
            start_date="2025-01-02 09:33:00",
            end_date="2025-01-02 09:33:00",
            frequency="1m",
            fields=["close"],
            fq=None,
        )


def test_fast_slot_helpers_handle_subsecond_and_wider_open_days(dataset):
    """时间槽快速生成须严格等价于 coverage 参考实现：含亚秒边界、同秒倒置与宽于窗口的 open_days。"""
    _, provider = dataset
    cal = pd.DataFrame([{"trade_date": d, "is_open": True} for d in DATES])
    cases = [
        ("2025-01-02 09:31:00.500000", "2025-01-02 09:35:00"),
        ("2025-01-02 09:35:00.250000", "2025-01-02 09:45:00"),
        ("2025-01-02 09:30:00", "2025-01-02 13:00:00"),
        ("2025-01-02 11:30:00", "2025-01-02 13:01:00"),
        ("2025-01-03 10:00:00", "2025-01-03 10:05:00"),
        ("2025-01-02 09:31:00.800000", "2025-01-02 09:31:00.200000"),
    ]
    for s_raw, e_raw in cases:
        s_ts, e_ts = pd.Timestamp(s_raw), pd.Timestamp(e_raw)
        orig_1m, _ = expected_trade_minutes(cal, start_dt=s_raw, end_dt=e_raw)
        orig_5m, _ = expected_trade_5m_bars(cal, start_dt=s_raw, end_dt=e_raw)
        assert _expected_trade_1m_slots_fast(DATES, s_ts, e_ts) == orig_1m
        assert _expected_trade_5m_slots_fast(DATES, s_ts, e_ts) == orig_5m

    # 端到端验证带亚秒 start_date 不会多包含 09:31:00
    sub = provider.get_price(
        CODES[0],
        start_date="2025-01-02 09:31:00.500000",
        end_date="2025-01-02 09:32:00",
        frequency="1m",
        fields=["close"],
        fq=None,
    )
    assert sub.index.tolist() == [pd.Timestamp("2025-01-02 09:32:00")]
    assert sub["close"].tolist() == [10.5]


def test_daily_cache_scopes_queries_by_year_and_single_day_gap_preflights_once(dataset, monkeypatch):
    """日线缓存按 (code, year) 分片读取，绝不扫无关年份；单日 1d 缺口仅预检一次。"""
    _, provider = dataset
    daily_bar_queries = []
    preflight_calls = []
    in_preflight = [False]
    real_query = provider.local.query
    real_preflight = provider.local.preflight

    def spy_query(*args, **kwargs):
        if kwargs.get("object_name") == "price_bars_1d" and not in_preflight[0]:
            daily_bar_queries.append((kwargs.get("codes"), kwargs.get("start"), kwargs.get("end")))
        return real_query(*args, **kwargs)

    def spy_preflight(*args, **kwargs):
        preflight_calls.append((kwargs.get("frequency"), kwargs.get("start"), kwargs.get("end")))
        in_preflight[0] = True
        try:
            return real_preflight(*args, **kwargs)
        finally:
            in_preflight[0] = False

    monkeypatch.setattr(provider.local, "query", spy_query)
    monkeypatch.setattr(provider.local, "preflight", spy_preflight)

    first = provider.get_price(
        CODES[0], start_date=DATES[0], end_date=DATES[0], frequency="1d", fields=["close"], fq=None
    )
    second = provider.get_price(
        CODES[0], start_date=DATES[1], end_date=DATES[1], frequency="1d", fields=["close"], fq=None
    )
    repeat_first = provider.get_price(
        CODES[0], start_date=DATES[0], end_date=DATES[0], frequency="1d", fields=["close"], fq=None
    )
    assert not first.empty and not second.empty
    assert repeat_first["close"].tolist() == first["close"].tolist()
    # 仅按 2025 自然年查询一次，绝不传 start=None/end=None 全历史扫描；且重复查同日零新增 preflight
    assert daily_bar_queries == [([CODES[0]], "2025-01-01", "2025-12-31")]
    assert len(preflight_calls) == 2

    # 验证单日 1d 缺口只调用一次 local.preflight（不会探针失败后再重复调用一次）
    preflight_calls.clear()
    with pytest.raises(LocalCoverageError):
        provider._preflight_cached(
            code="999999.XSHG",
            start_slot=DATES[0],
            end_slot=DATES[0],
            frequency="1d",
            require_adjustment=False,
        )
    assert len(preflight_calls) == 1


def test_calendar_nullable_boolean_outside_range_and_concurrent_clear_cache(dataset, monkeypatch):
    """表外 pd.NA 不应阻断有效区间日历查询；多线程并发访问与 clear_cache 须线程安全且清权益缓存。"""
    _, provider = dataset
    real_query = provider.local.query

    def query_with_outside_na(*args, **kwargs):
        if kwargs.get("object_name") == "trade_calendar":
            return pd.DataFrame(
                {
                    "market": ["XSHG", "XSHG", "XSHG"],
                    "trade_date": ["2025-01-02", "2025-01-03", "2025-01-06"],
                    "is_open": pd.array([True, True, pd.NA], dtype="boolean"),
                }
            )
        return real_query(*args, **kwargs)

    monkeypatch.setattr(provider.local, "query", query_with_outside_na)
    provider.clear_cache()
    cal_ok = provider._calendar("2025-01-02", "2025-01-03")
    assert cal_ok["trade_date"].tolist() == ["2025-01-02", "2025-01-03"]
    with pytest.raises(LocalCoverageError):
        provider._calendar("2025-01-02", "2025-01-06")

    # 恢复正常日历并验证多线程并发读写与 clear_cache 无崩溃且清空 _actions_by_code
    monkeypatch.setattr(provider.local, "query", real_query)
    provider.clear_cache()
    provider._actions_by_code[CODES[0]] = []
    provider.clear_cache()
    assert provider._actions_by_code == {}

    errors = []

    def reader():
        try:
            for _ in range(30):
                cal = provider._calendar(DATES[0], DATES[-1])
                assert len(cal) == len(DATES)
                df = provider.get_price(
                    CODES[0],
                    start_date=DATES[0],
                    end_date=DATES[1],
                    frequency="1d",
                    fields=["close"],
                    fq=None,
                )
                assert len(df) == 2
        except Exception as exc:
            errors.append(exc)

    def clearer():
        try:
            for _ in range(20):
                provider.clear_cache()
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=reader) for _ in range(3)] + [
        threading.Thread(target=clearer)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []


def test_invalid_resolved_factors_are_not_cached(dataset, monkeypatch):
    """resolve_adjustment_factors 返回非法因子时抛出 LocalCoverageError 且绝不写入 _factors_cache。"""
    _, provider = dataset
    bad_factors = pd.DataFrame(
        [{"canonical_code": CODES[0], "trade_date": DATES[0], "factor": -1.0}]
    )
    monkeypatch.setattr(
        provider.local,
        "resolve_adjustment_factors",
        lambda **kwargs: (bad_factors.copy(), "adjustment_factor"),
    )
    provider.clear_cache()
    with pytest.raises(LocalCoverageError):
        provider.get_price(
            CODES[0],
            start_date=DATES[0],
            end_date=DATES[1],
            frequency="1d",
            fields=["close"],
            fq="pre",
        )
    assert len(provider._factors_cache) == 0


