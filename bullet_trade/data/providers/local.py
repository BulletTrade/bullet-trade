"""Bullet Data 本地只读标准 API 适配。

作者: BruceLee
职责: 将固定 manifest 的 canonical Parquet 转换为 BulletTrade/聚宽形状。
输入: 本地工作区、行情目录、数据版本及标准行情查询参数。
输出: 行情、交易日、证券信息或明确的覆盖异常；不发布数据、不执行交易。
上下游: 研究/回测显式装配本 provider，存储及文件摘要校验复用 bullet-data。
约定: 不导入外部 SDK、不联网；缺字段不补零，不将未知停牌状态当正常。
"""

from __future__ import annotations

import math
from datetime import datetime
from typing import Any, Dict, List, Optional, Union

import pandas as pd

from .base import DataProvider

__all__ = ["LocalBulletDataProvider"]

DEFAULT_FIELDS = ["open", "close", "high", "low", "volume", "money"]
PRICE_FIELDS = ["open", "close", "high", "low", "avg", "pre_close", "high_limit", "low_limit"]
_SUPPORTED_EXTRAS = ("is_st", "display_name", "is_suspended")


def _normalize_codes(security: Union[str, List[str], Tuple[str, ...]]) -> List[str]:
    """将单只或多只证券代码归一化为去重保序列表。

    Args:
        security: 单个代码字符串或代码序列。

    Returns:
        List[str]: 去重且非空的证券代码列表。

    Raises:
        ValueError: 代码列表为空或包含非字符串/空字符串元素时抛出。
    """
    codes = [security] if isinstance(security, str) else list(dict.fromkeys(security or []))
    if not codes or any(not isinstance(item, str) or not item.strip() for item in codes):
        raise ValueError("请指定证券代码")
    return [item.strip() for item in codes]


def _expected_trade_5m_slots(
    calendar: pd.DataFrame, start_dt: pd.Timestamp, end_dt: pd.Timestamp
) -> List[str]:
    """生成 A 股交易日历区间内的标准 5 分钟 bar 结束时间槽。

    每日 48 根：上午 09:35..11:30（24 根），下午 13:05..15:00（24 根）。

    Args:
        calendar: 含 trade_date 与 is_open 列的交易日历表。
        start_dt: 窗口开始时间（含）。
        end_dt: 窗口结束时间（含）。

    Returns:
        List[str]: 按时间升序排列的 'YYYY-MM-DD HH:MM:SS' 字符串列表。
    """
    open_days = calendar.loc[calendar.is_open.astype(bool), "trade_date"].astype(str).tolist()
    slots: List[str] = []
    for day_str in open_days:
        day_base = pd.Timestamp(day_str[:10])
        for start_h, start_m, count_bars in ((9, 35, 24), (13, 5, 24)):
            cursor = day_base + pd.Timedelta(hours=start_h, minutes=start_m)
            for _ in range(count_bars):
                if start_dt <= cursor <= end_dt:
                    slots.append(cursor.strftime("%Y-%m-%d %H:%M:%S"))
                cursor += pd.Timedelta(minutes=5)
    return slots


def _parse_datetime_series(values: Any) -> pd.Series:
    """解析可能混含整秒与毫秒精度的本地时间戳序列。"""
    try:
        return pd.to_datetime(values, format="mixed")
    except TypeError:
        return pd.to_datetime(values)


def _aggregate_1m_to_5m(
    frame_1m: pd.DataFrame,
    slots_5m: List[str],
) -> pd.DataFrame:
    """将完整的 1 分钟 bar 精确聚合为指定标准 5 分钟结束时间槽的 5m bar。

    仅当某 5m 槽对应的全部 5 根 1m bar（[T-4m, ..., T]）均存在时才输出该 5m bar，
    不跳过缺行；缺失的 5m 槽不会出现在返回表中，交由上层 fail-closed 报错。

    Args:
        frame_1m: 含 trade_time 及 OHLCV 列的 1 分钟行情表。
        slots_5m: 需要聚合的目标 5 分钟结束时间字符串列表。

    Returns:
        pd.DataFrame: 聚合后的 5 分钟行情表，列含 trade_time、open/high/low/close/volume/money 等。
    """
    if frame_1m is None or frame_1m.empty or "trade_time" not in frame_1m.columns or not slots_5m:
        return pd.DataFrame()
    work = frame_1m.copy()
    work["_ts"] = _parse_datetime_series(work["trade_time"]).dt.strftime("%Y-%m-%d %H:%M:%S")
    work = work.drop_duplicates(subset=["_ts"], keep="last").set_index("_ts")

    rows: List[Dict[str, Any]] = []
    optional_last = [col for col in ("high_limit", "low_limit") if col in work.columns]
    optional_first = [col for col in ("pre_close",) if col in work.columns]
    has_paused = "paused" in work.columns
    has_avg = "avg" in work.columns
    code_val = work["canonical_code"].iloc[0] if "canonical_code" in work.columns and not work.empty else None

    for slot in slots_5m:
        slot_ts = pd.Timestamp(slot)
        members = [
            (slot_ts - pd.Timedelta(minutes=offset)).strftime("%Y-%m-%d %H:%M:%S")
            for offset in (4, 3, 2, 1, 0)
        ]
        if not all(member in work.index for member in members):
            continue
        sub = work.loc[members]
        rec: Dict[str, Any] = {
            "trade_time": slot,
            "trade_date": slot[:10],
            "open": float(sub["open"].iloc[0]) if "open" in sub else float("nan"),
            "high": float(sub["high"].max()) if "high" in sub else float("nan"),
            "low": float(sub["low"].min()) if "low" in sub else float("nan"),
            "close": float(sub["close"].iloc[-1]) if "close" in sub else float("nan"),
            "volume": float(sub["volume"].sum()) if "volume" in sub else float("nan"),
            "money": float(sub["money"].sum()) if "money" in sub else float("nan"),
        }
        if code_val is not None:
            rec["canonical_code"] = code_val
        if has_avg:
            if rec["volume"] > 0 and math.isfinite(rec["money"]):
                rec["avg"] = rec["money"] / rec["volume"]
            else:
                rec["avg"] = float(sub["avg"].iloc[-1])
        for col in optional_first:
            rec[col] = sub[col].iloc[0]
        for col in optional_last:
            rec[col] = sub[col].iloc[-1]
        if has_paused:
            p_vals = sub["paused"]
            if p_vals.isna().any() or not p_vals.isin([0, 1, True, False]).all():
                rec["paused"] = float("nan")
            else:
                rec["paused"] = bool(p_vals.astype(bool).any())
        rows.append(rec)
    return pd.DataFrame(rows)


def _datetime_to_tick_float(ts: pd.Timestamp) -> float:
    """将 Timestamp 换算为聚宽兼容的 YYYYMMDDHHMMSS.ffffff float64 时间戳。

    Args:
        ts: 规范化后的无时区 Timestamp。

    Returns:
        float: float64 编码时间戳。
    """
    ymd = ts.year * 10000 + ts.month * 100 + ts.day
    hms = ts.hour * 10000 + ts.minute * 100 + ts.second
    return float(ymd * 1_000_000 + hms) + float(ts.microsecond) / 1_000_000.0


def _timestamp(value: Any) -> pd.Timestamp:
    """规范日期到上海本地时间；输入日期，返回无时区时间，非法或空值抛 ValueError。"""
    parsed = pd.Timestamp(value)
    if pd.isna(parsed):
        raise ValueError("查询日期不能为空")
    if parsed.tzinfo is not None:
        parsed = parsed.tz_convert("Asia/Shanghai").tz_localize(None)
    return parsed


def _count(value: Optional[int]) -> Optional[int]:
    """校验条数；输入可选整数，返回原值，布尔、非整数或非正值抛 ValueError。"""
    if value is not None and (type(value) is not int or value <= 0):
        raise ValueError("count 必须为正整数")
    return value


class LocalBulletDataProvider(DataProvider):
    """绑定单一数据版本的只读适配器，无外部行情或凭据依赖。"""

    name = "bullet_data"
    strict_query_errors = True

    def __init__(self, config: Dict[str, Any]) -> None:
        """输入工作区、可选行情目录和版本配置，绑定只读版本并初始化权益缓存，无返回。缺工作目录抛 ValueError，依赖或数据加载失败原样传播。"""
        from bullet_data.provider import LocalDataProvider

        if not isinstance(config, dict) or not config.get("workspace_root"):
            raise ValueError("本地数据需要指定工作目录")
        self.local = LocalDataProvider(
            config["workspace_root"],
            market_data_root=config.get("market_data_root"),
            manifest_id=config.get("manifest_id"),
        )
        self.manifest_id = self.local.resolved_manifest_id
        self._actions_by_code: Dict[str, List[Dict[str, Any]]] = {}

    def _missing(self, object_name: str, code: str, start: str, end: str, reason: str) -> None:
        """输入对象/证券/区间/原因，抛结构化本地覆盖异常；不尝试其他数据源。"""
        from bullet_data.provider import CoverageGap, CoverageReport, LocalCoverageError

        raise LocalCoverageError(
            CoverageReport(
                False,
                self.manifest_id,
                "BULLET_DATA_LOCAL",
                (CoverageGap(object_name, code, start, end, reason),),
                (object_name,),
            )
        )

    def _calendar(self, start: Any = None, end: Any = None) -> pd.DataFrame:
        """输入上海交易日历的可选起止日，返回区间内排序后的日历副本。日期非法抛 ValueError，缺工作日记录或开市状态无效抛 LocalCoverageError。"""
        frame = self.local.query(object_name="trade_calendar", filters={"market": "XSHG"})
        if frame.empty or not {"trade_date", "is_open"}.issubset(frame.columns):
            self._missing("trade_calendar", "*", "", "", "MISSING_TRADE_CALENDAR")
        frame = frame.sort_values("trade_date").copy()
        first = _timestamp(start) if start is not None else _timestamp(frame.trade_date.min())
        last = _timestamp(end) if end is not None else _timestamp(frame.trade_date.max())
        if first.normalize() > last.normalize():
            raise ValueError("开始日期不能晚于结束日期")
        expected = set(pd.bdate_range(first.normalize(), last.normalize()).strftime("%Y-%m-%d"))
        actual = set(frame.trade_date.astype(str))
        missing = sorted(expected - actual)
        if missing:
            self._missing("trade_calendar", "*", missing[0], missing[-1], "MISSING_TRADE_CALENDAR")
        values = pd.to_datetime(frame.trade_date)
        selected = frame[(values >= first.normalize()) & (values <= last.normalize())].copy()
        flags = selected.is_open
        if flags.isna().any() or not flags.isin([True, False, 0, 1]).all():
            self._missing(
                "trade_calendar", "*", str(first.date()), str(last.date()), "UNKNOWN_OPEN_STATE"
            )
        return selected

    def get_trade_days(self, start_date=None, end_date=None, count=None) -> List[datetime]:
        """输入日期区间或条数，返回开市日；不足条数或日历缺口明确失败，无副作用。"""
        count = _count(count)
        if count is not None and start_date is not None:
            raise ValueError("不能同时指定 start_date 和 count")
        calendar = self._calendar(start_date, end_date)
        days = calendar.loc[calendar.is_open.astype(bool), "trade_date"].tolist()
        if count is not None:
            if len(days) < count:
                self._missing("trade_calendar", "*", "", str(end_date or ""), "INSUFFICIENT_COUNT")
            days = days[-count:]
        return [pd.Timestamp(item).to_pydatetime() for item in days]

    def _master(self, codes=None, date=None) -> pd.DataFrame:
        """输入可选证券与历史日期，返回主数据；不虚构上市日、名称或证券类型。"""
        frame = self.local.query(object_name="instrument_master", codes=codes)
        required = {"canonical_code", "display_name", "security_type"}
        if frame.empty or not required.issubset(frame.columns):
            self._missing(
                "instrument_master", ",".join(codes or ["*"]), "", "", "MISSING_INSTRUMENT_MASTER"
            )
        if date is not None:
            day = str(_timestamp(date).date())
            if "list_date" not in frame or frame.list_date.isna().any():
                self._missing("instrument_master", "*", day, day, "MISSING_LIST_DATE")
            frame = frame[frame.list_date.astype(str) <= day]
            if "delist_date" in frame:
                frame = frame[frame.delist_date.isna() | (frame.delist_date.astype(str) >= day)]
        return frame.rename(
            columns={"list_date": "start_date", "delist_date": "end_date", "security_type": "type"}
        ).copy()

    def get_all_securities(self, types="stock", date=None) -> pd.DataFrame:
        """输入证券类型和日期，返回以代码为索引的主数据；缺失必要历史字段抛异常。"""
        frame = self._master(date=date)
        wanted = [types] if isinstance(types, str) else list(types or [])
        if wanted:
            frame = frame[frame.type.isin(wanted)]
        return frame.set_index("canonical_code")

    def get_security_info(self, security: str, date=None) -> Dict[str, Any]:
        """输入证券和日期，返回元数据；证券不存在或历史不可见时抛覆盖异常。"""
        frame = self._master(codes=[security], date=date)
        if frame.empty:
            self._missing(
                "instrument_master",
                security,
                str(date or ""),
                str(date or ""),
                "SECURITY_NOT_VISIBLE",
            )
        output = frame.iloc[0].to_dict()
        output["code"] = output.pop("canonical_code")
        for column in ("start_date", "end_date"):
            if column in output:
                output[column] = (
                    None if pd.isna(output[column]) else _timestamp(output[column]).date()
                )
        return output

    def get_index_stocks(self, index_symbol: str, date=None) -> List[str]:
        """按生效区间查询指数成份；输入指数/日期，返回代码，缺对象不伪装空成份。"""
        if date is None:
            raise ValueError("本地指数成份查询需要指定日期")
        frame = self.local.query(object_name="index_members", filters={"index_code": index_symbol})
        if frame.empty or not {"canonical_code", "start_date", "end_date"}.issubset(frame):
            self._missing(
                "index_members", index_symbol, str(date), str(date), "MISSING_INDEX_MEMBERS"
            )
        day = str(_timestamp(date).date())
        selected = frame[
            (frame.start_date.astype(str) <= day)
            & (frame.end_date.isna() | (frame.end_date.astype(str) >= day))
        ]
        return sorted(selected.canonical_code.unique().tolist())

    def get_split_dividend(
        self, security: str, start_date=None, end_date=None
    ) -> List[Dict[str, Any]]:
        """输入证券及可选除权日起止日，返回每股或每份的权益记录副本。

        有覆盖接口时，双边日期查询须具备该证券的区间查询证据。
        旧版接口或省略日期边界时读取已有分区。缺查询证据或缺分区抛 LocalCoverageError。
        日期或折算比例无效时抛 ValueError，配股记录的持仓系数仅计免费份额变化。查询只读，按固定 manifest 缓存事实。
        """
        start = _timestamp(start_date).date() if start_date is not None else None
        end = _timestamp(end_date).date() if end_date is not None else None
        covered = getattr(self.local, "_corporate_actions_covered", None)
        if start is not None and end is not None and start > end:
            raise ValueError("开始日期不能晚于结束日期")
        if start is not None and end is not None and callable(covered):
            if not covered(code=security, start=str(start), end=str(end)):
                self._missing(
                    "corporate_actions",
                    security,
                    str(start),
                    str(end),
                    "MISSING_CORPORATE_ACTIONS_COVERAGE",
                )
        elif not self.local._manifest().partitions_for("corporate_actions"):
            self._missing(
                "corporate_actions",
                security,
                str(start or ""),
                str(end or ""),
                "MISSING_CORPORATE_ACTIONS",
            )
        if security not in self._actions_by_code:
            self._actions_by_code[security] = self._read_dividend_events(security)
        events = []
        for event in self._actions_by_code[security]:
            day = event["date"]
            if (start is not None and day < start) or (end is not None and day > end):
                continue
            bonus = event.get("share_bonus_ratio")
            transfer = event.get("share_transfer_ratio")
            if transfer is None:
                transfer = event.get("transfer_ratio")
            multiplier = event.get("scale_factor")
            if multiplier is not None and not 0 < float(multiplier) < math.inf:
                raise ValueError(f"{security} {day} 的权益后份额比例必须为有限正数")
            if (
                multiplier is None
                or event.get("rights_issue_ratio")
                or event.get("action_type") == "rights"
            ):
                # 旧配股记录的合计倍数可能含认购，持仓只应用免费变动。
                scale = 1.0 + float(bonus or 0) + float(transfer or 0)
            else:
                scale = float(multiplier)
            if not math.isfinite(scale) or scale <= 0:
                raise ValueError(f"{security} {day} 的权益后份额比例必须为有限正数")
            events.append(
                dict(
                    event,
                    per_base=1,
                    scale_factor=scale,
                    bonus_pre_tax=float(event.get("bonus_pre_tax") or 0),
                )
            )
        return events

    def _read_dividend_events(self, security: str) -> List[Dict[str, Any]]:
        """输入证券，返回固定版本内按生效日排序的权益事实；传播读取或日期解析异常。"""
        # 本地分区按 action_date 裁剪，而引擎按 ex_date 入账，两者可能跨年。
        frame = self.local.query(object_name="corporate_actions", codes=[security])
        events = []
        source_dates = ("announcement_date", "record_date", "payment_date")
        for row in frame.astype(object).where(frame.notna(), None).to_dict("records"):
            ex_date = row.get("ex_date")
            if not ex_date:
                # 旧分区仅以 action_date 保存除权日；带来源日期的新记录须有明确除权日。
                if any(row.get(field) for field in source_dates):
                    continue
                ex_date = row["action_date"]
            row["date"] = _timestamp(ex_date).date()
            for field in (*source_dates, "action_type", "source_name"):
                row.setdefault(field, None)
            events.append(row)
        if events:
            master = self.local.query(object_name="instrument_master", codes=[security])
            if not master.empty and pd.notna(master.iloc[0].get("security_type")):
                for event in events:
                    event["security_type"] = master.iloc[0]["security_type"]
        return sorted(events, key=lambda event: event["date"])

    def get_price(
        self,
        security: Union[str, List[str]],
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
        """输入证券、日期区间或条数、频率、字段、停牌、复权和表形参数，返回固定版本的单证券表、宽表或长表。

        count 不越过缺行，停牌仅按显式状态处理。前复权支持原生或已核验的派生因子；
        多证券结果只要使用过派生因子，来源属性即标记为派生。
        使用不晚于参考日的最近开市日，核验该开市日和行情窗口所需的日历覆盖。两个引擎参数用于接口兼容，本方法直接读取本地数据。
        参数非法抛 ValueError，缺行情、日历或因子覆盖抛 LocalCoverageError，不支持的频率或后复权抛 NotImplementedError。
        """
        from bullet_data.adjust import apply_adjustment, normalize_fq
        from bullet_data.coverage import expected_trade_minutes
        from bullet_data.provider import LocalCoverageError

        count = _count(count)
        if count is not None and start_date is not None:
            raise ValueError("不能同时指定 start_date 和 count")
        codes = [security] if isinstance(security, str) else list(dict.fromkeys(security))
        if not codes or any(not isinstance(item, str) or not item for item in codes):
            raise ValueError("请指定证券代码")
        if skip_paused and len(codes) != 1:
            raise ValueError("skip_paused=True 仅支持单证券")
        mode = normalize_fq(fq)
        if mode == "post":
            raise NotImplementedError("本地后复权尚未提供统一原点合同，请使用前复权或原始价")
        normalized = {
            "daily": "1d",
            "minute": "1m",
            "1d": "1d",
            "1m": "1m",
            "5m": "5m",
            "5min": "5m",
            "5minute": "5m",
        }.get(frequency)
        if normalized is None:
            raise NotImplementedError(f"本地数据暂不支持频率 {frequency}")
        requested = list(fields) if fields is not None else list(DEFAULT_FIELDS)
        if not requested or any(not isinstance(field, str) for field in requested):
            raise ValueError("请指定有效行情字段")
        calendar = self._calendar(start_date, end_date)
        if end_date is None:
            end_date = str(calendar.trade_date.max())
        end = _timestamp(end_date)
        if normalized in ("1m", "5m") and isinstance(end_date, str) and len(end_date) == 10:
            end = end.normalize() + pd.Timedelta(hours=23, minutes=59, seconds=59)
        start = (
            _timestamp(start_date)
            if start_date is not None
            else _timestamp(calendar.trade_date.min())
        )
        open_days = calendar.loc[calendar.is_open.astype(bool), "trade_date"].tolist()
        if count is not None and start_date is None and open_days:
            end_day_str = str(end.date())
            upto_end = [day for day in open_days if day <= end_day_str]
            if upto_end:
                bars_per_day = {"1d": 1, "5m": 48, "1m": 240}[normalized]
                base_days = math.ceil(count / bars_per_day) + 2
                needed_days = base_days * 4 + 20 if skip_paused else base_days + 1
                if needed_days < len(upto_end):
                    start = _timestamp(upto_end[-needed_days])
                    calendar = calendar.loc[calendar["trade_date"] >= str(start.date())].copy()
                    open_days = [day for day in open_days if day >= str(start.date())]
        if normalized == "1d":
            slots = open_days
            object_name, time_column = "price_bars_1d", "trade_date"
        elif normalized == "1m":
            slots, _ = expected_trade_minutes(calendar, start_dt=str(start), end_dt=str(end))
            object_name, time_column = "price_bars_1m", "trade_time"
        else:
            slots = _expected_trade_5m_slots(calendar, start, end)
            object_name, time_column = "price_bars_5m", "trade_time"
        needs_factors = bool(mode or "factor" in requested)
        resolve_factors = getattr(self.local, "resolve_adjustment_factors", None)
        adjustment_sources = set()
        frames = {}
        for code in codes:
            if not slots and count is None:
                frames[code] = pd.DataFrame(columns=requested, index=pd.DatetimeIndex([]))
                continue
            aggregated_from_1m = False
            aggregated_1m_slots: List[str] = []
            if normalized == "5m":
                try:
                    frame = self.local.query(
                        object_name="price_bars_5m",
                        codes=[code],
                        start=str(start),
                        end=str(end),
                    )
                except (KeyError, ValueError):
                    frame = pd.DataFrame()
                present_5m = (
                    set(frame[time_column].astype(str))
                    if frame is not None and not frame.empty and time_column in frame
                    else set()
                )
                missing_5m_slots = [slot for slot in slots if slot not in present_5m]
                if missing_5m_slots:
                    # 原生 price_bars_5m 缺失全部或局部时间槽时，尝试从完整的 price_bars_1m 精确聚合补齐（原生 5m 优先）
                    start_1m = (
                        pd.Timestamp(missing_5m_slots[0]) - pd.Timedelta(minutes=4)
                    ).strftime("%Y-%m-%d %H:%M:%S")
                    end_1m = missing_5m_slots[-1]
                    frame_1m = self.local.query(
                        object_name="price_bars_1m",
                        codes=[code],
                        start=start_1m,
                        end=end_1m,
                    )
                    agg_frame = _aggregate_1m_to_5m(frame_1m, missing_5m_slots)
                    if not agg_frame.empty:
                        aggregated_1m_slots = agg_frame[time_column].astype(str).tolist()
                        if frame is None or frame.empty or time_column not in frame:
                            frame = agg_frame
                            aggregated_from_1m = True
                        else:
                            frame = (
                                pd.concat([frame, agg_frame], ignore_index=True, sort=False)
                                .drop_duplicates(subset=[time_column], keep="first")
                                .sort_values(time_column, kind="stable")
                                .reset_index(drop=True)
                            )
            else:
                frame = self.local.query(
                    object_name=object_name,
                    codes=[code],
                    start=str(start.date()) if normalized == "1d" else str(start),
                    end=str(end.date()) if normalized == "1d" else str(end),
                )
            if time_column not in frame:
                self._missing(object_name, code, str(start), str(end), "MISSING_BARS")
            chosen = list(slots)
            if count is not None:
                chosen = []
                indexed = frame.set_index(time_column)
                for slot in reversed(slots):
                    if slot not in indexed.index:
                        self._missing(object_name, code, slot, slot, "MISSING_BAR")
                    row = indexed.loc[slot]
                    if skip_paused:
                        if (
                            "paused" not in row
                            or pd.isna(row["paused"])
                            or row["paused"] not in (0, 1, True, False)
                        ):
                            self._missing(object_name, code, slot, slot, "UNKNOWN_PAUSED_STATE")
                        if bool(row["paused"]):
                            continue
                    chosen.append(slot)
                    if len(chosen) == count:
                        break
                if len(chosen) < count:
                    self._missing(object_name, code, str(start), str(end), "INSUFFICIENT_COUNT")
                chosen.reverse()
            if chosen:
                if normalized == "5m":
                    if aggregated_from_1m:
                        first_1m = (pd.Timestamp(chosen[0]) - pd.Timedelta(minutes=4)).strftime(
                            "%Y-%m-%d %H:%M:%S"
                        )
                        report = self.local.preflight(
                            codes=[code],
                            start=first_1m,
                            end=chosen[-1],
                            frequency="1m",
                            require_adjustment=needs_factors and not callable(resolve_factors),
                        )
                        if not report.complete:
                            raise LocalCoverageError(report)
                    else:
                        present = set(frame[time_column].astype(str))
                        missing_slots = [slot for slot in chosen if slot not in present]
                        if missing_slots:
                            self._missing(
                                "price_bars_5m",
                                code,
                                missing_slots[0],
                                missing_slots[-1],
                                "MISSING_BAR",
                            )
                        if not aggregated_1m_slots:
                            try:
                                report = self.local.preflight(
                                    codes=[code],
                                    start=chosen[0],
                                    end=chosen[-1],
                                    frequency="5m",
                                    require_adjustment=needs_factors and not callable(resolve_factors),
                                )
                                if not report.complete:
                                    raise LocalCoverageError(report)
                            except (KeyError, ValueError, NotImplementedError):
                                # 兼容旧版 bullet_data.preflight 尚未注册 5m 频率，已校验全部时间槽覆盖
                                pass
                else:
                    report = self.local.preflight(
                        codes=[code],
                        start=chosen[0],
                        end=chosen[-1],
                        frequency=normalized,
                        require_adjustment=needs_factors and not callable(resolve_factors),
                    )
                    if not report.complete:
                        raise LocalCoverageError(report)
            frame = frame[frame[time_column].isin(chosen)].copy()
            if skip_paused or not fill_paused or "paused" in requested:
                if (
                    "paused" not in frame
                    or frame.paused.isna().any()
                    or not frame.paused.isin([0, 1, True, False]).all()
                ):
                    self._missing(object_name, code, str(start), str(end), "UNKNOWN_PAUSED_STATE")
                if skip_paused:
                    frame = frame[~frame.paused.astype(bool)]
                elif not fill_paused:
                    frame.loc[
                        frame.paused.astype(bool),
                        [field for field in DEFAULT_FIELDS + ["avg"] if field in frame],
                    ] = float("nan")
            if needs_factors:
                reference = pre_factor_ref_date if pre_factor_ref_date is not None else end.date()
                reference_day = _timestamp(reference).date()
                first_day, last_day = chosen[0][:10], chosen[-1][:10]
                ref_key = str(reference_day)
                ref_start = first_day
                if ref_key < first_day:
                    history = self.local.query(
                        object_name="trade_calendar", filters={"market": "XSHG"}, end=ref_key
                    )
                    if history.empty or not {"trade_date", "is_open"}.issubset(history.columns):
                        self._missing(
                            "adjustment_factor", code, ref_key, ref_key, "MISSING_REFERENCE_FACTOR"
                        )
                    prior_days = history.loc[history.is_open.isin([True, 1]), "trade_date"]
                    if not prior_days.empty:
                        ref_start = str(prior_days.max())
                    else:
                        ref_start = ref_key
                ref_calendar = self._calendar(ref_start, max(ref_key, last_day))
                ref_days = ref_calendar.loc[
                    ref_calendar.is_open.astype(bool) & (ref_calendar.trade_date <= ref_key),
                    "trade_date",
                ]
                if ref_days.empty:
                    self._missing(
                        "adjustment_factor", code, ref_key, ref_key, "MISSING_REFERENCE_FACTOR"
                    )
                ref_trade_day = str(ref_days.iloc[-1])
                # 单日前复权且参考日即当日、且未请求 factor 列时，复权比恒为 1.0，跳过全量派生复权开销
                if (
                    mode == "pre"
                    and "factor" not in requested
                    and chosen
                    and all(slot[:10] == ref_trade_day for slot in chosen)
                ):
                    adjustment_sources.add("identity_same_day")
                    factors = None
                elif callable(resolve_factors):
                    try:
                        factors, source = resolve_factors(
                            code=code,
                            start=first_day,
                            end=last_day,
                            reference_date=ref_trade_day,
                            allow_derived=True,
                        )
                    except ValueError as exc:
                        self._missing(
                            "adjustment_factor",
                            code,
                            min(first_day, ref_trade_day),
                            max(last_day, ref_trade_day),
                            f"MISSING_ADJUSTMENT_FACTOR:{exc}",
                        )
                else:
                    factors = self.local.query(
                        object_name="adjustment_factor", codes=[code],
                        end=str(max(reference_day, end.date())),
                    )
                    source = "adjustment_factor"
                if factors is not None:
                    if factors.empty or not {"trade_date", "factor"}.issubset(factors.columns):
                        self._missing(
                            "adjustment_factor", code, first_day, last_day, "MISSING_ADJUSTMENT_FACTOR"
                        )
                    factors = factors.assign(
                        trade_date=factors.trade_date.astype(str).str[:10],
                        factor=pd.to_numeric(factors.factor, errors="coerce"),
                    ).drop_duplicates(subset=["trade_date"], keep="last")
                    if not (factors.factor.gt(0) & factors.factor.map(math.isfinite)).all():
                        self._missing(
                            "adjustment_factor", code, first_day, last_day, "INVALID_ADJUSTMENT_FACTOR"
                        )
                    mapping = factors.set_index("trade_date").factor
                    if ref_trade_day not in mapping.index:
                        self._missing(
                            "adjustment_factor", code, ref_key, ref_key, "MISSING_REFERENCE_FACTOR"
                        )
                    if any(slot[:10] not in mapping.index for slot in chosen):
                        self._missing(
                            "adjustment_factor", code, first_day, last_day, "MISSING_ADJUSTMENT_FACTOR"
                        )
                    adjustment_sources.add(source)
                    if mode:
                        frame = apply_adjustment(
                            frame,
                            factors,
                            fq=mode,
                            pre_factor_ref_date=ref_trade_day,
                            date_column=time_column,
                        )
                    if "factor" in requested:
                        frame["factor"] = frame[time_column].astype(str).str[:10].map(mapping) / float(
                        mapping.loc[ref_trade_day]
                    )
            missing = set(requested) - set(frame.columns)
            empty_fields = (
                {name for name in requested if name in frame.columns and frame[name].isna().any()}
                if not frame.empty and fill_paused
                else set()
            )
            if missing or empty_fields:
                missing |= empty_fields  # 列存在但值缺失也写明字段名，便于用户补齐对应来源
                self._missing(
                    object_name,
                    code,
                    str(start),
                    str(end),
                    "MISSING_FIELD:" + ",".join(sorted(missing)),
                )
            frame.index = pd.DatetimeIndex(pd.to_datetime(frame[time_column]), name=None)
            frames[code] = frame[requested].sort_index()
        if len(codes) == 1:
            result = frames[codes[0]]
        elif panel:
            result = pd.concat(
                [
                    pd.concat([frames[code][field].rename(code) for code in codes], axis=1)
                    for field in requested
                ],
                axis=1,
                keys=requested,
            )
            result.columns.names = ["field", "code"]
        else:
            result = (
                pd.concat(
                    [
                        frame.rename_axis("time").reset_index().assign(code=code)
                        for code, frame in frames.items()
                    ],
                    ignore_index=True,
                )[["time", "code"] + requested]
                .sort_values(["time", "code"])
                .reset_index(drop=True)
            )
        result.attrs["data_source"] = {"type": self.name, "manifest_id": self.manifest_id}
        if adjustment_sources:
            result.attrs["adjustment_source"] = (
                "derived:corporate_actions"
                if "derived:corporate_actions" in adjustment_sources
                else "adjustment_factor"
            )
        return result

    def _query_local_table(
        self,
        method_name: str,
        object_name: str,
        *,
        method_kwargs: Dict[str, Any],
        query_kwargs: Dict[str, Any],
    ) -> pd.DataFrame:
        """优先调用 bullet-data 专用方法，缺失时回退至 local.query。

        Args:
            method_name: LocalDataProvider 上的专用查询方法名。
            object_name: canonical Parquet 对象名。
            method_kwargs: 专用方法关键字参数。
            query_kwargs: local.query 关键字参数。

        Returns:
            pd.DataFrame: 查询结果表副本（缺失分区时返回空表）。
        """
        fn = getattr(self.local, method_name, None)
        if callable(fn):
            result = fn(**method_kwargs)
            return result.copy() if isinstance(result, pd.DataFrame) else pd.DataFrame()
        try:
            result = self.local.query(object_name=object_name, **query_kwargs)
            return result.copy() if isinstance(result, pd.DataFrame) else pd.DataFrame()
        except (KeyError, ValueError):
            return pd.DataFrame()

    def get_ticks(
        self,
        security: str,
        end_dt: Optional[Union[str, datetime]] = None,
        start_dt: Optional[Union[str, datetime]] = None,
        count: Optional[int] = None,
        fields: Optional[List[str]] = None,
        skip: bool = True,
        df: bool = True,
    ) -> Any:
        """查询本地 canonical ticks 数据。

        Args:
            security: 单只证券代码。
            end_dt: 结束时间（含），可选。
            start_dt: 开始时间（含），可选。
            count: 可选条数上限（从末尾截取）。
            fields: 可选字段白名单。
            skip: 兼容聚宽接口参数（跳过空量成交，默认保留原始快照）。
            df: 为 True 返回 DataFrame，为 False 返回 numpy recarray。

        Returns:
            pd.DataFrame 或 numpy.recarray: 按时间升序排列的 tick 数据。

        Raises:
            ValueError: 参数非法时抛出。
            LocalCoverageError: 请求的字段不存在时抛出。
        """
        _ = skip
        codes = _normalize_codes(security)
        if len(codes) != 1:
            raise ValueError("get_ticks 仅支持单只证券")
        code = codes[0]
        count = _count(count)
        if count is not None and start_dt is not None:
            raise ValueError("不能同时指定 start_dt 和 count")

        start_ts = _timestamp(start_dt) if start_dt is not None else None
        end_ts = _timestamp(end_dt) if end_dt is not None else None
        if start_ts is not None and end_ts is not None and start_ts > end_ts:
            raise ValueError("start_dt 不能晚于 end_dt")
        start_str = start_ts.strftime("%Y-%m-%d %H:%M:%S") if start_ts is not None else None
        end_str = end_ts.strftime("%Y-%m-%d %H:%M:%S") if end_ts is not None else None

        if start_str is not None and end_str is not None:
            frame = self._query_local_table(
                "get_ticks",
                "ticks",
                method_kwargs={"codes": [code], "start": start_str, "end": end_str, "fields": None},
                query_kwargs={"codes": [code], "start": start_str, "end": end_str},
            )
        else:
            try:
                raw = self.local.query(
                    object_name="ticks", codes=[code], start=start_str, end=end_str
                )
                frame = raw.copy() if isinstance(raw, pd.DataFrame) else pd.DataFrame()
            except (KeyError, ValueError):
                frame = pd.DataFrame()
        if frame.empty:
            out = pd.DataFrame(columns=list(fields) if fields else [])
            return out if df else out.to_records(index=False)

        if "canonical_code" in frame.columns:
            frame = frame[frame["canonical_code"] == code].copy()

        # 统一解析时间戳用于过滤与排序，同时确保存在 float64 time 列以兼容 TickDayStream
        dt_series: Optional[pd.Series] = None
        if "trade_time" in frame.columns:
            dt_series = _parse_datetime_series(frame["trade_time"])
        elif "dt" in frame.columns:
            dt_series = _parse_datetime_series(frame["dt"])
        elif "datetime" in frame.columns:
            dt_series = _parse_datetime_series(frame["datetime"])
        elif "time" in frame.columns:
            if pd.api.types.is_numeric_dtype(frame["time"]):
                from ..tick_replay import tick_times_to_datetimes

                dt_series = pd.Series(
                    tick_times_to_datetimes(frame["time"].to_numpy(dtype="float64")),
                    index=frame.index,
                )
            else:
                dt_series = _parse_datetime_series(frame["time"])

        if dt_series is not None:
            if getattr(dt_series.dt, "tz", None) is not None:
                dt_series = dt_series.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)
            frame["_dt"] = dt_series
            if start_ts is not None:
                frame = frame[frame["_dt"] >= start_ts]
            if end_ts is not None:
                frame = frame[frame["_dt"] <= end_ts]
            frame = frame.sort_values("_dt", kind="mergesort")
            if "time" not in frame.columns or not pd.api.types.is_numeric_dtype(frame["time"]):
                frame["time"] = frame["_dt"].map(_datetime_to_tick_float)
            frame = frame.drop(columns=["_dt"])

        if count is not None and not frame.empty:
            frame = frame.tail(count)

        if fields is not None:
            missing = set(fields) - set(frame.columns)
            if missing:
                self._missing(
                    "ticks",
                    code,
                    str(start_str or ""),
                    str(end_str or ""),
                    "MISSING_FIELD:" + ",".join(sorted(missing)),
                )
            frame = frame[list(fields)]

        frame = frame.reset_index(drop=True)
        frame.attrs["data_source"] = {"type": self.name, "manifest_id": self.manifest_id}
        return frame if df else frame.to_records(index=False)

    def get_current_tick(
        self,
        security: str,
        dt: Optional[Union[str, datetime]] = None,
        df: bool = False,
    ) -> Optional[Any]:
        """离线读取 ticks 表截至指定时刻的最新一笔快照。

        回测 tick 模式下由引擎回放缓冲接管，本方法用于离线/非 tick 模式只读查询。

        Args:
            security: 标的代码。
            dt: 可选截止时刻，缺省取全表最新一条。
            df: True 返回单行 DataFrame，False 返回字典或 None。

        Returns:
            Optional[Any]: 最新 tick 字典、DataFrame 或 None。
        """
        frame = self.get_ticks(security=security, end_dt=dt, count=1, df=True)
        if frame is None or frame.empty:
            return pd.DataFrame() if df else None
        if df:
            return frame.tail(1).reset_index(drop=True)
        rec = frame.iloc[-1].to_dict()
        rec.setdefault("code", security)
        if "current" in rec and "last_price" not in rec:
            rec["last_price"] = float(rec["current"])
        return rec

    def get_call_auction(
        self,
        security: Union[str, List[str]],
        start_date: Optional[Union[str, datetime]] = None,
        end_date: Optional[Union[str, datetime]] = None,
        fields: Optional[List[str]] = None,
    ) -> pd.DataFrame:
        """查询本地早盘集合竞价数据（call_auction 表）。

        Args:
            security: 单只或多只证券代码。
            start_date: 可选开始日期（含）。
            end_date: 可选结束日期（含）。
            fields: 可选返回字段列表。

        Returns:
            pd.DataFrame: 按 (trade_date, canonical_code) 排序的集合竞价数据表。

        Raises:
            ValueError: 日期范围非法时抛出。
            LocalCoverageError: 指定字段缺失时抛出。
        """
        codes = _normalize_codes(security)
        start_str = str(_timestamp(start_date).date()) if start_date is not None else None
        end_str = str(_timestamp(end_date).date()) if end_date is not None else None
        if start_str and end_str and start_str > end_str:
            raise ValueError("开始日期不能晚于结束日期")

        frame = self._query_local_table(
            "get_call_auction",
            "call_auction",
            method_kwargs={"codes": codes, "start": start_str, "end": end_str},
            query_kwargs={"codes": codes, "start": start_str, "end": end_str},
        )
        if frame.empty:
            return pd.DataFrame(columns=list(fields) if fields else [])

        if "canonical_code" in frame.columns:
            frame = frame[frame["canonical_code"].isin(codes)].copy()
        if "trade_date" in frame.columns:
            td = frame["trade_date"].astype(str).str[:10]
            if start_str is not None:
                frame = frame[td >= start_str]
                td = frame["trade_date"].astype(str).str[:10]
            if end_str is not None:
                frame = frame[td <= end_str]
        sort_cols = [c for c in ("trade_date", "trade_time", "canonical_code") if c in frame.columns]
        if sort_cols:
            frame = frame.sort_values(sort_cols, kind="mergesort")

        if fields is not None:
            missing = set(fields) - set(frame.columns)
            if missing:
                self._missing(
                    "call_auction",
                    ",".join(codes),
                    str(start_str or ""),
                    str(end_str or ""),
                    "MISSING_FIELD:" + ",".join(sorted(missing)),
                )
            frame = frame[list(fields)]

        frame = frame.reset_index(drop=True)
        frame.attrs["data_source"] = {"type": self.name, "manifest_id": self.manifest_id}
        return frame

    def get_extras(
        self,
        info: str,
        security_list: Union[str, List[str]],
        start_date: Optional[Union[str, datetime]] = None,
        end_date: Optional[Union[str, datetime]] = None,
        df: bool = True,
        count: Optional[int] = None,
    ) -> Any:
        """从 security_status_history 查询 ST、名称及停牌历史状态（聚宽风格）。

        Args:
            info: 扩展字段名，支持 'is_st'、'display_name'、'is_suspended'。
            security_list: 单只或多只证券代码。
            start_date: 可选开始日期（含）。
            end_date: 可选结束日期（含）。
            df: True 返回日期×代码宽表，False 返回 {code: ndarray} 字典。
            count: 可选返回末尾条数（不可与 start_date 同时指定）。

        Returns:
            pd.DataFrame 或 Dict[str, Any]: 聚宽风格扩展状态数据。

        Raises:
            NotImplementedError: info 不在支持列表内时抛出。
            ValueError: 参数冲突或非法时抛出。
            LocalCoverageError: security_status_history 缺失或目标列缺失时抛出。
        """
        if info not in _SUPPORTED_EXTRAS:
            raise NotImplementedError(f"本地数据暂不支持 get_extras(info={info!r})")
        codes = _normalize_codes(security_list)
        count = _count(count)
        if count is not None and start_date is not None:
            raise ValueError("不能同时指定 start_date 和 count")

        start_str = str(_timestamp(start_date).date()) if start_date is not None else None
        end_str = str(_timestamp(end_date).date()) if end_date is not None else None
        if start_str and end_str and start_str > end_str:
            raise ValueError("开始日期不能晚于结束日期")

        frame = self._query_local_table(
            "get_security_status",
            "security_status_history",
            method_kwargs={"codes": codes, "start": start_str, "end": end_str},
            query_kwargs={"codes": codes, "start": start_str, "end": end_str},
        )
        if frame.empty or not {"canonical_code", "trade_date", info}.issubset(frame.columns):
            self._missing(
                "security_status_history",
                ",".join(codes),
                str(start_str or ""),
                str(end_str or ""),
                "MISSING_SECURITY_STATUS",
            )

        frame = frame[frame["canonical_code"].isin(codes)].copy()
        frame["_day"] = frame["trade_date"].astype(str).str[:10]
        if start_str is not None:
            frame = frame[frame["_day"] >= start_str]
        if end_str is not None:
            frame = frame[frame["_day"] <= end_str]
        if frame.empty:
            self._missing(
                "security_status_history",
                ",".join(codes),
                str(start_str or ""),
                str(end_str or ""),
                "MISSING_SECURITY_STATUS",
            )

        pivoted = (
            frame.drop_duplicates(subset=["_day", "canonical_code"], keep="last")
            .pivot(index="_day", columns="canonical_code", values=info)
            .sort_index()
        )
        pivoted = pivoted.reindex(columns=codes)
        if count is not None:
            pivoted = pivoted.tail(count)
        pivoted.index = pd.DatetimeIndex(pd.to_datetime(pivoted.index), name=None)
        pivoted.columns.name = None
        if info in ("is_st", "is_suspended"):
            for col in pivoted.columns:
                if not pivoted[col].isna().any():
                    pivoted[col] = pivoted[col].astype(bool)
        pivoted.attrs["data_source"] = {"type": self.name, "manifest_id": self.manifest_id}
        if not df:
            return {code: pivoted[code].to_numpy() for code in codes}
        return pivoted

    def get_valuation(
        self,
        security_list: Union[str, List[str]],
        date: Optional[Union[str, datetime]] = None,
        start_date: Optional[Union[str, datetime]] = None,
        end_date: Optional[Union[str, datetime]] = None,
        fields: Optional[List[str]] = None,
    ) -> pd.DataFrame:
        """查询本地日频估值数据（daily_valuation 表）。

        Args:
            security_list: 单只或多只证券代码。
            date: 可选单日查询简写（与 start_date/end_date 互斥或优先级最高）。
            start_date: 可选区间开始日期（含）。
            end_date: 可选区间结束日期（含）。
            fields: 可选估值字段列表。

        Returns:
            pd.DataFrame: 包含 canonical_code、trade_date 及估值字段的结果表。

        Raises:
            ValueError: 日期参数冲突或起止顺序非法时抛出。
            LocalCoverageError: 请求的字段不存在时抛出。
        """
        codes = _normalize_codes(security_list)
        if date is not None and (start_date is not None or end_date is not None):
            raise ValueError("不能同时指定 date 与 start_date/end_date")
        if date is not None:
            start_date = end_date = date
        start_str = str(_timestamp(start_date).date()) if start_date is not None else None
        end_str = str(_timestamp(end_date).date()) if end_date is not None else None
        if start_str and end_str and start_str > end_str:
            raise ValueError("开始日期不能晚于结束日期")

        frame = self._query_local_table(
            "get_valuation",
            "daily_valuation",
            method_kwargs={"codes": codes, "start": start_str, "end": end_str},
            query_kwargs={"codes": codes, "start": start_str, "end": end_str},
        )
        if frame.empty:
            base_cols = ["canonical_code", "trade_date"]
            cols = base_cols + [f for f in (fields or []) if f not in base_cols]
            return pd.DataFrame(columns=cols if fields else [])

        if "canonical_code" in frame.columns:
            frame = frame[frame["canonical_code"].isin(codes)].copy()
        if "trade_date" in frame.columns:
            td = frame["trade_date"].astype(str).str[:10]
            if start_str is not None:
                frame = frame[td >= start_str]
                td = frame["trade_date"].astype(str).str[:10]
            if end_str is not None:
                frame = frame[td <= end_str]
        sort_cols = [c for c in ("trade_date", "canonical_code") if c in frame.columns]
        if sort_cols:
            frame = frame.sort_values(sort_cols, kind="mergesort")

        if fields is not None:
            missing = set(fields) - set(frame.columns)
            if missing:
                self._missing(
                    "daily_valuation",
                    ",".join(codes),
                    str(start_str or ""),
                    str(end_str or ""),
                    "MISSING_FIELD:" + ",".join(sorted(missing)),
                )
            selected: List[str] = []
            for key_col in ("canonical_code", "trade_date"):
                if key_col in frame.columns and key_col not in selected:
                    selected.append(key_col)
            for col in fields:
                if col not in selected:
                    selected.append(col)
            frame = frame[selected]

        frame = frame.reset_index(drop=True)
        frame.attrs["data_source"] = {"type": self.name, "manifest_id": self.manifest_id}
        return frame

    def get_fundamentals_pit(
        self,
        security_list: Union[str, List[str]],
        as_of: Optional[Union[str, datetime]] = None,
        fields: Optional[List[str]] = None,
        latest_only: bool = True,
    ) -> pd.DataFrame:
        """按公告日严格执行 Point-in-Time 财务查询（financial_pit 表）。

        强制过滤 pub_date <= as_of（以及若存在 asof_date 则 asof_date <= as_of），
        绝不泄露观察时点之后才披露的财报数据。

        Args:
            security_list: 单只或多只证券代码。
            as_of: 观察截点日期。
            fields: 可选财务字段列表。
            latest_only: True 时每只标的仅保留最新一份已披露财报。

        Returns:
            pd.DataFrame: PIT 财务数据表；观察日之前尚无已披露记录时返回空表。

        Raises:
            LocalCoverageError: 指定字段缺失时抛出。
        """
        codes = _normalize_codes(security_list)
        as_of_str = str(_timestamp(as_of).date()) if as_of is not None else None

        if as_of_str is not None:
            frame = self._query_local_table(
                "get_financial_pit",
                "financial_pit",
                method_kwargs={"codes": codes, "as_of": as_of_str, "latest_only": latest_only},
                query_kwargs={"codes": codes},
            )
        else:
            try:
                raw = self.local.query(object_name="financial_pit", codes=codes)
                frame = raw.copy() if isinstance(raw, pd.DataFrame) else pd.DataFrame()
            except (KeyError, ValueError):
                frame = pd.DataFrame()
        if frame.empty:
            return pd.DataFrame(columns=list(fields) if fields else [])

        if "canonical_code" in frame.columns:
            frame = frame[frame["canonical_code"].isin(codes)].copy()

        # 二次 PIT 防线：无论底层是否已过滤，严格校验 pub_date / asof_date <= as_of
        if as_of_str is not None:
            if "pub_date" in frame.columns:
                pub = frame["pub_date"].astype(str).str[:10]
                frame = frame[frame["pub_date"].notna() & (pub <= as_of_str)]
            if "asof_date" in frame.columns:
                asof_col = frame["asof_date"].astype(str).str[:10]
                frame = frame[frame["asof_date"].isna() | (asof_col <= as_of_str)]

        sort_cols = [c for c in ("canonical_code", "stat_date", "pub_date") if c in frame.columns]
        if sort_cols:
            frame = frame.sort_values(sort_cols, kind="mergesort")
        if latest_only and not frame.empty and "canonical_code" in frame.columns:
            frame = frame.groupby("canonical_code", as_index=False, sort=True).tail(1)

        if fields is not None:
            missing = set(fields) - set(frame.columns)
            if missing:
                self._missing(
                    "financial_pit",
                    ",".join(codes),
                    str(as_of_str or ""),
                    str(as_of_str or ""),
                    "MISSING_FIELD:" + ",".join(sorted(missing)),
                )
            selected: List[str] = []
            for key_col in ("canonical_code", "stat_date", "pub_date"):
                if key_col in frame.columns and key_col not in selected:
                    selected.append(key_col)
            for col in fields:
                if col not in selected:
                    selected.append(col)
            frame = frame[selected]

        frame = frame.reset_index(drop=True)
        frame.attrs["data_source"] = {"type": self.name, "manifest_id": self.manifest_id}
        return frame

    def get_industry_history(
        self,
        security_list: Union[str, List[str]],
        date: Optional[Union[str, datetime]] = None,
        scheme: str = "sw_l1",
    ) -> pd.DataFrame:
        """按历史生效日查询行业分类（industry_classification 表）。

        Args:
            security_list: 单只或多只证券代码。
            date: 观察日期，仅返回 effective_date <= date 的最新生效记录。
            scheme: 行业分类标准，默认 'sw_l1'。

        Returns:
            pd.DataFrame: 按 canonical_code 排序的历史行业分类表。
        """
        codes = _normalize_codes(security_list)
        as_of_str = str(_timestamp(date).date()) if date is not None else None

        frame = self._query_local_table(
            "get_industry",
            "industry_classification",
            method_kwargs={"codes": codes, "as_of": as_of_str, "scheme": scheme},
            query_kwargs={"codes": codes},
        )
        if frame.empty:
            return pd.DataFrame()

        if "canonical_code" in frame.columns:
            frame = frame[frame["canonical_code"].isin(codes)].copy()
        if scheme and "scheme" in frame.columns:
            accepted_schemes = (
                {str(scheme), "sw_l1_l2"} if str(scheme) in ("sw_l1", "sw_l2") else {str(scheme)}
            )
            frame = frame[frame["scheme"].astype(str).isin(accepted_schemes)]
        if as_of_str is not None and "effective_date" in frame.columns:
            eff = frame["effective_date"].astype(str).str[:10]
            frame = frame[frame["effective_date"].notna() & (eff <= as_of_str)]

        sort_cols = [c for c in ("canonical_code", "effective_date") if c in frame.columns]
        if sort_cols:
            frame = frame.sort_values(sort_cols, kind="mergesort")
        if not frame.empty and "canonical_code" in frame.columns:
            frame = frame.groupby("canonical_code", as_index=False, sort=True).tail(1)

        frame = frame.reset_index(drop=True)
        frame.attrs["data_source"] = {"type": self.name, "manifest_id": self.manifest_id}
        return frame

    def get_industry(
        self,
        security: Union[str, List[str]],
        date: Optional[Union[str, datetime]] = None,
        scheme: str = "sw_l1",
    ) -> Dict[str, Any]:
        """兼容聚宽风格的行业查询接口，基于 get_industry_history 返回嵌套字典。

        Args:
            security: 单只或多只证券代码。
            date: 观察日期。
            scheme: 行业分类体系，默认 'sw_l1'。

        Returns:
            Dict[str, Any]: {code: {scheme: {'industry_code': ..., 'industry_name': ...}}} 字典。
        """
        frame = self.get_industry_history(security, date=date, scheme=scheme)
        output: Dict[str, Any] = {}
        if frame.empty:
            return output
        for row in frame.to_dict("records"):
            code = row.get("canonical_code")
            if not code:
                continue
            scheme_name = str(row.get("scheme") or scheme)
            entry = {
                "industry_code": row.get("level1_code"),
                "industry_name": row.get("level1_name"),
            }
            if row.get("level2_code") is not None:
                entry["level2_code"] = row.get("level2_code")
                entry["level2_name"] = row.get("level2_name")
            output.setdefault(code, {})[scheme_name] = entry
        return output

    def get_index_weights(
        self,
        index_symbol: str,
        date: Optional[Union[str, datetime]] = None,
    ) -> pd.DataFrame:
        """查询本地指数成分股权重（index_weights 表）。

        Args:
            index_symbol: 指数代码（如 '000300.XSHG'）。
            date: 观察日期，取不晚于该日期的最近一期权重快照；缺省取最新一期。

        Returns:
            pd.DataFrame: 以 canonical_code 为索引、包含 date 与 weight 列的权重表。

        Raises:
            LocalCoverageError: 缺少 index_weights 数据或观察日之前无有效权重时抛出。
        """
        date_str = str(_timestamp(date).date()) if date is not None else None
        frame = self._query_local_table(
            "get_index_weights",
            "index_weights",
            method_kwargs={"index_code": index_symbol, "as_of": date_str},
            query_kwargs={"filters": {"index_code": index_symbol}},
        )
        if frame.empty or not {"canonical_code", "weight"}.issubset(frame.columns):
            self._missing(
                "index_weights",
                index_symbol,
                str(date_str or ""),
                str(date_str or ""),
                "MISSING_INDEX_WEIGHTS",
            )

        date_col = (
            "trade_date"
            if "trade_date" in frame.columns
            else ("effective_date" if "effective_date" in frame.columns else None)
        )
        if date_col is not None:
            frame = frame.copy()
            frame["_day"] = frame[date_col].astype(str).str[:10]
            if date_str is not None:
                frame = frame[frame["_day"] <= date_str]
            if frame.empty:
                self._missing(
                    "index_weights",
                    index_symbol,
                    str(date_str or ""),
                    str(date_str or ""),
                    "MISSING_INDEX_WEIGHTS",
                )
            latest_day = frame["_day"].max()
            frame = frame[frame["_day"] == latest_day].copy()
            frame["date"] = latest_day
            frame = frame.drop(columns=["_day"])

        frame = frame.drop_duplicates(subset=["canonical_code"], keep="last")
        keep_cols = [c for c in ("date", "weight", "display_name") if c in frame.columns]
        result = frame.set_index("canonical_code")[keep_cols].sort_index()
        result.attrs["data_source"] = {"type": self.name, "manifest_id": self.manifest_id}
        return result

    def get_macro_series(
        self,
        series_ids: Union[str, List[str]],
        as_of: Optional[Union[str, datetime]] = None,
        start_date: Optional[Union[str, datetime]] = None,
        end_date: Optional[Union[str, datetime]] = None,
    ) -> pd.DataFrame:
        """按发布日执行 Point-in-Time 宏观序列查询（macro_series 表）。

        强制按 pub_date <= as_of 过滤，防止在通胀/宏观策略中引入数据发布前泄露。

        Args:
            series_ids: 单条或多条宏观序列 ID（如 'CN_CPI_YOY'）。
            as_of: 观察截点日期，仅返回 pub_date <= as_of 的观测值。
            start_date: 可选统计期下界（period_date >= start_date）。
            end_date: 可选统计期上界（period_date <= end_date）。

        Returns:
            pd.DataFrame: 按 (series_id, period_date, pub_date) 排序的宏观序列数据表。

        Raises:
            ValueError: series_ids 为空或起止日期非法时抛出。
        """
        ids = _normalize_codes(series_ids)
        as_of_str = str(_timestamp(as_of).date()) if as_of is not None else None
        start_str = str(_timestamp(start_date).date()) if start_date is not None else None
        end_str = str(_timestamp(end_date).date()) if end_date is not None else None
        if start_str and end_str and start_str > end_str:
            raise ValueError("开始日期不能晚于结束日期")

        frame = self._query_local_table(
            "get_macro_series",
            "macro_series",
            method_kwargs={
                "series_ids": ids,
                "as_of": as_of_str,
                "start": start_str,
                "end": end_str,
            },
            query_kwargs={},
        )
        if frame.empty:
            return pd.DataFrame()

        if "series_id" in frame.columns:
            frame = frame[frame["series_id"].isin(ids)].copy()
        if as_of_str is not None and "pub_date" in frame.columns:
            pub = frame["pub_date"].astype(str).str[:10]
            frame = frame[frame["pub_date"].notna() & (pub <= as_of_str)]
        if "period_date" in frame.columns:
            pd_col = frame["period_date"].astype(str).str[:10]
            if start_str is not None:
                frame = frame[pd_col >= start_str]
                pd_col = frame["period_date"].astype(str).str[:10]
            if end_str is not None:
                frame = frame[pd_col <= end_str]

        sort_cols = [c for c in ("series_id", "period_date", "pub_date") if c in frame.columns]
        if sort_cols:
            frame = frame.sort_values(sort_cols, kind="mergesort")
        frame = frame.reset_index(drop=True)
        frame.attrs["data_source"] = {"type": self.name, "manifest_id": self.manifest_id}
        return frame
