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
        normalized = {"daily": "1d", "minute": "1m", "1d": "1d", "1m": "1m"}.get(frequency)
        if normalized is None:
            raise NotImplementedError(f"本地数据暂不支持频率 {frequency}")
        requested = list(fields) if fields is not None else list(DEFAULT_FIELDS)
        if not requested or any(not isinstance(field, str) for field in requested):
            raise ValueError("请指定有效行情字段")
        calendar = self._calendar(start_date, end_date)
        if end_date is None:
            end_date = str(calendar.trade_date.max())
        end = _timestamp(end_date)
        if normalized == "1m" and isinstance(end_date, str) and len(end_date) == 10:
            end = end.normalize() + pd.Timedelta(hours=23, minutes=59, seconds=59)
        start = (
            _timestamp(start_date)
            if start_date is not None
            else _timestamp(calendar.trade_date.min())
        )
        open_days = calendar.loc[calendar.is_open.astype(bool), "trade_date"].tolist()
        if normalized == "1d":
            slots = open_days
            object_name, time_column = "price_bars_1d", "trade_date"
        else:
            slots, _ = expected_trade_minutes(calendar, start_dt=str(start), end_dt=str(end))
            object_name, time_column = "price_bars_1m", "trade_time"
        needs_factors = bool(mode or "factor" in requested)
        resolve_factors = getattr(self.local, "resolve_adjustment_factors", None)
        adjustment_sources = set()
        frames = {}
        for code in codes:
            if not slots and count is None:
                frames[code] = pd.DataFrame(columns=requested, index=pd.DatetimeIndex([]))
                continue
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
                if callable(resolve_factors):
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
