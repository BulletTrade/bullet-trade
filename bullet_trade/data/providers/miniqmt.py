from __future__ import annotations

import logging
import math
import os
from datetime import date as Date
from datetime import datetime
from typing import Any, Dict, List, Optional, Union

import pandas as pd

from ..backtest_session import get_current_backtest_data_session
from ..cache import CacheManager
from ..adjustment_cache import AdjustmentCache
from .base import DataProvider

logger = logging.getLogger(__name__)


class MiniQMTProvider(DataProvider):
    """
    基于 xtquant.xtdata 的本地 QMT 数据提供者。
    依赖安装 miniQMT/xtquant 客户端，并能够访问本地行情数据目录。
    """

    name: str = "miniqmt"
    requires_live_data: bool = True
    _SUFFIX_TO_QMT: Dict[str, str] = {
        "SZ": "SZ",
        "XSHE": "SZ",
        "SH": "SH",
        "XSHG": "SH",
    }
    _QMT_TO_JQ: Dict[str, str] = {
        "SZ": "XSHE",
        "SH": "XSHG",
    }

    def __init__(self, config: Optional[Dict[str, Any]] = None) -> None:
        self.config = config or {}
        self._adjustment_cache = AdjustmentCache()
        self.data_dir = self.config.get("data_dir") or os.getenv("QMT_DATA_PATH")
        if self.data_dir:
            self.config["data_dir"] = self.data_dir
        cache_dir_set = "cache_dir" in self.config
        cache_dir = self.config.get("cache_dir")
        self.market = (self.config.get("market") or os.getenv("MINIQMT_MARKET") or "SH").upper()
        self.mode = (self.config.get("mode") or "backtest").lower()
        if self.mode not in {"backtest", "live"}:
            self.mode = "backtest"
        auto_download = self.config.get("auto_download")
        if auto_download is None:
            env_auto_str = os.getenv("MINIQMT_AUTO_DOWNLOAD")
            if env_auto_str is not None:
                auto_download = env_auto_str.lower() in ("1", "true", "yes", "on")
        if auto_download is None:
            auto_download = True
        self.auto_download = bool(auto_download)
        self.config["auto_download"] = self.auto_download
        index_weight_auto_download = self.config.get("index_weight_auto_download")
        if index_weight_auto_download is None:
            env_index_weight_auto_download = os.getenv("MINIQMT_INDEX_WEIGHT_AUTO_DOWNLOAD")
            if env_index_weight_auto_download is not None:
                index_weight_auto_download = env_index_weight_auto_download.lower() in (
                    "1",
                    "true",
                    "yes",
                    "on",
                )
        if index_weight_auto_download is None:
            index_weight_auto_download = self.auto_download
        # Keep the historical default: auto_download=True also refreshes index
        # weights. Slow MiniQMT nodes can opt out with
        # MINIQMT_INDEX_WEIGHT_AUTO_DOWNLOAD=0 after a separate prewarm.
        self.index_weight_auto_download = bool(index_weight_auto_download)
        self.config["index_weight_auto_download"] = self.index_weight_auto_download
        try:
            self.max_live_age_seconds = float(
                self.config.get("max_live_age_seconds")
                or os.getenv("MINIQMT_LIVE_MAX_AGE_SECONDS")
                or 5.0
            )
        except (TypeError, ValueError) as exc:
            raise ValueError("MINIQMT_LIVE_MAX_AGE_SECONDS_INVALID") from exc
        if not math.isfinite(self.max_live_age_seconds) or self.max_live_age_seconds <= 0:
            raise ValueError("MINIQMT_LIVE_MAX_AGE_SECONDS_INVALID")
        self._cache = CacheManager(
            provider_name=self.name,
            cache_dir=cache_dir,
            fallback_to_env=not cache_dir_set,
        )
        self._tick_callback = None

    # ------------------------ 工具函数 ------------------------
    @staticmethod
    def _ensure_xtdata():
        try:
            from xtquant import xtdata  # type: ignore

            return xtdata
        except ImportError as exc:  # pragma: no cover - 仅在缺少依赖时触发
            raise ImportError(
                "miniQMT 数据源依赖 xtquant，请安装官方 SDK（pip install xtquant）或 bullet-trade[qmt]"
            ) from exc

    @classmethod
    def _normalize_security_code(cls, security: str) -> str:
        if not security:
            return security
        sec = security.strip()
        if not sec:
            return sec
        if "." not in sec:
            return sec.upper()
        code, suffix = sec.split(".", 1)
        mapped = cls._SUFFIX_TO_QMT.get(suffix.upper(), suffix.upper())
        return f"{code.upper()}.{mapped}"

    @classmethod
    def _format_like_template(cls, normalized: str, template: str) -> str:
        if not normalized or "." not in normalized or not template or "." not in template:
            return normalized
        code = normalized.split(".", 1)[0]
        qmt_suffix = normalized.split(".", 1)[1].upper()
        tpl_suffix = template.strip().split(".", 1)[1].upper()
        mapped = cls._SUFFIX_TO_QMT.get(tpl_suffix, tpl_suffix)
        if mapped == qmt_suffix:
            return f"{code}.{template.split('.', 1)[1]}"
        return normalized

    @classmethod
    def _to_jq_code(cls, normalized: str) -> str:
        if not normalized or "." not in normalized:
            return normalized
        code, suffix = normalized.split(".", 1)
        jq_suffix = cls._QMT_TO_JQ.get(suffix.upper())
        if jq_suffix:
            return f"{code}.{jq_suffix}"
        return normalized

    @staticmethod
    def _to_date(value: Optional[Union[str, datetime, Date]]) -> Optional[Date]:
        if value is None:
            return None
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, Date):
            return value
        try:
            return pd.to_datetime(value).date()
        except Exception:
            return None

    @staticmethod
    def _normalize_requested_security_type(value: Any) -> str:
        cleaned = str(value or "").strip().lower()
        if not cleaned:
            return "stock"
        if cleaned == "fund":
            return "fund"
        if cleaned in {"stock", "etf", "index"}:
            return cleaned
        return cleaned

    @classmethod
    def _resolve_sector_type(cls, requested_type: str) -> Optional[tuple[str, str]]:
        normalized = cls._normalize_requested_security_type(requested_type)
        if normalized == "fund":
            return "etf", "fund"
        if normalized in {"stock", "etf", "index"}:
            return normalized, normalized
        return None

    @staticmethod
    def _extract_instrument_type(raw_type: Any) -> Optional[str]:
        if isinstance(raw_type, str):
            cleaned = raw_type.strip().lower()
            return cleaned or None
        if isinstance(raw_type, dict):
            for key, enabled in raw_type.items():
                if enabled:
                    cleaned = str(key).strip().lower()
                    if cleaned:
                        return cleaned
            if len(raw_type) == 1:
                key = next(iter(raw_type))
                cleaned = str(key).strip().lower()
                return cleaned or None
        return None

    def _detect_instrument_type(self, xt: Any, security: str) -> Optional[str]:
        detector = getattr(xt, "get_instrument_type", None)
        if not callable(detector):
            return None
        try:
            return self._extract_instrument_type(detector(security))
        except Exception:
            return None

    def _format_time(self, value: Optional[Union[str, datetime, Date]], period: str) -> str:
        if value is None:
            return ""
        dt = value
        if isinstance(value, str):
            dt = pd.to_datetime(value)
        if isinstance(dt, Date) and not isinstance(dt, datetime):
            dt = datetime.combine(dt, datetime.min.time())
        normalized = self._normalize_period(period)
        fmt = "%Y%m%d" if normalized == "1d" else "%Y%m%d%H%M%S"
        return dt.strftime(fmt)

    def _expand_1m_start_for_open_auction(
        self,
        start_date: Optional[Union[str, datetime]],
        start_str: str,
    ) -> str:
        if not start_date or not start_str:
            return start_str
        try:
            start_dt = pd.to_datetime(start_date)
        except Exception:
            return start_str
        if start_dt.hour == 9 and start_dt.minute == 31 and start_dt.second == 0:
            return start_dt.replace(hour=9, minute=30, second=0, microsecond=0).strftime(
                "%Y%m%d%H%M%S"
            )
        return start_str

    def _download_history_data(
        self,
        xt: Any,
        security: str,
        period: str,
        start_dt: Optional[datetime] = None,
        end_dt: Optional[datetime] = None,
    ) -> None:
        """
        调用 QMT 历史数据下载接口，并兼容不同 xtquant 版本签名。

        Args:
            xt: xtdata 模块或兼容对象。
            security: QMT 格式证券代码。
            period: QMT 周期。
            start_dt: 可选下载起始时间。
            end_dt: 可选下载结束时间。

        Side Effects:
            触发 QMT 官方数据目录的历史数据下载，不修改用户 auto_download 配置。
        """
        start_time = self._format_time(start_dt, period)
        end_time = self._format_time(end_dt, period)
        if start_time or end_time:
            try:
                xt.download_history_data(
                    stock_code=security,
                    period=period,
                    start_time=start_time,
                    end_time=end_time,
                )
                return
            except TypeError:
                pass
        xt.download_history_data(stock_code=security, period=period)

    def ensure_cache(
        self,
        security: str,
        frequency: str = "1m",
        start: Optional[Union[str, datetime, Date]] = None,
        end: Optional[Union[str, datetime, Date]] = None,
        auto_download: bool = True,
        count: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        显式触发 MiniQMT 本地历史数据下载，用于服务端 ensure_cache 接口。

        Args:
            security: 聚宽或 QMT 格式证券代码。
            frequency: 框架 frequency 或 QMT period。
            start: 可选下载起始时间。
            end: 可选下载结束时间。
            auto_download: False 时只返回归一化元信息，不触发下载。
            count: 可选条数，用于回测数据会话下载去重。

        Returns:
            Dict[str, Any]: 与大 QMT gateway 对齐的下载请求元信息。
        """
        qmt_security = self._normalize_security_code(security)
        period = self._normalize_period(frequency)
        source_period = "1m" if self._minute_resample_group(period) is not None else period
        source_count = count
        if source_period != period and count is not None:
            try:
                source_count = int(count) * int(period[:-1])
            except Exception:
                source_count = count

        if isinstance(auto_download, str):
            should_download = auto_download.strip().lower() in ("1", "true", "yes", "on")
        else:
            should_download = bool(auto_download)

        requested = False
        handled_by_session = False
        if should_download:
            xt = self._ensure_xtdata()
            handled_by_session = self._prepare_backtest_history_data(
                xt,
                security=qmt_security,
                period=source_period,
                start_date=start,
                end_date=end,
                count=source_count,
            )
            if not handled_by_session:
                self._download_history_data(xt, qmt_security, source_period, start, end)
            requested = True

        return {
            "security": self._to_jq_code(qmt_security),
            "qmt_security": qmt_security,
            "period": period,
            "download_period": source_period,
            "start": start,
            "end": end,
            "requested": requested,
            "handled_by_session": handled_by_session,
        }

    def _prepare_backtest_history_data(
        self,
        xt: Any,
        security: str,
        period: str,
        start_date: Optional[Union[str, datetime]],
        end_date: Optional[Union[str, datetime]],
        count: Optional[int],
    ) -> bool:
        """
        在回测数据会话中准备 QMT 历史数据并对重复下载去重。

        Args:
            xt: xtdata 模块或兼容对象。
            security: QMT 格式证券代码。
            period: QMT 周期。
            start_date: 本次行情请求起始时间。
            end_date: 本次行情请求结束时间。
            count: 本次行情请求条数。

        Returns:
            bool: 已由回测数据会话处理返回 True；未启用或不适用返回 False。
        """
        if self.mode != "backtest":
            return False
        session = get_current_backtest_data_session()
        if session is None:
            return False

        def _download(start_dt: Optional[datetime], end_dt: Optional[datetime]) -> None:
            """
            下载指定覆盖区间的 QMT 历史数据。

            Args:
                start_dt: 下载起始时间。
                end_dt: 下载结束时间。
            """
            self._download_history_data(xt, security, period, start_dt, end_dt)

        def _read_local(start_dt: Optional[datetime], end_dt: Optional[datetime]) -> pd.DataFrame:
            """
            读取本地未复权数据用于覆盖校验。

            Args:
                start_dt: 校验起始时间。
                end_dt: 校验结束时间。

            Returns:
                pd.DataFrame: QMT 本地 K 线数据。
            """
            return self._fetch_local_data(
                xt,
                security=security,
                period=period,
                start_time=self._format_time(start_dt, period),
                end_time=self._format_time(end_dt, period),
                count=None,
                dividend_type="none",
            )

        before_manifest_count = len(session.qmt_manifest)
        handled = session.ensure_qmt_downloaded(
            provider_name=self.name,
            security=security,
            period=period,
            start_date=start_date,
            end_date=end_date,
            count=count,
            download_fn=_download,
            local_data_fn=_read_local,
        )
        latest_manifest = (
            session.qmt_manifest[-1] if len(session.qmt_manifest) > before_manifest_count else {}
        )
        if session.config.qmt_require_coverage and latest_manifest.get("coverage_ok") is False:
            raise RuntimeError(
                f"QMT 本地数据覆盖不足: security={security}, period={period}, "
                f"start_date={start_date}, end_date={end_date}"
            )
        return handled

    def get_current_tick(
        self,
        security: str,
        dt: Optional[Union[str, datetime]] = None,
        df: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """
        返回简化 tick：last_price + 时间戳。优先调用 xtdata.get_last_quote，失败则回退到 1m K 线最新价。
        """
        _ = dt, df
        try:
            xtdata = self._ensure_xtdata()
            code = self._normalize_security_code(security)
            quote = xtdata.get_last_quote(code)  # type: ignore[attr-defined]
            if quote:
                if isinstance(quote, dict):
                    last = quote.get("lastPrice") or quote.get("last_price") or quote.get("price")
                    ts = quote.get("time") or quote.get("datetime")
                else:
                    last = (
                        getattr(quote, "lastPrice", None)
                        or getattr(quote, "last_price", None)
                        or getattr(quote, "price", None)
                    )
                    ts = getattr(quote, "time", None) or getattr(quote, "datetime", None)
                if ts is None:
                    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                if last is not None:
                    return {"sid": self._to_jq_code(code), "last_price": float(last), "dt": ts}
        except Exception:
            pass
        try:
            df = self.get_price(security, count=1, frequency="1m")
            if df is not None and not df.empty:
                last = df.iloc[-1]["close"]
                dt = df.index[-1] if df.index.name else df.iloc[-1].get("datetime", datetime.now())
                return {"sid": security, "last_price": float(last), "dt": str(dt)}
        except Exception:
            return None
        return None

    @staticmethod
    def _normalize_period(frequency: Optional[str]) -> str:
        """
        将框架内部的 frequency 文本统一映射为 xtquant 支持的 period 标记。
        默认回落到日线，避免传入非法字符串导致 xtquant 返回空数据。
        """
        if not frequency:
            return "1d"
        freq = str(frequency).strip().lower()
        alias = {
            "daily": "1d",
            "day": "1d",
            "1day": "1d",
            "d": "1d",
            "minute": "1m",
            "min": "1m",
            "1minute": "1m",
            "m": "1m",
        }
        normalized = alias.get(freq)
        if normalized:
            return normalized
        for suffix in ("minutes", "minute", "mins", "min"):
            if freq.endswith(suffix) and freq[: -len(suffix)].isdigit():
                return f"{int(freq[: -len(suffix)])}m"
        # 保留 xtquant 直接支持的 n?m/n?d 形式
        if freq.endswith(("m", "d")) and freq[:-1].isdigit():
            return freq
        return "1d"

    @classmethod
    def _minute_resample_group(cls, period: str) -> Optional[int]:
        """
        返回需要由 1m 重采样得到的分钟周期倍数。

        Args:
            period: 已归一化或可归一化的周期文本。

        Returns:
            Optional[int]: 例如 5m 返回 5；1m、日线或非法值返回 None。
        """
        normalized = cls._normalize_period(period)
        if not normalized.endswith("m") or not normalized[:-1].isdigit():
            return None
        group = int(normalized[:-1])
        return group if group > 1 else None

    @staticmethod
    def _resample_minute_frame(df: pd.DataFrame, group: int) -> pd.DataFrame:
        """
        按聚宽 get_price 的 group_array 语义把连续 1m 数据聚合为 Xm。

        最后一组允许不满 group 根，索引用该组最后一根 1m 的结束时间。
        """
        if df.empty or group <= 1:
            return df.copy()
        ordered = df.sort_index()
        rows: List[Dict[str, Any]] = []
        indexes = []
        sum_fields = {"volume", "money", "amount"}
        last_fields = {"close", "preClose", "pre_close", "openInterest", "open_interest", "time"}

        for start in range(0, len(ordered), group):
            chunk = ordered.iloc[start : start + group]
            if chunk.empty:
                continue
            row: Dict[str, Any] = {}
            for col in ordered.columns:
                values = chunk[col]
                if col == "open":
                    row[col] = values.iloc[0]
                elif col == "high":
                    row[col] = values.max()
                elif col == "low":
                    row[col] = values.min()
                elif col in sum_fields:
                    row[col] = values.sum()
                elif col in last_fields:
                    row[col] = values.iloc[-1]
                else:
                    row[col] = values.iloc[-1]
            rows.append(row)
            indexes.append(chunk.index[-1])

        if not rows:
            return ordered.iloc[0:0].copy()
        result = pd.DataFrame(rows, index=pd.DatetimeIndex(indexes))
        result.index.name = ordered.index.name
        return result[ordered.columns]

    @staticmethod
    def _merge_open_auction_minute_for_resample(df: pd.DataFrame) -> pd.DataFrame:
        """
        QMT 股票 1m 本地数据可能包含 09:30 集合竞价行。

        聚宽没有单独的 09:30 行，而是把集合竞价成交量和成交额并入 09:31。
        """
        if df.empty or not isinstance(df.index, pd.DatetimeIndex):
            return df
        if not ((df.index.hour == 9) & (df.index.minute == 30) & (df.index.second == 0)).any():
            return df
        merged = df.sort_index().copy()
        sum_fields = {"volume", "money", "amount"}
        auction_index = merged.index[
            (merged.index.hour == 9) & (merged.index.minute == 30) & (merged.index.second == 0)
        ]
        for auction_ts in list(auction_index):
            target_ts = auction_ts.replace(hour=9, minute=31, second=0, microsecond=0)
            if target_ts not in merged.index:
                merged = merged.drop(index=auction_ts)
                continue
            auction = merged.loc[auction_ts]
            for col in merged.columns:
                if col in sum_fields:
                    merged.loc[target_ts, col] = merged.loc[target_ts, col] + auction[col]
                elif col == "high":
                    merged.loc[target_ts, col] = max(merged.loc[target_ts, col], auction[col])
                elif col == "low":
                    merged.loc[target_ts, col] = min(merged.loc[target_ts, col], auction[col])
            merged = merged.drop(index=auction_ts)
        return merged

    # ------------------------ 认证 ------------------------
    def auth(
        self,
        user: Optional[str] = None,
        pwd: Optional[str] = None,
        host: Optional[str] = None,
        port: Optional[int] = None,
    ) -> None:
        _ = user, pwd, host, port
        self._ensure_xtdata()
        if not self.data_dir:
            env_dir = os.getenv("QMT_DATA_PATH")
            if env_dir:
                self.data_dir = env_dir
                self.config["data_dir"] = env_dir

    # ------------------------ Tick 订阅 ------------------------
    def subscribe_ticks(self, symbols: List[str]) -> None:
        try:
            xtdata = self._ensure_xtdata()
            mapped = [self._normalize_security_code(s) for s in symbols]
            for code in mapped:
                xtdata.subscribe_quote(code, period="tick", callback=self._tick_callback)  # type: ignore[attr-defined]
            logger.info("MiniQMT 订阅 tick: %s", mapped)
        except Exception as exc:
            logger.error("MiniQMT 订阅 tick 失败: %s", exc)
            raise

    def subscribe_markets(self, markets: List[str]) -> None:
        try:
            xtdata = self._ensure_xtdata()
            # subscribe_whole_quote 不支持 period 参数
            xtdata.subscribe_whole_quote(list(markets), callback=self._tick_callback)  # type: ignore[attr-defined]
            logger.info("MiniQMT 订阅全市场 tick: %s", markets)
        except Exception as exc:
            logger.error("MiniQMT 订阅全市场 tick 失败: %s", exc)
            raise

    def unsubscribe_ticks(self, symbols: Optional[List[str]] = None) -> None:
        try:
            xtdata = self._ensure_xtdata()
            if symbols:
                mapped = [self._normalize_security_code(s) for s in symbols]
                if hasattr(xtdata, "unsubscribe_quote"):
                    xtdata.unsubscribe_quote(mapped)  # type: ignore[attr-defined]
            else:
                if hasattr(xtdata, "unsubscribe_all"):
                    xtdata.unsubscribe_all()  # type: ignore[attr-defined]
            logger.info("MiniQMT 退订 tick: %s", symbols if symbols else "ALL")
        except Exception:
            pass

    def unsubscribe_markets(self, markets: Optional[List[str]] = None) -> None:
        try:
            if not markets:
                return
            xtdata = self._ensure_xtdata()
            if hasattr(xtdata, "unsubscribe_whole_quote"):
                xtdata.unsubscribe_whole_quote(list(markets))  # type: ignore[attr-defined]
            logger.info("MiniQMT 退订市场 tick: %s", markets)
        except Exception:
            pass

    def set_tick_callback(self, callback) -> None:
        """
        设置 xtdata 的 tick 回调，调用时会在后续 subscribe 中透传。
        """
        self._tick_callback = callback

    # ------------------------ K 线数据 ------------------------
    def get_price(
        self,
        security: Union[str, List[str]],
        start_date: Optional[Union[str, datetime]] = None,
        end_date: Optional[Union[str, datetime]] = None,
        frequency: str = "daily",
        fields: Optional[List[str]] = None,
        skip_paused: bool = False,
        fq: str = "pre",
        count: Optional[int] = None,
        panel: bool = True,
        fill_paused: bool = True,
        pre_factor_ref_date: Optional[Union[str, datetime]] = None,
        prefer_engine: bool = False,
        force_no_engine: bool = False,
    ) -> pd.DataFrame:
        securities = security if isinstance(security, (list, tuple)) else [security]
        frames: Dict[str, pd.DataFrame] = {}
        normalized_map: Dict[str, str] = {}
        unique_normalized: List[str] = []
        normalized_frequency = self._normalize_period(frequency)
        for sec in securities:
            normalized = self._normalize_security_code(sec)
            normalized_map[sec] = normalized
            if normalized not in unique_normalized:
                unique_normalized.append(normalized)

        cached_frames: Dict[str, pd.DataFrame] = {}
        for normalized in unique_normalized:
            kwargs = {
                "security": normalized,
                "start_date": start_date,
                "end_date": end_date,
                "frequency": normalized_frequency,
                "fields": fields,
                "skip_paused": skip_paused,
                "fq": fq,
                "count": count,
                "pre_factor_ref_date": pre_factor_ref_date,
            }

            def _fetch_single(kw: Dict[str, Any]) -> pd.DataFrame:
                return self._get_price_single(
                    kw["security"],
                    start_date=kw.get("start_date"),
                    end_date=kw.get("end_date"),
                    frequency=kw.get("frequency", "daily"),
                    fields=kw.get("fields"),
                    skip_paused=kw.get("skip_paused", False),
                    fq=kw.get("fq"),
                    count=kw.get("count"),
                    pre_factor_ref_date=kw.get("pre_factor_ref_date"),
                )

            cached_frames[normalized] = self._cache.cached_call(
                "get_price", kwargs, _fetch_single, result_type="df"
            )

        for sec in securities:
            normalized = normalized_map[sec]
            frames[sec] = cached_frames[normalized].copy()

        if len(frames) == 1:
            return next(iter(frames.values()))
        if panel:
            return pd.concat(frames, axis=1)

        rows = []
        for sec, df in frames.items():
            tmp = df.copy()
            tmp["code"] = sec
            rows.append(tmp)
        return pd.concat(rows, axis=0)

    def _get_price_single(
        self,
        security: str,
        start_date: Optional[Union[str, datetime]],
        end_date: Optional[Union[str, datetime]],
        frequency: str,
        fields: Optional[List[str]],
        skip_paused: bool,
        fq: Optional[str],
        count: Optional[int],
        pre_factor_ref_date: Optional[Union[str, datetime]],
    ) -> pd.DataFrame:
        xt = self._ensure_xtdata()
        security = self._normalize_security_code(security)
        period = self._normalize_period(frequency)
        minute_group = self._minute_resample_group(period)
        if minute_group is not None:
            return self._get_price_single_resampled_minute(
                xt,
                security=security,
                target_period=period,
                minute_group=minute_group,
                start_date=start_date,
                end_date=end_date,
                fields=fields,
                skip_paused=skip_paused,
                fq=fq,
                count=count,
                pre_factor_ref_date=pre_factor_ref_date,
            )
        return self._get_price_single_native(
            xt,
            security=security,
            period=period,
            start_date=start_date,
            end_date=end_date,
            fields=fields,
            skip_paused=skip_paused,
            fq=fq,
            count=count,
            pre_factor_ref_date=pre_factor_ref_date,
        )

    def _get_price_single_native(
        self,
        xt: Any,
        security: str,
        period: str,
        start_date: Optional[Union[str, datetime]],
        end_date: Optional[Union[str, datetime]],
        fields: Optional[List[str]],
        skip_paused: bool,
        fq: Optional[str],
        count: Optional[int],
        pre_factor_ref_date: Optional[Union[str, datetime]],
    ) -> pd.DataFrame:
        start_str = self._format_time(start_date, period)
        end_str = self._format_time(end_date, period)
        fetch_start_str = (
            self._expand_1m_start_for_open_auction(start_date, start_str)
            if period == "1m"
            else start_str
        )
        if self.auto_download:
            handled = self._prepare_backtest_history_data(
                xt,
                security=security,
                period=period,
                start_date=start_date,
                end_date=end_date,
                count=count,
            )
            if not handled:
                self._download_history_data(xt, security, period)

        raw_df = self._fetch_local_data(
            xt,
            security=security,
            period=period,
            start_time=fetch_start_str,
            end_time=end_str,
            count=count,
            dividend_type="none",
        )
        if raw_df.empty:
            return raw_df
        if period == "1m":
            raw_df = self._merge_open_auction_minute_for_resample(raw_df)

        if fq in ("pre", "post"):
            df = self._adjust_with_events(xt, security, raw_df, fq, pre_factor_ref_date)
        elif fields and "factor" in fields:
            df = self._attach_event_cumulative_factor(xt, security, raw_df)
        else:
            df = raw_df

        return self._finalize_price_frame(
            df,
            xt=xt,
            period=period,
            start_date=start_date,
            end_date=end_date,
            fields=fields,
            skip_paused=skip_paused,
            count=count,
        )

    def _get_price_single_resampled_minute(
        self,
        xt: Any,
        security: str,
        target_period: str,
        minute_group: int,
        start_date: Optional[Union[str, datetime]],
        end_date: Optional[Union[str, datetime]],
        fields: Optional[List[str]],
        skip_paused: bool,
        fq: Optional[str],
        count: Optional[int],
        pre_factor_ref_date: Optional[Union[str, datetime]],
    ) -> pd.DataFrame:
        source_period = "1m"
        source_count = count * minute_group if count is not None else None
        start_str = self._format_time(start_date, source_period)
        end_str = self._format_time(end_date, source_period)
        if self.auto_download:
            handled = self._prepare_backtest_history_data(
                xt,
                security=security,
                period=source_period,
                start_date=start_date,
                end_date=end_date,
                count=source_count,
            )
            if not handled:
                self._download_history_data(xt, security, source_period)

        raw_1m = self._fetch_local_data(
            xt,
            security=security,
            period=source_period,
            start_time=start_str,
            end_time=end_str,
            count=source_count,
            dividend_type="none",
        )
        if raw_1m.empty:
            logger.debug("QMT %s 1m 数据为空，回退读取原生 %s 数据。", security, target_period)
            return self._get_price_single_native(
                xt,
                security=security,
                period=target_period,
                start_date=start_date,
                end_date=end_date,
                fields=fields,
                skip_paused=skip_paused,
                fq=fq,
                count=count,
                pre_factor_ref_date=pre_factor_ref_date,
            )

        raw_1m = self._merge_open_auction_minute_for_resample(raw_1m)
        if raw_1m.empty:
            return raw_1m

        raw_df = self._resample_minute_frame(raw_1m, minute_group)
        if fq in ("pre", "post"):
            df = self._adjust_with_events(xt, security, raw_df, fq, pre_factor_ref_date)
        elif fields and "factor" in fields:
            df = self._attach_event_cumulative_factor(xt, security, raw_df)
        else:
            df = raw_df

        return self._finalize_price_frame(
            df,
            xt=xt,
            period=target_period,
            start_date=start_date,
            end_date=end_date,
            fields=fields,
            skip_paused=skip_paused,
            count=count,
        )

    def _finalize_price_frame(
        self,
        df: pd.DataFrame,
        xt: Any,
        period: str,
        start_date: Optional[Union[str, datetime]],
        end_date: Optional[Union[str, datetime]],
        fields: Optional[List[str]],
        skip_paused: bool,
        count: Optional[int],
    ) -> pd.DataFrame:
        # 兼容 JQData 的 skip_paused=False 行为：填充停牌日数据
        # QMT 不返回停牌日的数据，但 JQData 会返回（volume=0, paused=1）
        # 当 skip_paused=False 且有 end_date 时，检查是否需要填充停牌日
        if not skip_paused and end_date and period == "1d" and not df.empty:
            df = self._fill_paused_days(df, start_date, end_date, xt)

        if skip_paused:
            df = df[df.get("volume", 0) > 0]

        if count:
            df = df.tail(count)

        if fields:
            missing = [f for f in fields if f not in df.columns]
            for f in missing:
                df[f] = 0.0
            df = df[fields]

        return df

    def _fill_paused_days(
        self,
        df: pd.DataFrame,
        start_date: Optional[Union[str, datetime]],
        end_date: Optional[Union[str, datetime]],
        xt,
    ) -> pd.DataFrame:
        """
        填充停牌日数据，使 QMT 行为与 JQData 的 skip_paused=False 一致。

        QMT 的 get_local_data 不返回停牌日的数据，但 JQData 会返回（volume=0, paused=1）。
        此方法检查日期范围内缺失的交易日，并用前一天的收盘价填充。
        """
        if df.empty:
            return df

        try:
            # 使用 df 的实际日期范围，而不是传入的 start_date/end_date
            # 因为传入的 end_date 可能被 _fetch_local_data 往后推了
            df_min_date = df.index.min()
            df_max_date = df.index.max()

            # 转换为日期对象
            if hasattr(df_min_date, "date"):
                actual_start = df_min_date.date()
            elif hasattr(df_min_date, "to_pydatetime"):
                actual_start = df_min_date.to_pydatetime().date()
            else:
                actual_start = df_min_date

            if hasattr(df_max_date, "date"):
                actual_end = df_max_date.date()
            elif hasattr(df_max_date, "to_pydatetime"):
                actual_end = df_max_date.to_pydatetime().date()
            else:
                actual_end = df_max_date

            # 如果有 end_date 参数，使用它作为实际结束日期（确保包含请求的 end_date）
            if end_date:
                try:
                    req_end = pd.to_datetime(end_date).date()
                    # 只在 req_end 在合理范围内时使用（不能是未来的日期）
                    from datetime import date as Date

                    today = Date.today()
                    if req_end <= today and req_end >= actual_start:
                        actual_end = max(actual_end, req_end)
                except Exception:
                    pass

            # 获取日期范围内的所有交易日
            start_str = self._format_time(actual_start, "1d")
            end_str = self._format_time(actual_end, "1d")

            logger.debug(f"QMT _fill_paused_days: 查询交易日范围 {start_str} - {end_str}")

            trade_days_ts = xt.get_trading_dates(
                self.market, start_time=start_str, end_time=end_str, count=-1
            )
            if not trade_days_ts:
                return df

            # 转换为日期集合
            from datetime import datetime as dt

            trade_days = set()
            for ts in trade_days_ts:
                d = dt.fromtimestamp(ts / 1000.0).date()
                trade_days.add(d)

            # 获取 df 中已有的日期
            existing_dates = set()
            for idx in df.index:
                if hasattr(idx, "date"):
                    existing_dates.add(idx.date())
                elif hasattr(idx, "to_pydatetime"):
                    existing_dates.add(idx.to_pydatetime().date())

            # 找出缺失的交易日（停牌日）
            missing_dates = trade_days - existing_dates
            if not missing_dates:
                return df

            # logger.debug(f"QMT _fill_paused_days: 发现 {len(missing_dates)} 个停牌日需要填充: {sorted(missing_dates)}")

            # 为缺失的日期创建填充行
            fill_rows = []
            for missing_date in sorted(missing_dates):
                # 找到该日期之前最近的数据行作为参考
                ref_row = None
                missing_ts = pd.Timestamp(missing_date)
                earlier_rows = df[df.index < missing_ts]
                if not earlier_rows.empty:
                    ref_row = earlier_rows.iloc[-1]
                elif not df.empty:
                    # 如果没有更早的数据，用第一行作为参考
                    ref_row = df.iloc[0]

                if ref_row is not None:
                    # 创建停牌日数据行
                    fill_data = {}
                    close_price = ref_row.get("close", 0.0)
                    for col in df.columns:
                        if col in ("open", "high", "low", "close"):
                            fill_data[col] = close_price
                        elif col == "volume":
                            fill_data[col] = 0.0
                        elif col == "money":
                            fill_data[col] = 0.0
                        elif col == "paused":
                            fill_data[col] = 1.0  # 标记为停牌
                        else:
                            fill_data[col] = 0.0

                    fill_rows.append((pd.Timestamp(missing_date).normalize(), fill_data))

            if fill_rows:
                # 添加 paused 列（如果不存在）
                if "paused" not in df.columns:
                    df = df.copy()
                    df["paused"] = 0.0

                # 创建填充 DataFrame 并合并
                fill_df = pd.DataFrame(
                    [row[1] for row in fill_rows], index=[row[0] for row in fill_rows]
                )
                df = pd.concat([df, fill_df]).sort_index()
                # logger.debug(f"QMT _fill_paused_days: 填充后 df.index={df.index.tolist()[-5:] if len(df) > 5 else df.index.tolist()}")

            return df

        except Exception as e:
            logger.debug(f"QMT _fill_paused_days: 填充失败 {e}")
            return df

    def _local_block_cache_bounds(
        self,
        period: str,
        start_time: str,
        end_time: str,
        count: Optional[int],
    ) -> Optional[tuple[str, str]]:
        """
        计算回测会话内 QMT 本地数据块缓存的覆盖范围。

        Args:
            period: QMT 周期。
            start_time: 本次请求起始时间字符串。
            end_time: 本次请求结束时间字符串。
            count: 本次请求条数。

        Returns:
            Optional[tuple[str, str]]: 可缓存时返回块级起止时间字符串，否则返回 None。
        """
        session = get_current_backtest_data_session()
        if session is None:
            return None

        block_end = session.config.end_date
        if block_end is None and end_time:
            try:
                block_end = pd.to_datetime(end_time).to_pydatetime()
            except Exception:
                block_end = None
        if block_end is None:
            return None

        normalized_period = self._normalize_period(period)
        if normalized_period != "1d" and block_end.time() == datetime.min.time():
            block_end = block_end.replace(hour=15, minute=0, second=0)

        block_start = session.config.start_date
        request_start = None
        if start_time:
            try:
                request_start = pd.to_datetime(start_time).to_pydatetime()
            except Exception:
                request_start = None

        if count:
            if block_start is None:
                block_start = session.config.start_date
            anchor = session.config.start_date or block_start or block_end
            if normalized_period == "1d":
                buffer_days = max(int(count) * 2, 800)
            else:
                buffer_days = max(int(count / 240) + 3, 3)
            count_start = anchor - pd.Timedelta(days=buffer_days)
            if hasattr(count_start, "to_pydatetime"):
                count_start_dt = count_start.to_pydatetime()
            else:
                count_start_dt = count_start
            block_start = min(block_start, count_start_dt) if block_start else count_start_dt
            if request_start is not None and request_start < block_start:
                block_start = request_start
        elif request_start is not None:
            block_start = min(block_start, request_start) if block_start else request_start

        if block_start is None:
            return None
        return self._format_time(block_start, normalized_period), self._format_time(
            block_end, normalized_period
        )

    @staticmethod
    def _slice_local_data_block(
        df: pd.DataFrame,
        period: str,
        start_time: str,
        end_time: str,
        count: Optional[int],
    ) -> pd.DataFrame:
        """
        从块级本地数据中切出本次请求窗口。

        Args:
            df: 缓存的块级 K 线数据。
            period: QMT 周期。
            start_time: 本次请求起始时间字符串。
            end_time: 本次请求结束时间字符串。
            count: 本次请求条数。

        Returns:
            pd.DataFrame: 与原 _fetch_local_data 输出语义一致的切片副本。
        """
        if df.empty:
            return df.copy()
        sliced = df
        try:
            if start_time:
                start_dt = pd.to_datetime(start_time)
                if period == "1d":
                    start_dt = start_dt.normalize()
                sliced = sliced[sliced.index >= start_dt]
            if end_time:
                end_dt = pd.to_datetime(end_time)
                if period == "1d":
                    end_dt = end_dt.normalize()
                sliced = sliced[sliced.index <= end_dt]
        except Exception:
            return df.copy()
        if count:
            sliced = sliced.tail(count)
        return sliced.copy()

    def _try_fetch_local_data_from_session(
        self,
        xt,
        security: str,
        period: str,
        start_time: str,
        end_time: str,
        count: Optional[int],
        dividend_type: str,
    ) -> Optional[pd.DataFrame]:
        """
        尝试从回测数据会话读取 MiniQMT 本地行情块。

        Args:
            xt: xtdata 模块或兼容对象。
            security: QMT 格式证券代码。
            period: QMT 周期。
            start_time: 本次请求起始时间字符串。
            end_time: 本次请求结束时间字符串。
            count: 本次请求条数。
            dividend_type: QMT 复权数据类型。

        Returns:
            Optional[pd.DataFrame]: 命中或成功构建时返回切片；未启用或降级时返回 None。
        """
        if self.mode != "backtest":
            return None
        session = get_current_backtest_data_session()
        if session is None or not session.config.price_block_cache_enabled:
            return None

        bounds = self._local_block_cache_bounds(period, start_time, end_time, count)
        if bounds is None:
            session.record_degradation(
                "qmt_local_block_unsupported_bounds",
                security=security,
                period=period,
                dividend_type=dividend_type,
            )
            return None

        block_start, block_end = bounds
        key = (
            "qmt_local_data",
            self.name,
            security,
            period,
            dividend_type,
            block_start,
            block_end,
        )
        cached = session.get_price_block(key)
        if cached is None:
            try:
                block = self._fetch_local_data_uncached(
                    xt,
                    security=security,
                    period=period,
                    start_time=block_start,
                    end_time=block_end,
                    count=None,
                    dividend_type=dividend_type,
                )
            except Exception:
                session.stats.errors += 1
                return None
            if block.empty:
                session.record_degradation(
                    "qmt_local_block_empty",
                    security=security,
                    period=period,
                    dividend_type=dividend_type,
                )
                return None
            if not session.set_price_block(key, block, rows=len(block)):
                return None
            cached = block

        return self._slice_local_data_block(cached, period, start_time, end_time, count)

    def _fetch_local_data(
        self,
        xt,
        security: str,
        period: str,
        start_time: str,
        end_time: str,
        count: Optional[int],
        dividend_type: str,
    ) -> pd.DataFrame:
        """
        读取 QMT 本地行情，回测会话启用时优先使用块级内存缓存。

        Args:
            xt: xtdata 模块或兼容对象。
            security: QMT 格式证券代码。
            period: QMT 周期。
            start_time: 本次请求起始时间字符串。
            end_time: 本次请求结束时间字符串。
            count: 本次请求条数。
            dividend_type: QMT 复权数据类型。

        Returns:
            pd.DataFrame: 标准化后的行情数据。
        """
        cached = self._try_fetch_local_data_from_session(
            xt,
            security=security,
            period=period,
            start_time=start_time,
            end_time=end_time,
            count=count,
            dividend_type=dividend_type,
        )
        if cached is not None:
            return cached
        return self._fetch_local_data_uncached(
            xt,
            security=security,
            period=period,
            start_time=start_time,
            end_time=end_time,
            count=count,
            dividend_type=dividend_type,
        )

    @staticmethod
    def _parse_qmt_time_values(
        values: Any, *, source: str, security: str, period: str
    ) -> pd.DatetimeIndex:
        raw = pd.Series(values)
        if raw.empty:
            return pd.DatetimeIndex([])

        non_null = raw.dropna()
        if non_null.empty:
            raise KeyError(f"QMT 数据时间字段为空 (source={source}, security={security}, period={period})")

        if pd.api.types.is_datetime64_any_dtype(non_null):
            idx = pd.DatetimeIndex(pd.to_datetime(raw, errors="coerce"))
        elif pd.api.types.is_numeric_dtype(non_null):
            numeric = pd.to_numeric(raw, errors="coerce")
            sample = numeric.dropna().abs()
            text = raw.astype("Int64").astype(str)
            digit_values = text[text.str.fullmatch(r"\d+")]
            if sample.empty:
                idx = pd.DatetimeIndex(pd.to_datetime(raw, errors="coerce"))
            elif (
                not digit_values.empty
                and digit_values.str.len().isin([8, 12, 14]).all()
                and digit_values.str[:2].isin(["19", "20"]).all()
            ):
                max_len = digit_values.str.len().max()
                fmt = (
                    "%Y%m%d" if max_len == 8 else "%Y%m%d%H%M" if max_len == 12 else "%Y%m%d%H%M%S"
                )
                idx = pd.DatetimeIndex(pd.to_datetime(text, format=fmt, errors="coerce"))
            elif sample.max() >= 10**13:
                fmt = "%Y%m%d%H%M%S" if text.str.len().max() >= 14 else "%Y%m%d%H%M"
                idx = pd.DatetimeIndex(pd.to_datetime(text, format=fmt, errors="coerce"))
            elif sample.max() >= 10**11:
                idx_utc = pd.to_datetime(
                    numeric.astype("Int64"), unit="ms", utc=True, errors="coerce"
                )
                idx = pd.DatetimeIndex(idx_utc).tz_convert("Asia/Shanghai").tz_localize(None)
            elif sample.max() >= 10**9:
                idx_utc = pd.to_datetime(
                    numeric.astype("Int64"), unit="s", utc=True, errors="coerce"
                )
                idx = pd.DatetimeIndex(idx_utc).tz_convert("Asia/Shanghai").tz_localize(None)
            elif sample.max() >= 10**7:
                text = raw.astype("Int64").astype(str)
                idx = pd.DatetimeIndex(pd.to_datetime(text, format="%Y%m%d", errors="coerce"))
            else:
                idx = pd.DatetimeIndex(pd.to_datetime(raw, errors="coerce"))
        else:
            text = raw.astype(str)
            stripped = text.str.replace(r"\.0$", "", regex=True).str.strip()
            digit_values = stripped[stripped.str.fullmatch(r"\d+")]
            if not digit_values.empty and digit_values.str.len().isin([8, 12, 14]).all():
                max_len = digit_values.str.len().max()
                fmt = (
                    "%Y%m%d" if max_len == 8 else "%Y%m%d%H%M" if max_len == 12 else "%Y%m%d%H%M%S"
                )
                idx = pd.DatetimeIndex(pd.to_datetime(stripped, format=fmt, errors="coerce"))
            else:
                idx = pd.DatetimeIndex(pd.to_datetime(raw, errors="coerce"))

        if idx.isna().any():
            raise ValueError(
                f"无法解析 QMT 数据时间 (source={source}, security={security}, period={period}, "
                f"sample={raw.head(3).tolist()})"
            )
        if idx.tz is not None:
            idx = idx.tz_convert("Asia/Shanghai").tz_localize(None)
        idx = pd.DatetimeIndex(idx.to_numpy(dtype="datetime64[ns]"))
        return idx

    @classmethod
    def _extract_qmt_time_index(
        cls, df: pd.DataFrame, *, security: str, period: str
    ) -> pd.DatetimeIndex:
        if "time" in df.columns:
            return cls._parse_qmt_time_values(
                df["time"],
                source="time column",
                security=security,
                period=period,
            )

        if isinstance(df.index, pd.RangeIndex):
            logger.error(
                f"QMT _fetch_local_data: 数据缺少 'time' 列，且 index 不是时间索引！"
                f"现有列: {list(df.columns)}, index={type(df.index).__name__}, "
                f"security={security}, period={period}"
            )
            raise KeyError(
                f"数据缺少 'time' 列且 index 不是时间戳 "
                f"(security={security}, period={period}, columns={list(df.columns)})"
            )

        return cls._parse_qmt_time_values(
            df.index,
            source="index",
            security=security,
            period=period,
        )

    def _fetch_local_data_uncached(
        self,
        xt,
        security: str,
        period: str,
        start_time: str,
        end_time: str,
        count: Optional[int],
        dividend_type: str,
    ) -> pd.DataFrame:
        """
        直接调用 xt.get_local_data 并按 BulletTrade 口径标准化结果。

        Args:
            xt: xtdata 模块或兼容对象。
            security: QMT 格式证券代码。
            period: QMT 周期。
            start_time: 请求起始时间字符串。
            end_time: 请求结束时间字符串。
            count: 请求条数。
            dividend_type: QMT 复权数据类型。

        Returns:
            pd.DataFrame: 标准化后的本地行情数据。
        """
        # 注意：QMT 的 get_local_data 在使用 count 参数时会跳过停牌日，
        # 导致与 JQData 行为不一致（JQData 会包含停牌日的数据）。
        #
        # 解决方案：当同时指定 end_time 和 count 时，不传 count 给 QMT，
        # 而是先获取到 end_time 的完整数据，再用 tail(count) 截取。
        # 这样可以确保停牌日的数据也被包含在内。
        use_count_in_xt = count
        use_start_time = start_time

        use_end_time = end_time

        if end_time and count and not start_time:
            # 当没有 start_time 但有 end_time 和 count 时，
            # 需要构造一个合理的 start_time，否则 QMT 不知道从哪开始获取
            # 往前推 count + 30 天作为 start_time（多取一些以覆盖停牌等情况）
            # 同时将 end_time 往后推几天，因为 QMT 在 end_time 是停牌日时不返回该天数据
            try:
                end_dt = pd.to_datetime(end_time)
                buffer_days = max(count * 2, 30)  # 取 count*2 和 30 的较大值
                start_dt = end_dt - pd.Timedelta(days=buffer_days)
                use_start_time = start_dt.strftime("%Y%m%d")
                # 将 end_time 往后推 10 天，确保停牌日也能被包含（QMT 行为不一致，需要更大的缓冲）
                use_end_time = (end_dt + pd.Timedelta(days=10)).strftime("%Y%m%d")
                use_count_in_xt = -1  # 不让 QMT 处理 count
                logger.debug(
                    f"QMT _fetch_local_data: 构造 start_time={use_start_time}, end_time={use_end_time}(原{end_time}), count={count}"
                )
            except Exception:
                pass
        elif end_time and count:
            # 有 start_time 的情况，也不让 QMT 处理 count
            # 同样需要将 end_time 往后推
            try:
                end_dt = pd.to_datetime(end_time)
                use_end_time = (end_dt + pd.Timedelta(days=10)).strftime("%Y%m%d")
                use_count_in_xt = -1
            except Exception:
                pass

        logger.debug(
            f"QMT _fetch_local_data: 调用 xt.get_local_data(stock_list=[{security}], "
            f"count={use_count_in_xt or -1}, period={period}, "
            f"start_time={use_start_time}, end_time={end_time}, dividend_type={dividend_type})"
        )
        try:
            data = xt.get_local_data(
                stock_list=[security],
                count=use_count_in_xt or -1,
                period=period,
                start_time=use_start_time,
                end_time=end_time,
                dividend_type=dividend_type,
            )
        except Exception as e:
            logger.error(
                f"QMT _fetch_local_data: xt.get_local_data 调用失败: {type(e).__name__}: {e} "
                f"(security={security}, period={period}, start_time={use_start_time}, end_time={end_time})"
            )
            raise

        # logger.debug(f"QMT _fetch_local_data: xt.get_local_data 返回 data.keys()={list(data.keys()) if data else None}")

        df = data.get(security)
        if df is None or df.empty:
            logger.debug(f"QMT _fetch_local_data: 返回空 DataFrame (df={df})")
            return pd.DataFrame()

        df = df.copy()
        # logger.debug(f"QMT _fetch_local_data: df.columns={list(df.columns)}, df.shape={df.shape}")

        idx = self._extract_qmt_time_index(df, security=security, period=period)
        # Normalize daily bars to date-only index to align with JQData
        if period == "1d":
            idx = idx.normalize()
        df.index = idx
        df.index.name = None
        df.rename(columns={"amount": "money"}, inplace=True)
        df["money"] = df.get("money", 0.0)
        if period.endswith("m") and "volume" in df.columns:
            df["volume"] = df["volume"].astype(float) * 100.0

        # 在这里处理 count，确保停牌日数据也被包含
        if end_time and count and not df.empty:
            # logger.debug(f"QMT _fetch_local_data: 截取前 df.index={df.index.tolist()[-5:] if len(df) > 5 else df.index.tolist()}")
            # 先过滤掉超过原始 end_time 的数据（因为我们把 end_time 往后推了）
            try:
                end_dt = pd.to_datetime(end_time)
                if period == "1d":
                    # 日线数据，index 已经 normalize 为当天 00:00:00
                    # 需要包含 end_time 当天的数据，所以用 <= end_dt.normalize()
                    end_dt_normalized = end_dt.normalize()
                    df = df[df.index <= end_dt_normalized]
                else:
                    df = df[df.index <= end_dt]
                # logger.debug(f"QMT _fetch_local_data: 过滤后 df.index={df.index.tolist()[-5:] if len(df) > 5 else df.index.tolist()}")
            except Exception as e:
                logger.debug(f"QMT _fetch_local_data: 过滤失败 {e}")
            # 然后再 tail(count)
            df = df.tail(count)
            # logger.debug(f"QMT _fetch_local_data: 截取后 df.index={df.index.tolist()}")

        return df

    @classmethod
    def _standardize_event(cls, event: Dict[str, Any]) -> Dict[str, Any]:
        """
        标准化分红/拆分事件，统一格式但保持原有 per_base 口径。
        - 股票：per_base=10，bonus_pre_tax 为每10股派息
        - 基金/ETF：per_base=1，bonus_pre_tax 为每1份派息
        """
        normalized = dict(event)
        normalized_security = normalized.get("security")
        normalized["security"] = cls._normalize_security_code(normalized_security or "")

        # 保持原有 per_base，不做归一化
        try:
            normalized["per_base"] = float(normalized.get("per_base") or 1.0) or 1.0
        except Exception:
            normalized["per_base"] = 1.0

        # bonus_pre_tax 保持原值，不除以 per_base
        try:
            normalized["bonus_pre_tax"] = float(normalized.get("bonus_pre_tax") or 0.0)
        except Exception:
            normalized["bonus_pre_tax"] = 0.0

        try:
            normalized["scale_factor"] = float(normalized.get("scale_factor", 1.0) or 1.0)
        except Exception:
            normalized["scale_factor"] = 1.0

        date_value = normalized.get("date")
        if date_value is not None:
            try:
                normalized["date"] = pd.to_datetime(date_value).date()
            except Exception:
                pass
        return normalized

    # ------------------------ 事件复权 ------------------------
    # 前/后复权不再使用 xtdata front_ratio/back_ratio：其内置 dr 并非按除权前一日真实收盘计算，
    # 与聚宽、大QMT适配器存在系统偏差（如 510500 2026-07-15 dr=1.01591，真实应为 1.01803）。
    # 这里与 big_qmt 适配器同口径：get_divid_factors 事件 + 除权前真实交易日收盘，
    # 交由 qmt_adjustment.adjust_bars 统一计算，公式只保留在纯计算模块一处。
    _ADJUST_COLUMNS = ("open", "high", "low", "close", "volume")
    _EVENT_REQUIRED_COLUMNS = ("interest", "stockBonus", "stockGift", "allotNum")
    # 无上市日元数据时使用的后复权原点；早于沪深开市，原点之前不可能存在除权事件。
    _POST_ORIGIN_FALLBACK = Date(1990, 1, 1)

    @staticmethod
    def _adjust_today() -> Date:
        """返回中国日期，作为前复权默认参考日，与 big_qmt 适配器 `_history_today` 一致。"""
        return pd.Timestamp.now(tz="Asia/Shanghai").date()

    def _event_price_decimals(self, xt: Any, security: str) -> int:
        """按最小变动价位确定报价位数；规则与 big_qmt `_history_price_decimals` 一致。"""
        try:
            info = xt.get_instrument_detail(security)
        except Exception:
            info = None
        tick = info.get("PriceTick") if isinstance(info, dict) else None
        if tick is not None and not isinstance(tick, bool):
            try:
                value = float(tick)
                if math.isfinite(value) and value > 0:
                    for decimals in range(9):
                        if math.isclose(value, 10.0**-decimals, rel_tol=1e-9, abs_tol=0.0):
                            return decimals
            except (TypeError, ValueError, OverflowError):
                pass
        code = security.split(".", 1)[0]
        return 3 if code.startswith(("5", "15", "16")) else 2

    def _listing_date(self, xt: Any, security: str) -> Optional[Date]:
        """读取上市日作为后复权固定原点；取不到时返回 None。"""
        try:
            info = xt.get_instrument_detail(security)
        except Exception:
            return None
        if not isinstance(info, dict):
            return None
        value = info.get("OpenDate")
        if value in (None, "", 0, "0", 19700101, "19700101"):
            return None
        return self._to_date(str(value))

    @staticmethod
    def _divid_event_dates(df: pd.DataFrame) -> List[Date]:
        """解析 get_divid_factors 的除权日：优先 time 毫秒戳（按沪深时区），否则解析索引。"""
        if "time" in df.columns:
            stamps = pd.to_datetime(df["time"].astype("int64"), unit="ms", utc=True)
            return list(stamps.dt.tz_convert("Asia/Shanghai").dt.date)
        dates: List[Date] = []
        for value in df.index:
            text = str(value).strip()
            stamp = (
                pd.to_datetime(text, format="%Y%m%d") if len(text) == 8 else pd.to_datetime(text)
            )
            dates.append(stamp.date())
        return dates

    def _fetch_adjustment_events(
        self,
        xt: Any,
        security: str,
        lower: Date,
        upper: Date,
    ) -> List[Dict[str, Any]]:
        """读取 (lower, upper] 内的除权事件，转换为 qmt_adjustment 事件字段（不含前收）。

        字段映射与大QMT helper 一致：gift=stockBonus（送股），transfer=stockGift（转增），
        interest 为每股/份现金。取数异常或缺字段直接抛错，不能把查询失败当作无事件。
        """
        from ..qmt_adjustment import AdjustmentError

        start_str = lower.strftime("%Y%m%d")
        end_str = upper.strftime("%Y%m%d")
        try:
            df = xt.get_divid_factors(security, start_str, end_str)
        except Exception as exc:
            raise AdjustmentError(f"QMT get_divid_factors 失败({security}): {exc}") from exc
        if df is None or len(df) == 0:
            return []
        missing = [name for name in self._EVENT_REQUIRED_COLUMNS if name not in df.columns]
        if missing:
            raise AdjustmentError(f"QMT 除权事件缺少字段({security}): {missing}")
        events: List[Dict[str, Any]] = []
        for event_date, (_, row) in zip(self._divid_event_dates(df), df.iterrows()):
            if not lower < event_date <= upper:
                continue
            rights = float(row["allotNum"])
            rights_price = row.get("allotPrice")
            if rights_price is None or pd.isna(rights_price):
                # 旧版 xtquant 可能不返回 allotPrice；仅在无配股时可视为零。
                if rights != 0:
                    raise AdjustmentError(f"{security} {event_date} 有配股但缺少配股价")
                rights_price = 0.0
            gugai = row.get("gugai", 0.0)
            gugai = 0.0 if gugai is None or pd.isna(gugai) else float(gugai)
            if gugai not in (0.0, 1.0):
                raise AdjustmentError(f"{security} {event_date} 股改标识不是已知的 0/1")
            events.append(
                {
                    "date": event_date.isoformat(),
                    "cash_per_share": float(row["interest"]),
                    "gift": float(row["stockBonus"]),
                    "transfer": float(row["stockGift"]),
                    "rights": rights,
                    "rights_price": float(rights_price),
                    "share_reform": gugai == 1.0,
                }
            )
        return events

    def _event_previous_close(self, xt: Any, security: str, event_date: Date) -> tuple:
        """取除权日之前最近一个真实交易日（有成交、非停牌）的未复权收盘价。

        与 big_qmt `_history_events` 相同：跳过停牌日向前追溯，绝不使用除权日 preClose。
        历史收盘不可变，按 (证券, 除权日) 记忆化。返回 (收盘价, 交易日)。
        """
        from ..qmt_adjustment import AdjustmentError

        memo = self.__dict__.setdefault("_event_previous_close_memo", {})
        key = (security, event_date)
        if key in memo:
            return memo[key]
        end = pd.Timestamp(event_date) - pd.Timedelta(days=1)
        for lookback_days in (40, 400, 4000):
            start = end - pd.Timedelta(days=lookback_days)
            daily = self._fetch_local_data(
                xt,
                security=security,
                period="1d",
                start_time=start.strftime("%Y%m%d"),
                end_time=end.strftime("%Y%m%d"),
                count=None,
                dividend_type="none",
            )
            if daily is not None and not daily.empty and "close" in daily.columns:
                daily = daily.loc[daily.index < pd.Timestamp(event_date)]
                traded = daily["close"].notna() & (daily["close"] > 0)
                if "suspendFlag" in daily.columns:
                    traded &= daily["suspendFlag"].fillna(0) == 0
                if "volume" in daily.columns:
                    traded &= daily["volume"].fillna(0) > 0
                daily = daily.loc[traded]
                if not daily.empty:
                    result = (float(daily["close"].iloc[-1]), daily.index[-1].date())
                    memo[key] = result
                    return result
        raise AdjustmentError(f"{security} 无法取得 {event_date} 除权前的实际交易日收盘")

    def _adjust_with_events(
        self,
        xt: Any,
        security: str,
        raw_df: pd.DataFrame,
        fq: str,
        pre_factor_ref_date: Optional[Union[str, datetime, Date]],
    ) -> pd.DataFrame:
        """对未复权行情做事件复权，返回新表；口径与大QMT适配器、聚宽一致。

        - pre：以 pre_factor_ref_date（默认今天）为基准日，基准日价格等于真实价；
        - post：以上市日为固定原点（与 big_qmt 一致），不使用 pre_factor_ref_date；
        - OHLC 乘因子后按最小变动价位舍入，volume 除以因子取整（与 adjust_bars 一致）；
          preClose 若存在按同一因子换算；停牌等缺值保持缺值。
        """
        from ..qmt_adjustment import AdjustmentError, adjust_bars

        if raw_df.empty:
            return raw_df
        if not isinstance(raw_df.index, pd.DatetimeIndex):
            raise AdjustmentError("复权行情必须使用 DatetimeIndex")
        local_index = (
            raw_df.index.tz_convert("Asia/Shanghai")
            if raw_df.index.tz is not None
            else raw_df.index
        )
        first_day = local_index[0].date()
        last_day = local_index[-1].date()
        if fq == "pre":
            if pre_factor_ref_date is None or pre_factor_ref_date == "":
                anchor = self._adjust_today()
            else:
                anchor = pd.Timestamp(pre_factor_ref_date).date()
            reference_date, post_origin = anchor, None
        else:
            listing = self._listing_date(xt, security) or self._POST_ORIGIN_FALLBACK
            anchor = min(listing, first_day)
            reference_date, post_origin = None, anchor
        lower = min(first_day, anchor)
        upper = max(last_day, anchor)
        events = []
        if lower < upper:
            for event in self._fetch_adjustment_events(xt, security, lower, upper):
                close, close_day = self._event_previous_close(
                    xt, security, Date.fromisoformat(event["date"])
                )
                event["previous_close"] = close
                event["previous_close_date"] = close_day.isoformat()
                events.append(event)

        columns = [col for col in self._ADJUST_COLUMNS if col in raw_df.columns]
        values = raw_df[columns].astype(float)
        missing = values.isna()
        decimals = self._event_price_decimals(xt, security)
        adjusted = adjust_bars(
            values.fillna(0.0),
            events,
            fq=fq,
            price_decimals=decimals,
            reference_date=reference_date,
            post_origin_date=post_origin,
            event_coverage_start=lower,
            event_coverage_end=upper,
            events_complete=True,
            include_factor=True,
        )
        df = raw_df.copy()
        for col in columns:
            df[col] = adjusted[col].mask(missing[col])
        df["factor"] = adjusted["factor"]
        for extra_price in ("preClose", "pre_close", "high_limit", "low_limit"):
            if extra_price in df.columns:
                df[extra_price] = (df[extra_price].astype(float) * adjusted["factor"]).round(
                    decimals
                )
        return df

    def _attach_event_cumulative_factor(
        self,
        xt: Any,
        security: str,
        raw_df: pd.DataFrame,
    ) -> pd.DataFrame:
        """在 fq=None 且请求 factor 时，按事件派生单调递增累计后复权因子，不修改原始价格。"""
        if raw_df.empty:
            return raw_df
        post_df = self._adjust_with_events(xt, security, raw_df, "post", None)
        df = raw_df.copy()
        df["factor"] = post_df["factor"]
        return df

    # ------------------------ 交易日/基础信息 ------------------------
    def get_trade_days(
        self,
        start_date: Optional[Union[str, datetime]] = None,
        end_date: Optional[Union[str, datetime]] = None,
        count: Optional[int] = None,
    ) -> List[datetime]:
        kwargs = {"start_date": start_date, "end_date": end_date, "count": count}

        def _fetch(kw: Dict[str, Any]) -> List[datetime]:
            xt = self._ensure_xtdata()
            start_str = self._format_time(kw.get("start_date"), "1d")
            end_str = self._format_time(kw.get("end_date"), "1d")
            data = xt.get_trading_dates(
                self.market, start_time=start_str, end_time=end_str, count=kw.get("count", -1) or -1
            )
            # 注意：QMT 返回的时间戳是北京时间（本地时区），需要使用 fromtimestamp 而不是 pd.to_datetime
            # pd.to_datetime(unit='ms') 会当作 UTC 时间处理，导致日期偏移
            from datetime import datetime as dt

            return [dt.fromtimestamp(ts / 1000.0) for ts in data]

        return self._cache.cached_call("get_trade_days", kwargs, _fetch, result_type="list_date")

    def get_trade_day(self, security: Union[str, List[str]], query_dt: Union[str, datetime]) -> Any:
        try:
            trade_days = self.get_trade_days(end_date=query_dt, count=1)
        except Exception:
            trade_days = []
        if not trade_days:
            last_day = None
        else:
            last_value = trade_days[-1]
            try:
                last_day = pd.to_datetime(last_value).date()
            except Exception:
                last_day = last_value
        if isinstance(security, (list, tuple, set)):
            securities = list(security)
        else:
            securities = [security]
        return {str(sec): last_day for sec in securities}

    def get_all_securities(
        self,
        types: Union[str, List[str]] = "stock",
        date: Optional[Union[str, datetime]] = None,
    ) -> pd.DataFrame:
        if isinstance(types, str):
            types = [types]
        normalized_types = tuple(self._normalize_requested_security_type(item) for item in types)
        kwargs = {"types": normalized_types, "date": date}

        def _fetch(kw: Dict[str, Any]) -> Dict[str, Any]:
            xt = self._ensure_xtdata()
            sectors = {"stock": "沪深A股", "etf": "沪深ETF", "index": "沪深指数"}
            rows = []
            resolved_types = []
            for requested_type in kw["types"]:
                resolved = self._resolve_sector_type(requested_type)
                if resolved and resolved not in resolved_types:
                    resolved_types.append(resolved)
            for sector_type, result_type in resolved_types:
                sector = sectors.get(sector_type)
                if not sector:
                    continue
                codes = xt.get_stock_list_in_sector(sector)
                for code in codes:
                    info = xt.get_instrument_detail(code)
                    if not info or not isinstance(info, dict):
                        rows.append(
                            {
                                "ts_code": code,
                                "display_name": code,
                                "name": code,
                                "start_date": None,
                                "end_date": None,
                                "type": result_type,
                            }
                        )
                        continue
                    rows.append(
                        {
                            "ts_code": code,
                            "display_name": info.get("InstrumentName", code),
                            "name": info.get("InstrumentID", code),
                            "start_date": pd.to_datetime(info.get("OpenDate"), errors="coerce"),
                            "end_date": pd.to_datetime(info.get("ExpireDate"), errors="coerce"),
                            "type": result_type,
                        }
                    )
            if not rows:
                return {}
            df = pd.DataFrame(rows).drop_duplicates("ts_code").set_index("ts_code")
            return df.to_dict(orient="index")

        data = self._cache.cached_call(
            "get_all_securities", kwargs, _fetch, result_type="list_dict"
        )
        if not data:
            return pd.DataFrame(columns=["display_name", "name", "start_date", "end_date", "type"])
        df = pd.DataFrame.from_dict(data, orient="index")
        if not df.empty:
            df["qmt_code"] = df.index
            jq_codes = [self._to_jq_code(code) for code in df.index]
            df.index = jq_codes
        df["start_date"] = pd.to_datetime(df["start_date"])
        df["end_date"] = pd.to_datetime(df["end_date"])
        return df

    def get_index_stocks(
        self, index_symbol: str, date: Optional[Union[str, datetime]] = None
    ) -> List[str]:
        if date is not None:
            logger.warning("MiniQMT 的 get_index_stocks 不支持历史日期，已忽略 date=%s，仅返回最新成分股", date)
        # QMT 只返回最新权重，date 不参与缓存键，避免历史日期导致永久缓存
        kwargs = {"index_symbol": index_symbol, "date": None}

        def _fetch(kw: Dict[str, Any]) -> List[str]:
            xt = self._ensure_xtdata()
            normalized_symbol = self._normalize_security_code(kw["index_symbol"])
            if self.index_weight_auto_download and hasattr(xt, "download_index_weight"):
                try:
                    xt.download_index_weight()
                except Exception:
                    pass
            if hasattr(xt, "get_index_weight"):
                data = xt.get_index_weight(normalized_symbol)
                if data:
                    if isinstance(data, dict):
                        codes = list(data.keys())
                    elif isinstance(data, (list, tuple, set)):
                        codes = list(data)
                    elif hasattr(data, "keys"):
                        try:
                            codes = list(data.keys())
                        except Exception:
                            codes = []
                    elif hasattr(data, "index"):
                        try:
                            codes = list(data.index)
                        except Exception:
                            codes = []
                    else:
                        codes = []
                    return [self._to_jq_code(code) for code in codes if code]
            return []

        return self._cache.cached_call("get_index_stocks", kwargs, _fetch, result_type="list_str")

    def get_security_info(
        self,
        security: str,
        date: Optional[Union[str, datetime]] = None,
    ) -> Dict[str, Any]:
        xt = self._ensure_xtdata()
        _ = date
        normalized = self._normalize_security_code(security)
        detected_type = self._detect_instrument_type(xt, normalized)
        try:
            info = xt.get_instrument_detail(normalized)
        except Exception:
            info = None
        jq_code = self._to_jq_code(normalized)
        if not info or not isinstance(info, dict):
            return {
                "display_name": jq_code,
                "name": jq_code,
                "start_date": None,
                "end_date": None,
                "type": detected_type or "stock",
                "subtype": None,
                "parent": None,
                "code": jq_code,
                "qmt_code": normalized,
            }
        start = self._to_date(info.get("OpenDate"))
        end = self._to_date(info.get("ExpireDate"))
        if end is None:
            end = Date(2200, 1, 1)
        return {
            "display_name": info.get("InstrumentName") or jq_code,
            "name": info.get("InstrumentID") or jq_code.split(".", 1)[0],
            "start_date": start,
            "end_date": end,
            "type": detected_type or "stock",
            "subtype": None,
            "parent": None,
            "code": jq_code,
            "qmt_code": normalized,
        }

    # ------------------------ Live 快照 ------------------------
    def _read_live_snapshot(self, security: str) -> Dict[str, Any]:
        """读取并验证一份带权威源时间的 MiniQMT 实时快照。

        Args:
            security: 聚宽或 QMT 格式证券代码。

        Returns:
            Dict[str, Any]: 已通过价格、时间与新鲜度校验的原始快照摘要。

        Raises:
            RuntimeError: 行情缺失、价格非法、时间非法或未来时抛出稳定错误码。

        Side Effects:
            通过本机 xtdata 读取一次实时行情，不写文件、不做历史数据回退。
        """

        xt = self._ensure_xtdata()
        code = self._normalize_security_code(security)
        tick_map = xt.get_full_tick([code])
        tick = tick_map.get(code) if isinstance(tick_map, dict) else None
        if not isinstance(tick, dict):
            raise RuntimeError("MINIQMT_LIVE_NO_TICK")

        raw_price = tick.get("lastPrice")
        try:
            last_price = float(raw_price)
        except (TypeError, ValueError) as exc:
            raise RuntimeError("MINIQMT_LIVE_PRICE_INVALID") from exc
        raw_last_price = last_price
        last_price_source = "last_trade"
        if not math.isfinite(last_price) or last_price <= 0:
            # 停牌时原生行情的最新价可能为 0；仅在状态码明确为停牌时，用昨收作参考价，
            # 并标明来源，不伪造成交价或新的源时间。其他零价仍按非法价格拒绝。
            reference = self._halted_reference_price(tick)
            if reference is None:
                raise RuntimeError("MINIQMT_LIVE_PRICE_INVALID")
            last_price = reference
            last_price_source = "pre_close"

        raw_time = tick.get("time")
        if raw_time in (None, ""):
            raise RuntimeError("MINIQMT_LIVE_TIMESTAMP_MISSING")
        try:
            source_time = (
                pd.to_datetime(raw_time, unit="ms", utc=True)
                .tz_convert("Asia/Shanghai")
                .to_pydatetime()
            )
        except Exception as exc:
            raise RuntimeError("MINIQMT_LIVE_TIMESTAMP_INVALID") from exc
        received_time = datetime.now(source_time.tzinfo)
        age_seconds = (received_time - source_time).total_seconds()
        if age_seconds < -2.0:
            raise RuntimeError("MINIQMT_LIVE_TIMESTAMP_FUTURE")

        return {
            "code": code,
            "tick": tick,
            "last_price": last_price,
            "raw_last_price": raw_last_price if math.isfinite(raw_last_price) else 0.0,
            "last_price_source": last_price_source,
            "source_time": source_time,
            "received_time": received_time,
            "age_seconds": max(age_seconds, 0.0),
            "event_stale": age_seconds > self.max_live_age_seconds,
            "feed_health": {
                "status": "healthy",
                "query_succeeded": True,
                "transport": "xtdata.get_full_tick",
            },
            "source": "windows_miniqmt_xtdata",
        }

    _HALTED_OPEN_INT = (1, 17, 20)  # 停牌、临时停牌、暂停交易至闭市

    @classmethod
    def _halted_reference_price(cls, tick: Dict[str, Any]) -> Optional[float]:
        """停牌快照的参考价：仅当 openInt 明确为停牌且昨收为有限正数时返回昨收，否则 None。"""

        try:
            if int(tick.get("openInt")) not in cls._HALTED_OPEN_INT:
                return None
            reference = float(tick.get("lastClose"))
        except (TypeError, ValueError):
            return None
        if not math.isfinite(reference) or reference <= 0:
            return None
        return reference

    def get_live_current(self, security: str) -> Dict[str, Any]:
        """返回带源时间和新鲜度证明的实盘当前快照。

        Args:
            security: 聚宽或 QMT 格式证券代码。

        Returns:
            Dict[str, Any]: 最新价、涨跌停、停牌状态和源时间审计字段。

        Raises:
            RuntimeError: 实时快照缺失、非法或源时间明显未来时抛出。

        Side Effects:
            读取一次本机 xtdata 快照及证券详情，不回退到分钟线或本机伪时间。
        """
        snapshot = self._read_live_snapshot(security)
        xt = self._ensure_xtdata()
        code = snapshot["code"]
        tick = snapshot["tick"]
        info = xt.get_instrument_detail(code)
        high_limit = float(info.get("UpStopPrice") or 0.0) if isinstance(info, dict) else 0.0
        low_limit = float(info.get("DownStopPrice") or 0.0) if isinstance(info, dict) else 0.0
        paused = False
        try:
            open_int = tick.get("openInt")
            if open_int is not None:
                # 0, 10 - 默认为未知
                # 1 - 停牌
                # 11 - 开盘前S
                # 12 - 集合竞价时段C
                # 13 - 连续交易T
                # 14 - 休市B
                # 15 - 闭市E
                # 16 - 波动性中断V
                # 17 - 临时停牌P
                # 18 - 收盘集合竞价U
                # 19 - 盘中集合竞价M
                # 20 - 暂停交易至闭市N
                # 21 - 获取字段异常
                # 22 - 盘后固定价格行情
                # 23 - 盘后固定价格行情完毕

                # 状态码	含义	是否真正"停牌"？
                # 1	停牌	✅ 是
                # 11	开盘前S	❌ 不是停牌，只是未开盘
                # 12	集合竞价时段C	❌ 不是停牌，可以挂单
                # 13	连续交易T	❌ 正常交易
                # 14	休市B	❌ 午休，不是停牌
                # 15	闭市E	❌ 已收盘，不是停牌
                # 16	波动性中断V	⚠️ 临时中断
                # 17	临时停牌P	✅ 是
                # 18	收盘集合竞价U	❌ 可以交易
                # 19	盘中集合竞价M	❌ 可以交易
                # 20	暂停交易至闭市N	✅ 是
                # 22	盘后固定价格行情	❌ 可以交易
                # paused = (int(open_int) != 13)
                # 更准确的写法应该是：
                paused = int(open_int) in (1, 17, 20)  # 或加上 16
        except Exception:
            pass
        return {
            "security": self._to_jq_code(code),
            "last_price": snapshot["last_price"],
            "high_limit": high_limit,
            "low_limit": low_limit,
            "paused": paused or snapshot["last_price_source"] == "pre_close",
            "raw_last_price": snapshot["raw_last_price"],
            "last_price_source": snapshot["last_price_source"],
            "source_time": snapshot["source_time"],
            "received_time": snapshot["received_time"],
            "query_completed_time": snapshot["received_time"],
            "age_seconds": snapshot["age_seconds"],
            "event_stale": snapshot["event_stale"],
            "feed_health": snapshot["feed_health"],
            "bid_price1": self._first_level_price(tick, "bidPrice", "bid_price1"),
            "ask_price1": self._first_level_price(tick, "askPrice", "ask_price1"),
            "source": snapshot["source"],
        }

    @staticmethod
    def _first_level_price(
        tick: Dict[str, Any], array_name: str, scalar_name: str
    ) -> Optional[float]:
        """读取一档盘口价格并把缺失或非法值保留为 None。

        Args:
            tick: MiniQMT 原始 tick 字典。
            array_name: QMT 档位数组字段名。
            scalar_name: 兼容的一档标量字段名。

        Returns:
            Optional[float]: 正有限的一档价格；不可用时返回 None。
        """

        raw = tick.get(scalar_name)
        levels = tick.get(array_name)
        if raw in (None, "") and isinstance(levels, (list, tuple)) and levels:
            raw = levels[0]
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return None
        return value if math.isfinite(value) and value > 0 else None

    def _get_xt_split_dividend(
        self,
        security: str,
        start_date: Optional[Union[str, datetime, Date]],
        end_date: Optional[Union[str, datetime, Date]],
    ) -> List[Dict[str, Any]]:
        """输入证券与范围，返回事件列表；复用当天同范围成功结果，SDK异常不缓存。"""
        xt = self._ensure_xtdata()
        start_str = self._format_time(start_date, "1d")
        end_str = self._format_time(end_date, "1d")
        key = security
        request = (start_str, end_str)
        hit, cached = self._adjustment_cache.get(key, request)
        if hit:
            return cached
        try:
            df = xt.get_divid_factors(
                stock_code=security,
                start_time=start_str,
                end_time=end_str,
            )
        except TypeError:
            # 老接口签名不含 keyword
            df = xt.get_divid_factors(security, start_str or "", end_str or "")
        except Exception:
            return []

        if df is None:
            return []
        if len(df) == 0:
            self._adjustment_cache.put(key, [], request)
            return []

        df = df.copy()
        if "time" in df.columns:
            event_dt = pd.to_datetime(df["time"].astype("int64"), unit="ms", utc=True)
        else:
            event_dt = pd.to_datetime(df.index, errors="coerce", utc=True)
        # 统一转到沪深时区再取日期，避免跨日偏差
        if isinstance(event_dt, pd.Series):
            # Series 需要通过 dt 访问器完成时区转换与去除
            localized_dt = event_dt.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)
            df["event_date"] = localized_dt.dt.date
        else:
            # DatetimeIndex 直接转换后再构造成 Series，便于统一使用 dt 接口
            localized_index = event_dt.tz_convert("Asia/Shanghai").tz_localize(None)
            df["event_date"] = pd.Series(localized_index, index=df.index).dt.date
        df.dropna(subset=["event_date"], inplace=True)

        start_date_obj = self._to_date(start_date)
        end_date_obj = self._to_date(end_date)
        if start_date_obj:
            df = df[df["event_date"] >= start_date_obj]
        if end_date_obj:
            df = df[df["event_date"] <= end_date_obj]

        if df.empty:
            return []

        # 判断证券类型：覆盖沪市 5xxxxx 与深市 15/16/18xxxx 场内基金/ETF
        code_only = security.split(".")[0] if "." in security else security
        is_fund = code_only.startswith(("5", "15", "16", "18")) and len(code_only) == 6

        events: List[Dict[str, Any]] = []
        for _, row in df.iterrows():
            # xtquant 字段：interest(现金股利)、stockGift(送股)、stockBonus(转增)、allotNum(配股)
            # 注意：配股属于付费认购，不能计入账户免费送转持仓倍数 scale_factor；
            # 配股比例与配股价单独保留在 rights_issue_ratio / rights_issue_price 字段中。
            interest_raw = float(row.get("interest", 0.0) or 0.0)
            stock_gift_raw = float(row.get("stockGift", 0.0) or 0.0)
            stock_bonus_raw = float(row.get("stockBonus", 0.0) or 0.0)
            allot_num_raw = float(row.get("allotNum", 0.0) or 0.0)
            allot_price_val = row.get("allotPrice")
            allot_price_raw = (
                float(allot_price_val)
                if allot_price_val is not None and not pd.isna(allot_price_val)
                else 0.0
            )
            scale = 1.0 + stock_gift_raw + stock_bonus_raw

            if is_fund:
                # 基金/ETF：per_base=1，直接使用原始值（每1份派息）
                per_base = 1
                bonus_pre_tax = interest_raw
            else:
                # 股票：per_base=10，需要将 QMT 的"每1股"口径乘以10转换为"每10股"
                per_base = 10
                bonus_pre_tax = interest_raw * 10.0

            events.append(
                {
                    "security": security,
                    "date": row["event_date"],
                    "security_type": "fund" if is_fund else "stock",
                    "scale_factor": float(scale),
                    "bonus_pre_tax": float(bonus_pre_tax),
                    "per_base": per_base,
                    "rights_issue_ratio": float(allot_num_raw),
                    "rights_issue_price": float(allot_price_raw),
                }
            )
        self._adjustment_cache.put(key, events, request)
        return events

    # ------------------------ 分红 / 拆分 ------------------------
    def get_split_dividend(
        self,
        security: str,
        start_date: Optional[Union[str, datetime, Date]] = None,
        end_date: Optional[Union[str, datetime, Date]] = None,
    ) -> List[Dict[str, Any]]:
        kwargs = {"security": security, "start_date": start_date, "end_date": end_date}

        def _fetch(kw: Dict[str, Any]) -> List[Dict[str, Any]]:
            template_security = kw["security"]
            normalized_security = self._normalize_security_code(template_security)
            events = self._get_xt_split_dividend(
                normalized_security,
                start_date=kw.get("start_date"),
                end_date=kw.get("end_date"),
            )
            standardized = [self._standardize_event(event) for event in events]
            if not standardized:
                return []
            adapted: List[Dict[str, Any]] = []
            for event in standardized:
                converted = dict(event)
                converted["security"] = self._format_like_template(
                    event["security"],
                    template_security,
                )
                adapted.append(converted)
            return adapted

        return self._cache.cached_call(
            "get_split_dividend", kwargs, _fetch, result_type="list_dict"
        )
