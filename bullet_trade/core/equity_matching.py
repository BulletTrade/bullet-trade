"""作者：BruceLee。股票/ETF bar 回测的限价挂单与无未来函数成交证据。

输入：BacktestEngine、订单、当时行情与已完成 bar；输出：订单状态、
Trade 和账户更新。由 engine 驱动，订单撤销 API 释放冻结资源。
仅用于历史 bar 回测，不接券商；1m/5m 每笔委托独立按当前已完成 bar 成交量限量，
同一笔委托在同根 bar 及同日开盘窗内不重复吃量，不借用当日全天量。
日频开盘仅使用届时可知的集合竞价或日线开盘价配合严格前日量；日频收盘
优先使用 15:00 分钟 bar，无分钟时回退当日已完成日线收盘价量。
时间缺失、未来、过期、零量及明确停牌不成交。
"""

import math

import pandas as pd

from .models import OrderStatus, Position, Trade
from .exceptions import BacktestDataError
from .orderbook_matching import is_star_market
from .settings import get_settings

__all__ = ["EquityLimitBook"]


class EquityLimitBook:
    """管理同日限价挂单及资源；协作engine，保存原限价、余量与每单撮合时刻。"""

    def __init__(self, engine):
        """输入所属回测引擎，建立空订单簿；无返回，不读取外部数据。"""
        self.engine = engine
        self.pending = {}
        self.states = {}
        self.clock = None
        self.bars = {}
        self.volume_day = None
        self.daily_volumes = {}
        self.prior_volume_day = None
        self.prior_daily_volumes = {}

    def has_intraday_minute_pending(self):
        """判断是否存在需要盘中分钟时钟驱动复检的挂单。

        Returns:
            bool: 若存在非纯日线开盘挂单（daily_open_pending 为假）返回 True，否则 False。
        """
        return any(
            not (self.states.get(order_id) or {}).get("daily_open_pending")
            for order_id in self.pending
        )

    def has_daily_open_pending(self):
        """判断当前是否存在纯日线开盘挂入的未完结限价挂单。

        Returns:
            bool: 若存在任一 daily_open_pending 为真的挂单返回 True，否则 False。
        """
        return any(
            bool((self.states.get(order_id) or {}).get("daily_open_pending"))
            for order_id in self.pending
        )

    def bar(self, security, now, fq):
        """读取当前已完成撮合 bar；输入代码/时刻/复权，返回价量字典或 None，缓存本时刻。"""
        from .engine import api_get_price

        if now != self.clock:
            self.clock = now
            self.bars.clear()
        if security in self.bars:
            return self.bars[security]
        result = None
        moment = pd.Timestamp(now)
        is_daily_freq = self.engine._is_daily_backtest_frequency(
            getattr(self.engine, "frequency", None)
        )
        is_daily_open_window = (
            is_daily_freq
            and pd.Timestamp("09:25").time() <= moment.time() < pd.Timestamp("09:31").time()
        )
        # 日频开盘窗口无论有无分钟表均只使用届时可知的集合竞价或日线开盘，不读取 09:31 首分钟与日终量
        if is_daily_open_window:
            result = self._open_window_bar(security, now)
            self.bars[security] = result
            return result
        is_daily_close_window = is_daily_freq and moment.time() == pd.Timestamp("15:00").time()
        if is_daily_close_window:
            result = self._close_window_bar(security, now, fq)
            self.bars[security] = result
            return result
        bar_freq = "5m" if getattr(self.engine, "is_5m_backtest", lambda: False)() else "minute"
        try:
            frame = api_get_price(
                security=security,
                end_date=now,
                frequency=bar_freq,
                fields=["close", "high", "low", "volume"],
                count=1,
                fq=fq,
            )
            if not frame.empty:
                row = frame.iloc[-1]
                stamp = row.get("time")
                if stamp is None and isinstance(frame.index, pd.DatetimeIndex):
                    stamp = frame.index[-1]
                stamp = pd.Timestamp(stamp)
                price, volume = float(row["close"]), float(row["volume"])
                if (
                    stamp == pd.Timestamp(now)
                    and math.isfinite(price)
                    and price > 0
                    and math.isfinite(volume)
                    and volume >= 0
                ):
                    result = {
                        "price": price,
                        "volume": int(volume),
                        "high": row.get("high"),
                        "low": row.get("low"),
                        "paused": row.get("paused", False) == 1,
                    }
        except Exception:
            self.engine._raise_if_backtest_data_error()
        self.bars[security] = result
        return result

    def _select_visible_call_auction_row(self, auc_frame, security, moment):
        """按证券代码、当日日期与当前可见时点筛选早盘集合竞价行，拒绝同日未来尾盘竞价。

        Args:
            auc_frame: provider.get_call_auction 返回的 DataFrame。
            security: 目标证券代码。
            moment: 当前撮合时刻（pd.Timestamp，位于 09:25～09:31 之间）。

        Returns:
            Optional[pd.Series]: 符合证券、当日且不晚于当前时刻的最新一条有效竞价记录；
                若无可见早盘竞价行（例如仅含同日 15:00 尾盘竞价），返回 None。
        """
        if not isinstance(auc_frame, pd.DataFrame) or auc_frame.empty:
            return None
        df = auc_frame
        for code_col in ("canonical_code", "code"):
            if code_col in df.columns:
                df = df[df[code_col].astype(str) == str(security)]
                break
        if df.empty:
            return None

        day_str = moment.strftime("%Y-%m-%d")
        has_trade_date = "trade_date" in df.columns
        if has_trade_date:
            df = df[df["trade_date"].astype(str).str[:10] == day_str]
            if df.empty:
                return None

        time_col = None
        for candidate in ("trade_time", "time", "datetime"):
            if candidate in df.columns:
                time_col = candidate
                break

        visible_pairs = []
        open_cutoff = pd.Timestamp("09:31").time()
        for idx, row in df.iterrows():
            raw_ts = row[time_col] if time_col is not None else (
                idx if isinstance(df.index, pd.DatetimeIndex) else None
            )
            if raw_ts is None or (isinstance(raw_ts, float) and math.isnan(raw_ts)) or pd.isna(raw_ts):
                if has_trade_date:
                    visible_pairs.append((pd.Timestamp(moment.date()), row))
                continue
            raw_str = str(raw_ts).strip()
            try:
                ts = pd.Timestamp(raw_ts)
            except Exception:
                continue
            if pd.isna(ts) or ts.date() != moment.date():
                continue
            is_date_only = (
                len(raw_str) <= 10
                or (
                    ts.hour == 0
                    and ts.minute == 0
                    and ts.second == 0
                    and ts.microsecond == 0
                    and "00:00" not in raw_str
                )
            )
            if is_date_only:
                visible_pairs.append((pd.Timestamp(moment.date()), row))
                continue
            if ts <= moment and ts.time() < open_cutoff:
                visible_pairs.append((ts, row))

        if not visible_pairs:
            return None
        visible_pairs.sort(key=lambda item: item[0])
        return visible_pairs[-1][1]

    def _open_window_bar(self, security, now):
        """解析日频回测开盘窗口（09:25～09:31 前）届时可知撮合依据。

        仅使用届时可知数据，严禁读取 09:31 才形成的首分钟高低量与当日日终成交量：
        1. 若数据源提供当日官方集合竞价（call_auction）且存在符合证券、当日及可见时点的有效记录，优先使用竞价价与竞价量；
        2. 否则直接读取当日日线开盘价与停牌状态（open/paused），配合严格前一交易日成交量限量。
        非日频或非开盘窗口返回 None。
        """
        if not self.engine._is_daily_backtest_frequency(getattr(self.engine, "frequency", None)):
            return None
        moment = pd.Timestamp(now)
        if not (pd.Timestamp("09:25").time() <= moment.time() < pd.Timestamp("09:31").time()):
            return None
        from .engine import get_data_provider

        provider = get_data_provider()
        day_str = moment.strftime("%Y-%m-%d")

        # 1. 优先读取当日官方集合竞价（严格按证券、当日、<= 当前可见时刻过滤，拒收 15:00 尾盘竞价）
        get_auction = getattr(provider, "get_call_auction", None)
        if callable(get_auction):
            try:
                auc_frame = get_auction(security, start_date=day_str, end_date=day_str)
                auc_row = self._select_visible_call_auction_row(auc_frame, security, moment)
                if auc_row is not None:
                    auc_price = float(auc_row.get("current", 0.0) or 0.0)
                    auc_vol = float(auc_row.get("volume", 0.0) or 0.0)
                    if (
                        math.isfinite(auc_price)
                        and auc_price > 0
                        and math.isfinite(auc_vol)
                        and auc_vol >= 0
                    ):
                        return {
                            "price": auc_price,
                            "volume": int(auc_vol),
                            "high": auc_price,
                            "low": auc_price,
                            "paused": False,
                            "open_window": True,
                            "from_call_auction": True,
                        }
            except Exception:
                pass

        # 2. 无集合竞价时直接读取当日日线开盘价与停牌状态（不请求 high/low/close/volume）
        try:
            try:
                day_frame = provider.get_price(
                    security=security,
                    start_date=day_str,
                    end_date=day_str,
                    frequency="daily",
                    fields=["open", "paused"],
                    fq=None,
                    skip_paused=False,
                )
            except KeyError:
                day_frame = provider.get_price(
                    security=security,
                    start_date=day_str,
                    end_date=day_str,
                    frequency="daily",
                    fields=["open"],
                    fq=None,
                    skip_paused=False,
                )
            if isinstance(day_frame, pd.DataFrame) and not day_frame.empty:
                d_row = day_frame.iloc[-1]
                d_stamp = d_row.get("time")
                if d_stamp is None and isinstance(day_frame.index, pd.DatetimeIndex):
                    d_stamp = day_frame.index[-1]
                d_price = float(d_row.get("open", 0.0) or 0.0)
                d_paused = bool(d_row.get("paused", False)) if "paused" in d_row else False
                same_day = d_stamp is None or pd.Timestamp(d_stamp).date() == moment.date()
                if same_day and not d_paused and math.isfinite(d_price) and d_price > 0:
                    return {
                        "price": d_price,
                        "volume": None,
                        "high": d_price,
                        "low": d_price,
                        "paused": False,
                        "open_window": True,
                        "from_daily_open": True,
                    }
        except Exception as exc:
            self.engine._raise_if_backtest_data_error()
            if self.engine.strict_data:
                failure = BacktestDataError(
                    f"Required daily open unavailable: security={security}, time={now}"
                )
                self.engine.context._backtest_data_error = failure
                raise failure from exc
        return None

    def _close_window_bar(self, security, now, fq):
        """解析日频回测收盘时刻（15:00）的撮合依据。

        Args:
            security: 标的代码。
            now: 当前收盘时刻（15:00:00）。
            fq: 复权口径。

        Returns:
            Optional[Dict[str, Any]]: 优先返回当日 15:00 分钟 bar；无分钟表时回退当日
                已完成日线收盘价、成交量与停牌状态。读取失败且 strict_data=True 时抛 BacktestDataError。
        """
        if not self.engine._is_daily_backtest_frequency(getattr(self.engine, "frequency", None)):
            return None
        moment = pd.Timestamp(now)
        if moment.time() != pd.Timestamp("15:00").time():
            return None
        from .engine import get_data_provider

        provider = get_data_provider()
        # 1. 若本地存在 15:00 尾盘分钟 bar，优先按尾盘分钟价量撮合（失败不置位全局故障）
        try:
            frame = provider.get_price(
                security=security,
                start_date=now,
                end_date=now,
                frequency="minute",
                fields=["close", "high", "low", "volume"],
                fq=fq,
                skip_paused=False,
            )
            if isinstance(frame, pd.DataFrame) and not frame.empty:
                row = frame.iloc[-1]
                stamp = row.get("time")
                if stamp is None and isinstance(frame.index, pd.DatetimeIndex):
                    stamp = frame.index[-1]
                price, volume = float(row["close"]), float(row["volume"])
                if (
                    stamp is not None
                    and pd.Timestamp(stamp) == moment
                    and math.isfinite(price)
                    and price > 0
                    and math.isfinite(volume)
                    and volume >= 0
                ):
                    return {
                        "price": price,
                        "volume": int(volume),
                        "high": row.get("high"),
                        "low": row.get("low"),
                        "paused": row.get("paused", False) == 1,
                        "close_window": True,
                    }
        except Exception:
            pass

        # 2. 纯日线无分钟时，15:00 当日日线已收盘完成，回退读取当日 close/volume/paused
        day_str = moment.strftime("%Y-%m-%d")
        try:
            try:
                day_frame = provider.get_price(
                    security=security,
                    start_date=day_str,
                    end_date=day_str,
                    frequency="daily",
                    fields=["close", "volume", "paused"],
                    fq=None,
                    skip_paused=False,
                )
            except KeyError:
                day_frame = provider.get_price(
                    security=security,
                    start_date=day_str,
                    end_date=day_str,
                    frequency="daily",
                    fields=["close", "volume"],
                    fq=None,
                    skip_paused=False,
                )
            if isinstance(day_frame, pd.DataFrame) and not day_frame.empty:
                d_row = day_frame.iloc[-1]
                d_stamp = d_row.get("time")
                if d_stamp is None and isinstance(day_frame.index, pd.DatetimeIndex):
                    d_stamp = day_frame.index[-1]
                d_price = float(d_row.get("close", 0.0) or 0.0)
                d_vol = float(d_row.get("volume", 0.0) or 0.0)
                d_paused = bool(d_row.get("paused", False)) if "paused" in d_row else False
                same_day = d_stamp is None or pd.Timestamp(d_stamp).date() == moment.date()
                if (
                    same_day
                    and math.isfinite(d_price)
                    and d_price > 0
                    and math.isfinite(d_vol)
                    and d_vol >= 0
                ):
                    return {
                        "price": d_price,
                        "volume": int(d_vol),
                        "high": d_price,
                        "low": d_price,
                        "paused": d_paused,
                        "close_window": True,
                        "from_daily_close": True,
                    }
        except Exception as exc:
            self.engine._raise_if_backtest_data_error()
            if self.engine.strict_data:
                failure = BacktestDataError(
                    f"Required daily close unavailable: security={security}, time={now}"
                )
                self.engine.context._backtest_data_error = failure
                raise failure from exc
        return None

    def volume_limit(self, volume):
        """输入原始成交量，返回每笔比例限额；非法比例抛ValueError，不修改状态。"""
        ratio = float(get_settings().options.get("order_volume_ratio", 1.0))
        if not math.isfinite(ratio) or ratio < 0:
            raise ValueError("order_volume_ratio必须是非负有限数")
        return int(volume * ratio)

    def daily_volume(self, security, now):
        """输入代码和撮合时刻，返回当日原始总量或None；仅内部读provider并按日缓存。"""
        from .engine import get_data_provider

        if self.volume_day != now.date():
            self.volume_day = now.date()
            self.daily_volumes.clear()
        if security in self.daily_volumes:
            return self.daily_volumes[security]
        try:
            frame = get_data_provider().get_price(
                security=security,
                start_date=now.replace(hour=0, minute=0, second=0, microsecond=0),
                end_date=now.replace(hour=15, minute=0, second=0, microsecond=0),
                frequency="daily",
                fields=["volume"],
                fq=None,
                skip_paused=False,
            )
            if frame.empty:
                raise ValueError("当日成交量为空")
            row = frame.iloc[-1]
            stamp = pd.Timestamp(row.get("time", frame.index[-1]))
            volume = float(row["volume"])
            if stamp.date() == now.date() and math.isfinite(volume) and volume >= 0:
                self.daily_volumes[security] = int(volume)
                return int(volume)
            raise ValueError("当日成交量日期错误或数值无效")
        except Exception as exc:
            self.engine._raise_if_backtest_data_error()
            if self.engine.strict_data:
                failure = BacktestDataError(
                    f"Required daily volume unavailable: security={security}, time={now}"
                )
                self.engine.context._backtest_data_error = failure
                raise failure from exc
        return None

    def prior_daily_volume(self, security, now):
        """读取紧邻当前交易日的严格前一交易日原始成交量，按日缓存。

        Args:
            security: 标的代码。
            now: 当前撮合时刻。

        Returns:
            Tuple[Optional[int], str]: (前一交易日原始成交量, 状态标识)，
                状态取值为 'ok' / 'no_prior_history' / 'read_error'。
                绝不回溯借用更早交易日、当日或未来数据。

        Raises:
            BacktestDataError: strict_data=True 且读取严格前一交易日成交量发生接口/数据故障时抛出。
        """
        from .engine import get_data_provider, get_security_info

        today = now.date()
        if self.prior_volume_day != today:
            self.prior_volume_day = today
            self.prior_daily_volumes.clear()
        if security in self.prior_daily_volumes:
            return self.prior_daily_volumes[security]

        # 1. 上市首日或早于上市日天然不存在前一交易日历史，不依赖前日日历查询
        try:
            sec_info = get_security_info(security)
            list_date = sec_info.get("start_date") if isinstance(sec_info, dict) else None
            if list_date is not None and pd.Timestamp(list_date).date() >= today:
                result = (None, "no_prior_history")
                self.prior_daily_volumes[security] = result
                return result
        except Exception:
            pass

        # 2. 定位严格前一交易日；若第一交易日前 get_trade_days 曾抛异常，绝不当作“确实无前日”
        prev_day = getattr(self.engine.context, "previous_date", None)
        if prev_day is not None:
            try:
                prev_day = pd.Timestamp(prev_day).date()
            except Exception:
                prev_day = None
        if prev_day is None or prev_day >= today:
            lookup_error = getattr(self.engine, "_previous_date_lookup_error", None)
            if lookup_error is not None:
                if self.engine.strict_data:
                    failure = BacktestDataError(
                        f"Required prior trade day unavailable: security={security}, time={now}"
                    )
                    self.engine.context._backtest_data_error = failure
                    raise failure from lookup_error
                result = (None, "read_error")
                self.prior_daily_volumes[security] = result
                return result
            result = (None, "no_prior_history")
            self.prior_daily_volumes[security] = result
            return result

        prev_str = prev_day.isoformat()
        provider = get_data_provider()
        try:
            try:
                frame = provider.get_price(
                    security=security,
                    start_date=prev_str,
                    end_date=prev_str,
                    frequency="daily",
                    fields=["volume", "paused"],
                    fq=None,
                    skip_paused=False,
                )
            except KeyError:
                frame = provider.get_price(
                    security=security,
                    start_date=prev_str,
                    end_date=prev_str,
                    frequency="daily",
                    fields=["volume"],
                    fq=None,
                    skip_paused=False,
                )
            if not isinstance(frame, pd.DataFrame) or frame.empty:
                result = (None, "no_prior_history")
                self.prior_daily_volumes[security] = result
                return result
            row = frame.iloc[-1]
            stamp = pd.Timestamp(row.get("time", frame.index[-1]))
            if stamp.date() != prev_day:
                raise ValueError(
                    f"严格前一交易日成交量日期不匹配: expected={prev_day}, actual={stamp.date()}"
                )
            paused = bool(row.get("paused", False)) if "paused" in row else False
            volume = float(row["volume"])
            if not math.isfinite(volume) or volume < 0:
                raise ValueError(f"严格前一交易日成交量数值无效: {volume!r}")
            if paused or volume == 0:
                result = (None, "no_prior_history")
                self.prior_daily_volumes[security] = result
                return result
            result = (int(volume), "ok")
            self.prior_daily_volumes[security] = result
            return result
        except Exception as exc:
            self.engine._raise_if_backtest_data_error()
            if self.engine.strict_data:
                failure = BacktestDataError(
                    f"Required prior daily volume unavailable: security={security}, prior_day={prev_str}, time={now}"
                )
                self.engine.context._backtest_data_error = failure
                raise failure from exc
            result = (None, "read_error")
            self.prior_daily_volumes[security] = result
            return result

    def resolve_daily_open_volume_limit(self, order, now, requested_amount):
        """按方案 A 解析纯日线开盘近似下单的每笔成交量上限并记录元数据。

        Args:
            order: 待撮合订单对象（会写入 extra.volume_cap_source）。
            now: 当前撮合时刻。
            requested_amount: 已规整的期望成交股数（正整数）。

        Returns:
            Tuple[int, Optional[str]]: (允许成交股数, 取消原因或 None)。
        """
        from .globals import log

        ratio = float(get_settings().options.get("order_volume_ratio", 1.0))
        if not math.isfinite(ratio) or ratio < 0:
            raise ValueError("order_volume_ratio必须是非负有限数")
        if not isinstance(getattr(order, "extra", None), dict):
            order.extra = {}

        prev_vol, status = self.prior_daily_volume(order.security, now)
        if status == "read_error":
            order.extra["volume_cap_source"] = "prior_daily_volume_read_error"
            return 0, "prior_daily_volume_read_error"
        if status == "ok" and prev_vol is not None:
            order.extra["volume_cap_source"] = "prior_daily_volume"
            capped = min(int(requested_amount), self.volume_limit(prev_vol))
            if capped <= 0:
                return 0, "insufficient_prior_daily_volume"
            return capped, None

        # status == "no_prior_history"：方案 A（显式 ratio < 1 取消，默认 >= 1 近似不截断并标明）
        if ratio < 1.0:
            order.extra["volume_cap_source"] = "missing_prior_daily_volume"
            return 0, "missing_prior_daily_volume"
        order.extra["volume_cap_source"] = "missing_prior_daily_volume_unbounded"
        log.warning(
            f"{order.security} {now.date()} 纯日线开盘近似缺少严格前一交易日正成交量，"
            "按默认比例(>=1.0)保留近似成交且不施加日量截断"
        )
        return int(requested_amount), None

    def can_trade(self, security, now, bar):
        """判定当前撮合 bar 是否存在当下可见的可成交依据。

        Args:
            security: 标的代码。
            now: 当前撮合时刻。
            bar: 当前 bar 字典。

        Returns:
            bool: 非停牌且纯日线开盘近似或当前 bar 存在正成交量时返回 True，零量 bar 返回 False。
        """
        _ = (security, now)
        if bar is None or bar["paused"]:
            return False
        if bar.get("from_daily_open"):
            return True
        return bool((bar.get("volume") or 0) > 0)

    def fees(self, state, value, shares=0):
        """输入订单状态、累计成交额及可选累计股数，返回累计佣金/税费，沿用引擎现金舍入。"""
        if not value:
            return 0.0, 0.0
        if get_settings().options.get("historical_china_fees"):
            trade_date = state.get("trade_date")
            if trade_date is None and self.engine.context is not None:
                trade_date = self.engine.context.current_dt.date()
            est_shares = int(shares) if shares else int(round(value / max(state["limit"], 1e-6)))
            comm, tax, _ = self.engine._calculate_equity_fees(
                security=state["security"],
                is_buy=state["buy"],
                notional=value,
                shares=est_shares,
                trade_date=trade_date,
                sec_info=state.get("sec_info"),
                commission_rate=state["rate"],
                min_commission=state["minimum"],
            )
            return comm, tax
        rnd = self.engine._round_equity_cash
        return (
            rnd(max(value * state["rate"], state["minimum"])),
            rnd(value * state["tax_rate"]),
        )

    def reserve_amount(self, state, remaining):
        """输入状态及未成交数量，返回原限价下剩余资金需求，含未支付累计费用。"""
        value = remaining * state["limit"]
        total_shares = int(state.get("filled_shares", 0)) + int(remaining)
        commission, tax = self.fees(state, state["value"] + value, shares=total_shares)
        return self.engine._round_equity_cash(
            value + commission + tax - state["commission"] - state["tax"]
        )

    def accept(self, order, quote, info):
        """校验并冻结新限价单；输入订单/行情/证券信息，返回是否接收，修改账户及订单。"""
        engine = self.engine
        portfolio = engine.context.portfolio
        limit = float(order.style.price)
        if not math.isfinite(limit) or limit <= 0:
            order.status = OrderStatus.rejected
            order.extra["rejection_reason"] = "invalid_limit_price"
            return False
        rounded = engine._round_to_tick(limit, order.security)
        bounds = [getattr(quote, name, 0) or 0 for name in ("low_limit", "high_limit")]
        if (
            abs(rounded - limit) > 1e-9
            or (bounds[0] > 0 and limit < bounds[0])
            or (bounds[1] > 0 and limit > bounds[1])
        ):
            order.status = OrderStatus.rejected
            order.extra["rejection_reason"] = "invalid_limit_bounds_or_tick"
            return False
        reference = float(quote.last_price or limit)
        if not math.isfinite(reference) or reference <= 0:
            reference = limit
        amount = engine._calculate_order_amount(order, reference)
        buy = amount > 0
        config = engine._get_order_cost_config(order.security)
        trade_date = (
            order.add_time.date()
            if getattr(order, "add_time", None) is not None
            else engine.context.current_dt.date()
        )
        state = dict(
            security=order.security,
            sec_info=info,
            trade_date=trade_date,
            limit=limit,
            buy=buy,
            value=0.0,
            filled_shares=0,
            commission=0.0,
            tax=0.0,
            reserved=0.0,
            shares=0,
            tplus=engine._infer_tplus_from_info(info),
            rate=(config.open_commission if buy else config.close_commission) if config else 0.0003,
            tax_rate=(
                (config.open_tax if buy else config.close_tax)
                if config
                else (0.0 if buy else 0.001)
            ),
            minimum=config.min_commission if config else 5.0,
        )
        quantity = abs(amount)
        if buy:
            low, high = 0, quantity // 100
            while low < high:
                mid = (low + high + 1) // 2
                if self.reserve_amount(state, mid * 100) <= portfolio.available_cash + 1e-9:
                    low = mid
                else:
                    high = mid - 1
            quantity = low * 100
            if (
                get_settings().options.get("enforce_star_min_lot")
                and is_star_market(order.security)
                and 0 < quantity < 200
            ):
                order.status = OrderStatus.canceled
                order.extra["cancel_reason"] = "below_star_min_lot"
                return False
        else:
            pos = portfolio.positions.get(order.security)
            available = pos.closeable_amount if pos else 0
            quantity = min(quantity, available)
            if quantity < available:
                quantity = quantity // 100 * 100
        if quantity <= 0:
            order.status = OrderStatus.canceled
            order.extra["cancel_reason"] = "no_orderable_quantity"
            return False
        order.extra["requested_amount"] = amount
        order.extra["order_price"] = limit
        order.extra["matching_model"] = "completed_minute_limit"
        order.amount = quantity if buy else -quantity
        order.is_buy = buy
        order.price = limit
        if buy:
            state["reserved"] = self.reserve_amount(state, quantity)
            portfolio.available_cash -= state["reserved"]
            portfolio.locked_cash += state["reserved"]
        else:
            state["shares"] = quantity
            portfolio.positions[order.security].closeable_amount -= quantity
        self.states[order.order_id] = state
        self.pending[order.order_id] = order
        portfolio.update_value()
        return True

    def cancel(self, order_id, reason="user_cancel"):
        """输入订单ID及原因，返回是否撤销；释放剩余现金/份额，保留已成交事实。"""
        order = self.pending.pop(str(order_id), None)
        if order is None:
            return False
        state = self.states.pop(order.order_id)
        portfolio = self.engine.context.portfolio
        portfolio.available_cash += state["reserved"]
        portfolio.locked_cash -= state["reserved"]
        if state["shares"]:
            portfolio.positions[order.security].closeable_amount += state["shares"]
        order.status = OrderStatus.canceled
        order.extra["cancel_reason"] = reason
        portfolio.update_value()
        return True

    def expire(self):
        """日终取消所有剩余限价单；无参数，返回数量，并释放全部冻结资源。"""
        ids = list(self.pending)
        for order_id in ids:
            self.cancel(order_id, "day_expired")
        return len(ids)

    def process(self, order, quote, info, now, fq):
        """输入订单、行情、信息、时刻及复权，返回无值；接收或重试，不改原限价。"""
        new_order = order.order_id not in self.pending
        if new_order and not self.accept(order, quote, info):
            return
        if order.add_time.date() != now.date():
            self.cancel(order.order_id, "day_expired")
            return
        state = self.states[order.order_id]
        if state.get("last_match") == now:
            return
        state["last_match"] = now
        if not new_order and state.get("daily_open_pending"):
            # 纯日线开盘挂单不强读盘中分钟，也不以 15:00 收盘价回填，等待策略主动撤单或日终释放
            order.extra["wait_reason"] = "daily_open_no_intraday_bars"
            return
        if quote.paused:
            order.extra["wait_reason"] = "paused"
            return
        if (
            get_settings().options.get("continuous_trading_window_only")
            and self.engine._is_outside_continuous_window(now)
        ):
            order.extra["wait_reason"] = "outside_continuous_window"
            return
        bar = self.bar(order.security, now, fq)
        if bar is None:
            self.engine._record_missing_minute(order, now)
            order.extra["wait_reason"] = "missing_or_zero_volume_minute"
            return
        if bar["paused"]:
            order.extra["wait_reason"] = "missing_or_zero_volume_minute"
            return
        if new_order:
            if bar.get("open_window"):
                state["daily_open_pending"] = True
                state["last_open_window_day"] = now.date()
            if not self.can_trade(order.security, now, bar):
                order.extra["wait_reason"] = "no_visible_session_volume"
                return
            category = self.engine._infer_security_category(order.security, info)
            price = (
                bar["price"]
                if category == "money_market_fund"
                else self.engine._apply_slippage_price(bar["price"], state["buy"], order.security)
            )
            price = self.engine._round_to_tick(price, order.security)
            if (state["buy"] and price > state["limit"]) or (
                not state["buy"] and price < state["limit"]
            ):
                order.extra["wait_reason"] = "limit_not_reached"
                return
            boundary = getattr(quote, "high_limit" if state["buy"] else "low_limit", 0) or 0
            if boundary > 0 and (price >= boundary if state["buy"] else price <= boundary):
                order.extra["wait_reason"] = "one_sided_price_limit"
                return
            remaining = abs(order.amount) - order.filled
            if bar.get("from_daily_open"):
                quantity, cancel_reason = self.resolve_daily_open_volume_limit(
                    order, now, remaining
                )
                if cancel_reason in ("prior_daily_volume_read_error", "missing_prior_daily_volume"):
                    self.cancel(order.order_id, cancel_reason)
                    return
                if not quantity:
                    order.extra["wait_reason"] = cancel_reason or "insufficient_prior_daily_volume"
                    return
                self.fill(order, state, quantity, price, now)
                return
            quantity = min(remaining, self.volume_limit(bar["volume"]))
            if not quantity:
                order.extra["wait_reason"] = "insufficient_bar_volume"
                return
            self.fill(order, state, quantity, price, now)
            return
        else:
            if bar.get("from_daily_open") or (
                bar.get("open_window") and state.get("last_open_window_day") == now.date()
            ):
                order.extra["wait_reason"] = "daily_open_no_intraday_bars"
                return
            extreme = bar["low"] if state["buy"] else bar["high"]
            if extreme is None or not math.isfinite(float(extreme)) or float(extreme) <= 0:
                order.extra["wait_reason"] = "missing_bar_extreme"
                return
            if (state["buy"] and state["limit"] <= float(extreme)) or (
                not state["buy"] and state["limit"] >= float(extreme)
            ):
                order.extra["wait_reason"] = "limit_not_reached"
                return
            if get_settings().options.get("pending_limit_recheck_limits"):
                boundary = getattr(quote, "high_limit" if state["buy"] else "low_limit", 0) or 0
                if boundary > 0:
                    boundary = self.engine._round_to_tick(float(boundary), order.security)
                    hit_limit = (
                        (
                            state["limit"] >= boundary - 1e-9
                            or float(bar["price"]) >= boundary - 1e-9
                            or float(extreme) >= boundary - 1e-9
                        )
                        if state["buy"]
                        else (
                            state["limit"] <= boundary + 1e-9
                            or float(bar["price"]) <= boundary + 1e-9
                            or float(extreme) <= boundary + 1e-9
                        )
                    )
                    if hit_limit:
                        order.extra["wait_reason"] = "one_sided_price_limit"
                        return
            price, volume = state["limit"], bar["volume"]
        remaining = abs(order.amount) - order.filled
        quantity = min(remaining, self.volume_limit(volume))
        if not quantity:
            return
        self.fill(order, state, quantity, price, now)

    def fill(self, order, state, quantity, price, now):
        """按已验证价格数量结算；输入订单/状态/量价/时刻，无返回，更新累计费用与持仓。"""
        engine = self.engine
        portfolio = engine.context.portfolio
        value = quantity * price
        cumulative = state["value"] + value
        cumulative_shares = int(state.get("filled_shares", 0)) + int(quantity)
        commission, tax = self.fees(state, cumulative, shares=cumulative_shares)
        fee, tax_delta = commission - state["commission"], tax - state["tax"]
        portfolio.available_cash += state["reserved"]
        portfolio.locked_cash -= state["reserved"]
        state["reserved"] = 0.0
        if state["buy"]:
            portfolio.available_cash -= engine._round_equity_cash(value + fee + tax_delta)
            pos = portfolio.positions.setdefault(order.security, Position(security=order.security))
            if pos.total_amount == 0:
                pos.buy_time = now
            pos.last_buy_time = now
            pos.update_position(quantity, price)
            if state["tplus"] == 1:
                pos.today_buy_t1 += quantity
                pos.closeable_amount -= quantity
            order.avg_cost = cumulative / (order.filled + quantity)
        else:
            pos = portfolio.positions[order.security]
            order.avg_cost = pos.avg_cost
            pos.closeable_amount += quantity
            state["shares"] -= quantity
            pos.update_position(-quantity, price)
            proceeds = engine._round_equity_cash(value - fee - tax_delta)
            if get_settings().options.get("sell_proceeds_next_bar"):
                engine._credit_sell_proceeds(proceeds, now)
            else:
                portfolio.available_cash += proceeds
            if not pos.total_amount:
                del portfolio.positions[order.security]
        pos.update_price(price)
        order.filled += quantity
        order.price = cumulative / order.filled
        order.commission = commission + tax
        state.update(
            value=cumulative,
            filled_shares=cumulative_shares,
            commission=commission,
            tax=tax,
        )
        order.extra.pop("wait_reason", None)
        order.extra["fill_price"] = price
        engine._trade_seq += 1
        engine.trades.append(
            Trade(
                order_id=order.order_id,
                security=order.security,
                amount=quantity if state["buy"] else -quantity,
                price=price,
                time=now,
                commission=fee,
                tax=tax_delta,
                trade_id=f"T{engine._trade_seq:08d}",
            )
        )
        remaining = abs(order.amount) - order.filled
        if remaining:
            order.status = OrderStatus.filling
            if state["buy"]:
                state["reserved"] = self.reserve_amount(state, remaining)
                portfolio.available_cash -= state["reserved"]
                portfolio.locked_cash += state["reserved"]
        else:
            order.status = OrderStatus.filled
            self.pending.pop(order.order_id)
            self.states.pop(order.order_id)
        portfolio.update_value()
