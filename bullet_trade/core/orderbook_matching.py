"""通用盘口撮合、集合竞价撮合与 A 股历史税费计算核心模块。

作者: BruceLee
职责:
    1. 提供五档盘口吃单撮合（涨跌停保护、单边封板/缺对手盘拦截、盘口深度折扣、
       单笔额外滑点、整手与科创板 200 股起买、跨帧防重复吃单扣除）。
    2. 提供早盘 09:25 集合竞价撮合（严格穿价、三限参与率上限、跌停被动买入保守开关）。
    3. 提供中国 A 股与 ETF 历史税费精确计算模型（历史印花税、分阶段过户费、
       按母单当日累计成交额增量补足最低佣金）。
主要输入:
    订单方向/数量/限价、五档盘口或集合竞价数据、交易日期、历史累计成交额与佣金。
主要输出:
    结构化撮合结果（OrderBookFillResult / CallAuctionFillResult）与税费拆分（FeeBreakdown）。
上下游关系:
    上游由 BacktestEngine、EquityLimitBook 与研究层调用；
    下游不依赖外部数据源、券商或网络，纯内存确定性计算。
关键环境或配置约定:
    - 所有金额与价格均为人民币元，数量均为股/份。
    - 不以 0 价或 NaN 价成交；异常盘口明确返回拒单原因。
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

__all__ = [
    "OrderBookLevel",
    "OrderBookFillResult",
    "CallAuctionFillResult",
    "FeeBreakdown",
    "ChinaHistoricalFeeModel",
    "is_star_market",
    "normalize_a_share_quantity",
    "match_orderbook_levels",
    "match_call_auction_order",
]

_STAMP_DUTY_CUTOVER_DATE = date(2023, 8, 28)
_TRANSFER_FEE_STAGE1_CUTOVER = date(2015, 8, 1)
_TRANSFER_FEE_STAGE2_CUTOVER = date(2022, 4, 29)
_FUND_SH_PREFIXES = ("50", "51", "52", "56", "58")
_FUND_SZ_PREFIXES = ("15", "16", "18")


def _coerce_date(value: Union[date, datetime, str]) -> date:
    """将日期、时间戳或 YYYY-MM-DD 字符串归一化为 date 对象。

    Args:
        value: 日期输入，支持 date、datetime 或 ISO 格式日期字符串。

    Returns:
        date: 归一化后的日期对象。

    Raises:
        ValueError: 无法解析为有效日期时抛出。
    """
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        text = value.strip()
        if len(text) >= 10:
            return date.fromisoformat(text[:10])
    raise ValueError(f"无法解析交易日期: {value!r}")


def _round_money(value: float, decimals: Optional[int]) -> float:
    """按指定小数位对金额执行四舍五入（ROUND_HALF_UP）。

    Args:
        value: 原始金额。
        decimals: 保留小数位数；为 None 时保留原始浮点精度。

    Returns:
        float: 舍入后的金额。
    """
    if decimals is None:
        return float(value)
    quant = Decimal(10) ** (-int(decimals))
    return float(Decimal(str(float(value))).quantize(quant, rounding=ROUND_HALF_UP))


def _price_key(price: float) -> float:
    """生成盘口价位查重键，避免浮点尾差导致同一价位无法命中。

    Args:
        price: 盘口价格。

    Returns:
        float: 保留 6 位小数的价格键。
    """
    return round(float(price), 6)


def _extract_code_and_exchange(security: str) -> Tuple[str, str]:
    """拆分证券代码主体与交易所缩写。

    Args:
        security: 证券代码，如 '600519.XSHG'、'000001.SZ' 或 '688001'。

    Returns:
        Tuple[str, str]: (6位或主体代码, 交易所代码 'SH'/'SZ'/'BJ'/'')。
    """
    text = str(security or "").strip().upper()
    if "." in text:
        code, suffix = text.split(".", 1)
    else:
        code, suffix = text, ""
    if suffix in ("XSHG", "SH"):
        return code, "SH"
    if suffix in ("XSHE", "SZ"):
        return code, "SZ"
    if suffix in ("BJ", "BSE", "XBSE"):
        return code, "BJ"
    if code.startswith(("6", "5", "9")):
        return code, "SH"
    if code.startswith(("0", "1", "2", "3")):
        return code, "SZ"
    if code.startswith(("4", "8")):
        return code, "BJ"
    return code, ""


def is_star_market(security: str) -> bool:
    """判断标的是否属于上交所科创板（688/689 开头）。

    Args:
        security: 标的代码，可带或不带交易所后缀。

    Returns:
        bool: 属于科创板股票/存托凭证时返回 True，否则返回 False。
    """
    code, exchange = _extract_code_and_exchange(security)
    if exchange and exchange != "SH":
        return False
    return code.startswith(("688", "689"))


def normalize_a_share_quantity(
    security: str,
    quantity: int,
    is_buy: bool,
    *,
    closeable_amount: Optional[int] = None,
    enforce_star_min_lot: bool = True,
    lot_size: int = 100,
) -> int:
    """按 A 股申报数量规则规整委托股数。

    规则：
    - 买入：按整手（默认 100 股）向下取整；若启用科创板校验且为 688/689，
      最小买入申报量为 200 股，不足 200 股返回 0。
    - 卖出：若提供了 closeable_amount 且请求卖出量 >= closeable_amount（卖全仓），
      允许零股一次性全额卖出；否则部分卖出按整手向下取整。

    Args:
        security: 标的代码。
        quantity: 期望交易股数（正整数）。
        is_buy: 是否为买入方向。
        closeable_amount: 当前可卖持仓股数，仅卖出方向用于全仓零股判定。
        enforce_star_min_lot: 是否启用科创板 200 股起买规则。
        lot_size: 单手股数，默认 100。

    Returns:
        int: 规整后的合法申报股数；不满足最小申报量时返回 0。
    """
    qty = int(quantity)
    step = max(1, int(lot_size))
    if qty <= 0:
        return 0
    if is_buy:
        normalized = (qty // step) * step
        min_buy = 200 if (enforce_star_min_lot and is_star_market(security)) else step
        if normalized < min_buy:
            return 0
        return normalized

    # 卖出方向
    if closeable_amount is not None:
        avail = max(0, int(closeable_amount))
        if avail <= 0:
            return 0
        if qty >= avail:
            # 卖全仓允许零股一次出清
            return avail
        return (qty // step) * step
    return (qty // step) * step


@dataclass(frozen=True)
class OrderBookLevel:
    """单档盘口价格与挂单量。

    Attributes:
        price: 档位价格（元）。
        volume: 档位挂单量（股/份）。
    """

    price: float
    volume: float


@dataclass(frozen=True)
class OrderBookFillResult:
    """五档盘口撮合结果。

    Attributes:
        filled_quantity: 实际成交股数。
        avg_price: 成交加权均价；未成交时为 0.0。
        total_notional: 成交总金额（元）。
        remaining_quantity: 未成交剩余股数。
        status: 撮合终态（'filled' / 'partial' / 'rejected' / 'canceled'）。
        reject_reason: 拒单或撤单原因；完全成交时为 None。
        level_fills: 逐档成交明细元组，元素为 (档位成交价, 成交股数)。
        consumed_by_level: 对应各参与档位扣除的原始盘口量明细，元素为 (档位原价, 消耗原始股数)。
    """

    filled_quantity: int
    avg_price: float
    total_notional: float
    remaining_quantity: int
    status: str
    reject_reason: Optional[str] = None
    level_fills: Tuple[Tuple[float, int], ...] = ()
    consumed_by_level: Tuple[Tuple[float, float], ...] = ()


def _coerce_book_levels(
    raw_levels: Sequence[Union[OrderBookLevel, Tuple[float, float]]],
) -> List[OrderBookLevel]:
    """将原始盘口序列转为有效 OrderBookLevel 列表，过滤非法或零价零量档位。

    Args:
        raw_levels: OrderBookLevel 或 (price, volume) 二元组序列。

    Returns:
        List[OrderBookLevel]: 过滤后的有效档位列表，保持原档位顺序。
    """
    levels: List[OrderBookLevel] = []
    for item in raw_levels or ():
        if isinstance(item, OrderBookLevel):
            price, volume = item.price, item.volume
        elif isinstance(item, (tuple, list)) and len(item) >= 2:
            price, volume = item[0], item[1]
        else:
            continue
        try:
            p = float(price)
            v = float(volume)
        except (TypeError, ValueError):
            continue
        if math.isfinite(p) and p > 0 and math.isfinite(v) and v > 0:
            levels.append(OrderBookLevel(price=p, volume=v))
    return levels


def match_orderbook_levels(
    security: str,
    is_buy: bool,
    quantity: int,
    asks: Sequence[Union[OrderBookLevel, Tuple[float, float]]],
    bids: Sequence[Union[OrderBookLevel, Tuple[float, float]]],
    *,
    limit_price: Optional[float] = None,
    high_limit: Optional[float] = None,
    low_limit: Optional[float] = None,
    depth_ratio: float = 1.0,
    extra_slippage: float = 0.0,
    extra_slippage_mode: str = "absolute",
    consumed_volumes: Optional[Dict[float, float]] = None,
    enforce_star_min_lot: bool = True,
    closeable_amount: Optional[int] = None,
    lot_size: int = 100,
    allow_partial: bool = True,
) -> OrderBookFillResult:
    """在五档盘口上执行买/卖吃单撮合。

    支持：
    - 涨跌停保护（买不超过 high_limit，卖不低于 low_limit）；
    - 单边封板与缺对手盘拦截（无对手盘明确返回 price_at_upper_limit / price_at_lower_limit / missing_bbo，绝不以 0 价成交）；
    - 盘口可用量折扣 depth_ratio；
    - 单笔额外滑点 extra_slippage（默认绝对价差，如半跳 0.0005；可选 'relative' 按比例）；
    - 整手与科创板 688/689 200 股起买（卖全仓允许零股）；
    - 通过 consumed_volumes 字典在同帧/跨帧间扣除已消耗盘口量，防止重复吃单。

    Args:
        security: 标的代码。
        is_buy: True 表示买入（吃卖盘 asks），False 表示卖出（吃买盘 bids）。
        quantity: 请求交易股数（正整数）。
        asks: 卖一至卖五档位序列。
        bids: 买一至买五档位序列。
        limit_price: 可选委托限价；为 None 时按市价扫盘。
        high_limit: 可选当日涨停价。
        low_limit: 可选当日跌停价。
        depth_ratio: 每档盘口可用比例（0 < depth_ratio <= 1.0）。
        extra_slippage: 额外单边滑点（非负）。
        extra_slippage_mode: 'absolute'（绝对价差，元）或 'relative'（比例）。
        consumed_volumes: 可选已消耗盘口量字典（键为规整价位），撮合成功时原地累加。
        enforce_star_min_lot: 是否启用科创板 200 股起买限制。
        closeable_amount: 卖出时当前可卖持仓股数，用于全仓零股放行。
        lot_size: 单手股数，默认 100。
        allow_partial: 是否允许部分成交；False 时深度不足则整单撤单。

    Returns:
        OrderBookFillResult: 包含成交量、加权均价、逐档明细与拒单原因的结构化结果。

    Raises:
        ValueError: depth_ratio 或 extra_slippage 参数非法时抛出。
    """
    req_qty = int(quantity)
    if req_qty <= 0:
        return OrderBookFillResult(
            filled_quantity=0,
            avg_price=0.0,
            total_notional=0.0,
            remaining_quantity=max(0, req_qty),
            status="rejected",
            reject_reason="invalid_quantity",
        )
    ratio = float(depth_ratio)
    if not math.isfinite(ratio) or ratio <= 0.0 or ratio > 1.0 + 1e-12:
        raise ValueError(f"depth_ratio 必须在 (0, 1] 范围内，收到: {depth_ratio!r}")
    slip = float(extra_slippage or 0.0)
    if not math.isfinite(slip) or slip < 0.0:
        raise ValueError(f"extra_slippage 必须为非负有限数，收到: {extra_slippage!r}")
    if extra_slippage_mode not in ("absolute", "relative"):
        raise ValueError(f"不支持的 extra_slippage_mode: {extra_slippage_mode!r}")

    hi_lim = float(high_limit) if (high_limit is not None and math.isfinite(float(high_limit)) and float(high_limit) > 0) else 0.0
    lo_lim = float(low_limit) if (low_limit is not None and math.isfinite(float(low_limit)) and float(low_limit) > 0) else 0.0
    lim_p: Optional[float] = None
    if limit_price is not None:
        lim_p = float(limit_price)
        if not math.isfinite(lim_p) or lim_p <= 0:
            return OrderBookFillResult(
                filled_quantity=0,
                avg_price=0.0,
                total_notional=0.0,
                remaining_quantity=req_qty,
                status="rejected",
                reject_reason="invalid_limit_price",
            )

    valid_asks = _coerce_book_levels(asks)
    valid_bids = _coerce_book_levels(bids)
    counterparty = valid_asks if is_buy else valid_bids
    same_side = valid_bids if is_buy else valid_asks

    # 1. 对手盘缺失 / 单边涨跌停封板拦截，绝不以 0 价成交
    if not counterparty:
        if is_buy and hi_lim > 0 and same_side and same_side[0].price >= hi_lim - 1e-9:
            reason = "price_at_upper_limit"
        elif (not is_buy) and lo_lim > 0 and same_side and same_side[0].price <= lo_lim + 1e-9:
            reason = "price_at_lower_limit"
        else:
            reason = "missing_bbo"
        return OrderBookFillResult(
            filled_quantity=0,
            avg_price=0.0,
            total_notional=0.0,
            remaining_quantity=req_qty,
            status="rejected",
            reject_reason=reason,
        )

    # 2. 规范化请求股数（整手、科创板 200 股起买、全仓零股卖出）
    normalized_req = normalize_a_share_quantity(
        security,
        req_qty,
        is_buy,
        closeable_amount=closeable_amount,
        enforce_star_min_lot=enforce_star_min_lot,
        lot_size=lot_size,
    )
    if normalized_req <= 0:
        reason = (
            "below_star_min_lot"
            if (is_buy and enforce_star_min_lot and is_star_market(security))
            else "below_min_lot"
        )
        return OrderBookFillResult(
            filled_quantity=0,
            avg_price=0.0,
            total_notional=0.0,
            remaining_quantity=req_qty,
            status="canceled",
            reject_reason=reason,
        )

    # 3. 逐档评估价格约束与可用深度
    eligible_levels: List[Tuple[OrderBookLevel, float, int]] = []
    blocked_by_price_limit = False
    blocked_by_order_limit = False
    consumed_map = consumed_volumes if consumed_volumes is not None else {}

    for level in counterparty:
        if is_buy and hi_lim > 0 and level.price > hi_lim + 1e-9:
            blocked_by_price_limit = True
            continue
        if (not is_buy) and lo_lim > 0 and level.price < lo_lim - 1e-9:
            blocked_by_price_limit = True
            continue
        if lim_p is not None:
            if is_buy and level.price > lim_p + 1e-9:
                blocked_by_order_limit = True
                continue
            if (not is_buy) and level.price < lim_p - 1e-9:
                blocked_by_order_limit = True
                continue

        pkey = _price_key(level.price)
        already = max(0.0, float(consumed_map.get(pkey, 0.0)))
        raw_rem = max(0.0, level.volume - already)
        avail_qty = int(math.floor(raw_rem * ratio + 1e-9))
        if avail_qty > 0:
            eligible_levels.append((level, raw_rem, avail_qty))

    total_available = sum(item[2] for item in eligible_levels)
    if total_available <= 0:
        if blocked_by_order_limit:
            reason = "limit_not_reached"
        elif blocked_by_price_limit:
            reason = "price_at_upper_limit" if is_buy else "price_at_lower_limit"
        else:
            reason = "insufficient_depth"
        return OrderBookFillResult(
            filled_quantity=0,
            avg_price=0.0,
            total_notional=0.0,
            remaining_quantity=normalized_req,
            status="canceled",
            reject_reason=reason,
        )

    if not allow_partial and total_available < normalized_req:
        return OrderBookFillResult(
            filled_quantity=0,
            avg_price=0.0,
            total_notional=0.0,
            remaining_quantity=normalized_req,
            status="canceled",
            reject_reason="insufficient_depth",
        )

    raw_target = min(normalized_req, total_available)
    target_fill = normalize_a_share_quantity(
        security,
        raw_target,
        is_buy,
        closeable_amount=closeable_amount,
        enforce_star_min_lot=enforce_star_min_lot,
        lot_size=lot_size,
    )
    if target_fill <= 0:
        return OrderBookFillResult(
            filled_quantity=0,
            avg_price=0.0,
            total_notional=0.0,
            remaining_quantity=normalized_req,
            status="canceled",
            reject_reason="insufficient_depth",
        )

    # 4. 按目标成交量逐档吃单并记录消耗量
    remaining = target_fill
    level_fills: List[Tuple[float, int]] = []
    consumed_records: List[Tuple[float, float]] = []
    total_notional = 0.0

    for level, raw_rem, avail_qty in eligible_levels:
        if remaining <= 0:
            break
        take = min(remaining, avail_qty)
        if take <= 0:
            continue
        if extra_slippage_mode == "relative":
            exec_price = level.price * (1.0 + slip) if is_buy else level.price * (1.0 - slip)
        else:
            exec_price = level.price + slip if is_buy else level.price - slip
        # 涨跌停与限价边界钳位
        if is_buy:
            if hi_lim > 0:
                exec_price = min(exec_price, hi_lim)
            if lim_p is not None:
                exec_price = min(exec_price, lim_p)
        else:
            if lo_lim > 0:
                exec_price = max(exec_price, lo_lim)
            if lim_p is not None:
                exec_price = max(exec_price, lim_p)
        exec_price = max(1e-6, float(exec_price))

        level_fills.append((exec_price, take))
        total_notional += exec_price * take
        remaining -= take

        # 按折扣反推消耗的原始盘口量，防止拆单绕过 depth_ratio
        raw_used = min(raw_rem, float(take) / ratio)
        pkey = _price_key(level.price)
        if consumed_volumes is not None:
            consumed_volumes[pkey] = float(consumed_volumes.get(pkey, 0.0)) + raw_used
        consumed_records.append((level.price, raw_used))

    filled = target_fill - remaining
    avg_price = total_notional / filled if filled > 0 else 0.0
    left = max(0, normalized_req - filled)
    status = "filled" if left == 0 else "partial"
    return OrderBookFillResult(
        filled_quantity=filled,
        avg_price=avg_price,
        total_notional=total_notional,
        remaining_quantity=left,
        status=status,
        reject_reason=None if left == 0 else "partial_depth",
        level_fills=tuple(level_fills),
        consumed_by_level=tuple(consumed_records),
    )


@dataclass(frozen=True)
class CallAuctionFillResult:
    """早盘 09:25 集合竞价撮合结果。

    Attributes:
        filled_quantity: 实际成交股数。
        exec_price: 集合竞价统一成交价（即开盘价）；未成交时为 0.0。
        total_notional: 成交总金额（元）。
        remaining_quantity: 未成交剩余股数。
        max_allowed_quantity: 三限参与率约束下的最大可成交股数。
        status: 撮合终态（'filled' / 'partial' / 'canceled' / 'rejected'）。
        reject_reason: 拒单或撤单原因；完全成交时为 None。
        cap_breakdown: 三限分项上限字典（indicative / auction / adv20）。
    """

    filled_quantity: int
    exec_price: float
    total_notional: float
    remaining_quantity: int
    max_allowed_quantity: int
    status: str
    reject_reason: Optional[str] = None
    cap_breakdown: Dict[str, int] = field(default_factory=dict)


def match_call_auction_order(
    security: str,
    is_buy: bool,
    quantity: int,
    open_price: float,
    auction_volume: float,
    *,
    limit_price: Optional[float] = None,
    strict_crossing: bool = True,
    indicative_volume: Optional[float] = None,
    adv20_money: Optional[float] = None,
    indicative_participation_cap: Optional[float] = None,
    auction_participation_cap: Optional[float] = None,
    adv20_participation_cap: Optional[float] = None,
    high_limit: Optional[float] = None,
    low_limit: Optional[float] = None,
    conservative_limit_down_buy: bool = False,
    enforce_star_min_lot: bool = True,
    closeable_amount: Optional[int] = None,
    lot_size: int = 100,
) -> CallAuctionFillResult:
    """执行早盘 09:25 集合竞价撮合。

    核心规则：
    - 严格穿价成交（strict_crossing=True）：买限价必须严格高于开盘价，卖限价必须严格低于开盘价；
      strict_crossing=False 时允许等于开盘价成交。
    - 三限参与率上限：按指示量占比、正式竞价量占比、20 日均成交额占比三项中已配置项取最小值。
    - 一字涨停禁止买入，一字跌停禁止卖出；跌停买入可通过 conservative_limit_down_buy 控制保守拒单。
    - 遵循整手、科创板 200 股起买及全仓零股卖出规则。

    Args:
        security: 标的代码。
        is_buy: True 为买入，False 为卖出。
        quantity: 请求交易股数。
        open_price: 09:25 正式集合竞价开盘价。
        auction_volume: 09:25 正式集合竞价成交量（股）。
        limit_price: 可选委托限价；为 None 时视同市价申报（仍受涨跌停保护）。
        strict_crossing: 是否要求严格穿价成交。
        indicative_volume: 可选 09:20-09:24 指示匹配量（股）。
        adv20_money: 可选近 20 日日均成交额（元）。
        indicative_participation_cap: 指示量参与率上限（如 0.1）。
        auction_participation_cap: 正式竞价量参与率上限（如 0.1）。
        adv20_participation_cap: 20 日均额占比上限（如 0.01）。
        high_limit: 可选当日涨停价。
        low_limit: 可选当日跌停价。
        conservative_limit_down_buy: 为 True 时，跌停开盘被动买入（限价不高于跌停价或市价）按保守规则不成交。
        enforce_star_min_lot: 是否启用科创板 200 股起买限制。
        closeable_amount: 卖出时的可卖持仓股数。
        lot_size: 单手股数，默认 100。

    Returns:
        CallAuctionFillResult: 结构化集合竞价撮合结果。
    """
    req_qty = int(quantity)
    price = float(open_price) if open_price is not None else 0.0
    auc_vol = float(auction_volume) if auction_volume is not None else 0.0
    if req_qty <= 0 or not math.isfinite(price) or price <= 0:
        return CallAuctionFillResult(
            filled_quantity=0,
            exec_price=0.0,
            total_notional=0.0,
            remaining_quantity=max(0, req_qty),
            max_allowed_quantity=0,
            status="rejected",
            reject_reason="invalid_auction_input",
        )
    if not math.isfinite(auc_vol) or auc_vol <= 0:
        return CallAuctionFillResult(
            filled_quantity=0,
            exec_price=0.0,
            total_notional=0.0,
            remaining_quantity=req_qty,
            max_allowed_quantity=0,
            status="canceled",
            reject_reason="zero_auction_volume",
        )

    hi_lim = float(high_limit) if (high_limit is not None and math.isfinite(float(high_limit)) and float(high_limit) > 0) else 0.0
    lo_lim = float(low_limit) if (low_limit is not None and math.isfinite(float(low_limit)) and float(low_limit) > 0) else 0.0

    # 1. 涨跌停开盘保护
    if is_buy and hi_lim > 0 and price >= hi_lim - 1e-9:
        return CallAuctionFillResult(
            filled_quantity=0,
            exec_price=0.0,
            total_notional=0.0,
            remaining_quantity=req_qty,
            max_allowed_quantity=0,
            status="rejected",
            reject_reason="price_at_upper_limit",
        )
    if (not is_buy) and lo_lim > 0 and price <= lo_lim + 1e-9:
        return CallAuctionFillResult(
            filled_quantity=0,
            exec_price=0.0,
            total_notional=0.0,
            remaining_quantity=req_qty,
            max_allowed_quantity=0,
            status="rejected",
            reject_reason="price_at_lower_limit",
        )

    # 跌停被动买入保守成交开关
    at_limit_down_buy = is_buy and lo_lim > 0 and price <= lo_lim + 1e-9
    if at_limit_down_buy and conservative_limit_down_buy:
        if limit_price is None or float(limit_price) <= price + 1e-9:
            return CallAuctionFillResult(
                filled_quantity=0,
                exec_price=0.0,
                total_notional=0.0,
                remaining_quantity=req_qty,
                max_allowed_quantity=0,
                status="canceled",
                reject_reason="conservative_limit_down_buy",
            )

    # 2. 限价穿价校验
    if limit_price is not None:
        lim = float(limit_price)
        if not math.isfinite(lim) or lim <= 0:
            return CallAuctionFillResult(
                filled_quantity=0,
                exec_price=0.0,
                total_notional=0.0,
                remaining_quantity=req_qty,
                max_allowed_quantity=0,
                status="rejected",
                reject_reason="invalid_limit_price",
            )
        # 跌停非保守被动买：当未开启保守开关且开盘在跌停价时，允许限价==跌停价买入
        relax_limit_down_buy = at_limit_down_buy and (not conservative_limit_down_buy)
        if is_buy:
            crossed = (lim >= price - 1e-9) if (not strict_crossing or relax_limit_down_buy) else (lim > price + 1e-9)
        else:
            crossed = (lim <= price + 1e-9) if not strict_crossing else (lim < price - 1e-9)
        if not crossed:
            return CallAuctionFillResult(
                filled_quantity=0,
                exec_price=0.0,
                total_notional=0.0,
                remaining_quantity=req_qty,
                max_allowed_quantity=0,
                status="canceled",
                reject_reason="limit_not_crossed",
            )

    # 3. 申报股数规范化
    normalized_req = normalize_a_share_quantity(
        security,
        req_qty,
        is_buy,
        closeable_amount=closeable_amount,
        enforce_star_min_lot=enforce_star_min_lot,
        lot_size=lot_size,
    )
    if normalized_req <= 0:
        reason = (
            "below_star_min_lot"
            if (is_buy and enforce_star_min_lot and is_star_market(security))
            else "below_min_lot"
        )
        return CallAuctionFillResult(
            filled_quantity=0,
            exec_price=0.0,
            total_notional=0.0,
            remaining_quantity=req_qty,
            max_allowed_quantity=0,
            status="canceled",
            reject_reason=reason,
        )

    # 4. 三限参与率上限
    cap_breakdown: Dict[str, int] = {}
    caps: List[int] = []

    if indicative_participation_cap is not None and indicative_volume is not None:
        cap_val = int(math.floor(max(0.0, float(indicative_volume)) * max(0.0, float(indicative_participation_cap)) + 1e-9))
        cap_breakdown["indicative"] = cap_val
        caps.append(cap_val)

    if auction_participation_cap is not None:
        cap_val = int(math.floor(auc_vol * max(0.0, float(auction_participation_cap)) + 1e-9))
        cap_breakdown["auction"] = cap_val
        caps.append(cap_val)

    if adv20_participation_cap is not None and adv20_money is not None:
        max_money = max(0.0, float(adv20_money)) * max(0.0, float(adv20_participation_cap))
        cap_val = int(math.floor(max_money / price + 1e-9))
        cap_breakdown["adv20"] = cap_val
        caps.append(cap_val)

    max_allowed = min(caps) if caps else int(math.floor(auc_vol))
    raw_fill = min(normalized_req, max_allowed)
    filled = normalize_a_share_quantity(
        security,
        raw_fill,
        is_buy,
        closeable_amount=closeable_amount,
        enforce_star_min_lot=enforce_star_min_lot,
        lot_size=lot_size,
    )
    if filled <= 0:
        return CallAuctionFillResult(
            filled_quantity=0,
            exec_price=0.0,
            total_notional=0.0,
            remaining_quantity=normalized_req,
            max_allowed_quantity=max_allowed,
            status="canceled",
            reject_reason="participation_cap_zero",
            cap_breakdown=cap_breakdown,
        )

    left = max(0, normalized_req - filled)
    return CallAuctionFillResult(
        filled_quantity=filled,
        exec_price=price,
        total_notional=price * filled,
        remaining_quantity=left,
        max_allowed_quantity=max_allowed,
        status="filled" if left == 0 else "partial",
        reject_reason=None if left == 0 else "participation_cap_partial",
        cap_breakdown=cap_breakdown,
    )


@dataclass(frozen=True)
class FeeBreakdown:
    """单笔成交税费拆分明细。

    Attributes:
        commission: 本次增量佣金（元）。
        stamp_duty: 本次印花税（元）。
        transfer_fee: 本次过户费（元）。
        total_fee: 费用合计（佣金 + 印花税 + 过户费）。
        tax: 税费合计（印花税 + 过户费），便于回测账本映射到 Trade.tax。
    """

    commission: float
    stamp_duty: float
    transfer_fee: float
    total_fee: float
    tax: float


class ChinaHistoricalFeeModel:
    """中国 A 股与 ETF 历史税费精确计算模型。

    税费制度分界：
    - 印花税（仅股票卖方收取，ETF/LOF/基金免征）：
      - 2023-08-28 前：千 1（0.001）
      - 2023-08-28 起：万 5（0.0005）
    - 过户费（股票双边收取，ETF/LOF/基金免征）：
      - 2015-08-01 前：沪市按面值千 0.3（0.0003 元/股），深市按成交额千 0.0255（0.0000255）
      - 2015-08-01 ~ 2022-04-28：双边按成交额千 0.02（0.00002）
      - 2022-04-29 起：双边按成交额千 0.01（0.00001）
    - 佣金：支持按母单当日累计成交额增量补足最低佣金（默认 5 元）。

    核心状态：
        _parent_ledger: 按 (trade_date, parent_order_id) 跟踪累计成交额与累计佣金，
        便于同一母单分笔成交时增量补足最低佣金。
    """

    def __init__(
        self,
        commission_rate: float = 0.0003,
        min_commission: float = 5.0,
        *,
        buy_commission_rate: Optional[float] = None,
        sell_commission_rate: Optional[float] = None,
        etf_min_commission: Optional[float] = None,
        round_decimals: Optional[int] = 2,
    ) -> None:
        """初始化历史税费模型。

        Args:
            commission_rate: 默认双边佣金率（默认万三 0.0003）。
            min_commission: 最低佣金（默认 5.0 元）。
            buy_commission_rate: 可选买入佣金率，缺省取 commission_rate。
            sell_commission_rate: 可选卖出佣金率，缺省取 commission_rate。
            etf_min_commission: 可选 ETF 最低佣金，缺省取 min_commission。
            round_decimals: 费用舍入小数位，默认 2（分）；为 None 时不舍入。
        """
        self.buy_commission_rate = float(
            commission_rate if buy_commission_rate is None else buy_commission_rate
        )
        self.sell_commission_rate = float(
            commission_rate if sell_commission_rate is None else sell_commission_rate
        )
        self.min_commission = float(min_commission)
        self.etf_min_commission = (
            self.min_commission if etf_min_commission is None else float(etf_min_commission)
        )
        self.round_decimals = round_decimals
        self._parent_ledger: Dict[Tuple[date, str], Tuple[float, float]] = {}

    def reset_ledger(self) -> None:
        """清空母单累计台账，通常在跨回测运行或新交易日复位时调用。"""
        self._parent_ledger.clear()

    @staticmethod
    def is_fund_or_etf(security: str, security_type: Optional[str] = None) -> bool:
        """判断标的是否属于免印花税与免过户费的 ETF/LOF/基金品种。

        Args:
            security: 标的代码。
            security_type: 可选证券类型（如 'stock'、'fund'、'etf'、'lof'、'money_market_fund'）。

        Returns:
            bool: 属于基金/ETF/LOF/货基时返回 True，股票返回 False。
        """
        if security_type is not None:
            normalized = str(security_type).strip().lower()
            if normalized in ("fund", "etf", "lof", "fja", "fjb", "mmf", "money_market_fund"):
                return True
            if normalized == "stock":
                return False
        code, exchange = _extract_code_and_exchange(security)
        if exchange == "SH" and code.startswith(_FUND_SH_PREFIXES):
            return True
        if exchange == "SZ" and code.startswith(_FUND_SZ_PREFIXES):
            return True
        return False

    @classmethod
    def stamp_duty_rate(
        cls,
        trade_date: Union[date, datetime, str],
        is_buy: bool,
        security: str,
        security_type: Optional[str] = None,
    ) -> float:
        """查询指定日期与标的的印花税率。

        Args:
            trade_date: 交易日期。
            is_buy: True 为买入，False 为卖出。
            security: 标的代码。
            security_type: 可选证券类型。

        Returns:
            float: 印花税率（小数形式，如 0.001 或 0.0005）。
        """
        if is_buy or cls.is_fund_or_etf(security, security_type):
            return 0.0
        day = _coerce_date(trade_date)
        return 0.0005 if day >= _STAMP_DUTY_CUTOVER_DATE else 0.001

    @classmethod
    def calculate_transfer_fee_raw(
        cls,
        trade_date: Union[date, datetime, str],
        notional: float,
        shares: int,
        security: str,
        security_type: Optional[str] = None,
    ) -> float:
        """计算未舍入的历史过户费。

        Args:
            trade_date: 交易日期。
            notional: 成交金额（元）。
            shares: 成交股数（绝对值）。
            security: 标的代码。
            security_type: 可选证券类型。

        Returns:
            float: 过户费原始浮点金额（元）。
        """
        if notional <= 0 or abs(int(shares)) <= 0:
            return 0.0
        if cls.is_fund_or_etf(security, security_type):
            return 0.0
        day = _coerce_date(trade_date)
        if day >= _TRANSFER_FEE_STAGE2_CUTOVER:
            return float(notional) * 0.00001
        if day >= _TRANSFER_FEE_STAGE1_CUTOVER:
            return float(notional) * 0.00002
        _, exchange = _extract_code_and_exchange(security)
        if exchange == "SH":
            # 2015-08-01 前沪市过户费按面值（每股面值 1 元）千 0.3 收取
            return abs(int(shares)) * 0.0003
        # 深市按成交额千 0.0255 收取
        return float(notional) * 0.0000255

    def calculate(
        self,
        *,
        security: str,
        trade_date: Union[date, datetime, str],
        is_buy: bool,
        notional: float,
        shares: int,
        security_type: Optional[str] = None,
        prev_cumulative_notional: float = 0.0,
        prev_cumulative_commission: float = 0.0,
        commission_rate: Optional[float] = None,
        min_commission: Optional[float] = None,
        round_decimals: Optional[int] = -1,
    ) -> FeeBreakdown:
        """计算单笔成交或分笔成交的增量费用明细。

        Args:
            security: 标的代码。
            trade_date: 交易日期。
            is_buy: 是否为买入。
            notional: 本笔成交金额（元）。
            shares: 本笔成交股数（正整数或负整数均取绝对值）。
            security_type: 可选证券类型（'stock' / 'fund' / 'etf' 等）。
            prev_cumulative_notional: 同一母单当日此前累计成交额（元）。
            prev_cumulative_commission: 同一母单当日此前已收取累计佣金（元）。
            commission_rate: 可选覆盖佣金率。
            min_commission: 可选覆盖最低佣金。
            round_decimals: 可选覆盖舍入位数；默认 -1 表示沿用实例配置。

        Returns:
            FeeBreakdown: 本笔增量佣金、印花税、过户费及合计。
        """
        amount_val = max(0.0, float(notional))
        qty = abs(int(shares))
        decimals = self.round_decimals if round_decimals == -1 else round_decimals
        if amount_val <= 0.0 or qty <= 0:
            return FeeBreakdown(0.0, 0.0, 0.0, 0.0, 0.0)

        is_fund = self.is_fund_or_etf(security, security_type)
        rate = (
            float(commission_rate)
            if commission_rate is not None
            else (self.buy_commission_rate if is_buy else self.sell_commission_rate)
        )
        min_comm = (
            float(min_commission)
            if min_commission is not None
            else (self.etf_min_commission if is_fund else self.min_commission)
        )

        cum_notional = max(0.0, float(prev_cumulative_notional)) + amount_val
        target_cum_comm = _round_money(max(cum_notional * rate, min_comm), decimals)
        prev_comm = max(0.0, float(prev_cumulative_commission))
        commission = max(0.0, _round_money(target_cum_comm - prev_comm, decimals))

        stamp_rate = self.stamp_duty_rate(trade_date, is_buy, security, security_type)
        stamp_duty = _round_money(amount_val * stamp_rate, decimals)
        transfer_raw = self.calculate_transfer_fee_raw(
            trade_date, amount_val, qty, security, security_type
        )
        transfer_fee = _round_money(transfer_raw, decimals)
        tax = _round_money(stamp_duty + transfer_fee, decimals)
        total_fee = _round_money(commission + tax, decimals)
        return FeeBreakdown(
            commission=commission,
            stamp_duty=stamp_duty,
            transfer_fee=transfer_fee,
            total_fee=total_fee,
            tax=tax,
        )

    def calculate_for_parent_order(
        self,
        *,
        parent_order_id: str,
        security: str,
        trade_date: Union[date, datetime, str],
        is_buy: bool,
        notional: float,
        shares: int,
        security_type: Optional[str] = None,
        commission_rate: Optional[float] = None,
        min_commission: Optional[float] = None,
        commit: bool = True,
    ) -> FeeBreakdown:
        """按母单当日累计台账计算增量税费，并在 commit=True 时更新台账。

        Args:
            parent_order_id: 母单标识（同一母单在当日多次分笔成交共享最低佣金门槛）。
            security: 标的代码。
            trade_date: 交易日期。
            is_buy: 是否为买入。
            notional: 本笔成交金额（元）。
            shares: 本笔成交股数。
            security_type: 可选证券类型。
            commission_rate: 可选覆盖佣金率。
            min_commission: 可选覆盖最低佣金。
            commit: 为 True 时将本次成交额与增量佣金记入台账；False 仅试算不修改状态。

        Returns:
            FeeBreakdown: 本笔增量费用明细。
        """
        day = _coerce_date(trade_date)
        key = (day, str(parent_order_id))
        prev_notional, prev_comm = self._parent_ledger.get(key, (0.0, 0.0))
        breakdown = self.calculate(
            security=security,
            trade_date=day,
            is_buy=is_buy,
            notional=notional,
            shares=shares,
            security_type=security_type,
            prev_cumulative_notional=prev_notional,
            prev_cumulative_commission=prev_comm,
            commission_rate=commission_rate,
            min_commission=min_commission,
        )
        if commit and notional > 0 and abs(int(shares)) > 0:
            self._parent_ledger[key] = (
                prev_notional + float(notional),
                prev_comm + breakdown.commission,
            )
        return breakdown
