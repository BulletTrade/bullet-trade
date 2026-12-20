"""通用盘口撮合、集合竞价撮合与 A 股历史税费模型单元测试。

作者: BruceLee
职责: 验证五档吃单撮合、集合竞价穿价与三限参与率、科创板最小手数及历史税费分界日。
主要输入: 合成五档盘口、集合竞价参数、证券代码与不同历史交易日。
主要输出: 确定性撮合结果、拒单原因与税费拆分断言。
上下游关系: 直接测试 bullet_trade.core.orderbook_matching 模块，不依赖网络或外部数据。
关键环境或配置约定: 纯内存离线单元测试，金额默认按分舍入。
"""

from __future__ import annotations

from datetime import date

import pytest

from bullet_trade.core.orderbook_matching import (
    ChinaHistoricalFeeModel,
    OrderBookLevel,
    is_star_market,
    match_call_auction_order,
    match_orderbook_levels,
    normalize_a_share_quantity,
)


def test_orderbook_multi_level_sweep_depth_ratio_and_slippage():
    """验证五档吃单加权均价、盘口深度折扣及半跳额外滑点。"""
    asks = [
        OrderBookLevel(1.000, 1000),
        OrderBookLevel(1.001, 2000),
        OrderBookLevel(1.002, 2000),
    ]
    bids = [OrderBookLevel(0.999, 1000)]

    # depth_ratio=0.5：第一档可用 500 股，第二档可用 1000 股；买 1000 股需吃 500@1.000 + 500@1.001
    # extra_slippage=0.0005（半跳）：成交价分别为 1.0005 和 1.0015，均价 1.001
    res = match_orderbook_levels(
        security="510300.XSHG",
        is_buy=True,
        quantity=1000,
        asks=asks,
        bids=bids,
        high_limit=1.100,
        low_limit=0.900,
        depth_ratio=0.5,
        extra_slippage=0.0005,
    )
    assert res.status == "filled"
    assert res.filled_quantity == 1000
    assert res.remaining_quantity == 0
    assert res.avg_price == pytest.approx(1.001, abs=1e-9)
    assert len(res.level_fills) == 2
    assert res.level_fills[0][0] == pytest.approx(1.0005, abs=1e-9)
    assert res.level_fills[0][1] == 500
    assert res.level_fills[1][0] == pytest.approx(1.0015, abs=1e-9)
    assert res.level_fills[1][1] == 500


def test_orderbook_cross_order_consumption_prevents_double_fill():
    """验证共享 consumed_volumes 防止同帧/跨帧拆单重复吃单并绕过 depth_ratio。"""
    asks = [(10.00, 1000), (10.01, 1000)]
    bids = [(9.99, 1000)]
    consumed = {}

    first = match_orderbook_levels(
        security="000001.XSHE",
        is_buy=True,
        quantity=500,
        asks=asks,
        bids=bids,
        depth_ratio=0.5,
        consumed_volumes=consumed,
    )
    assert first.filled_quantity == 500
    assert first.avg_price == pytest.approx(10.00)

    # 第一档 1000 股在 depth_ratio=0.5 下已被吃满，第二笔只能吃第二档 500 股
    second = match_orderbook_levels(
        security="000001.XSHE",
        is_buy=True,
        quantity=1000,
        asks=asks,
        bids=bids,
        depth_ratio=0.5,
        consumed_volumes=consumed,
    )
    assert second.status == "partial"
    assert second.filled_quantity == 500
    assert second.remaining_quantity == 500
    assert second.avg_price == pytest.approx(10.01)

    # 两档均已耗尽，第三笔不能成交
    third = match_orderbook_levels(
        security="000001.XSHE",
        is_buy=True,
        quantity=100,
        asks=asks,
        bids=bids,
        depth_ratio=0.5,
        consumed_volumes=consumed,
    )
    assert third.filled_quantity == 0
    assert third.reject_reason == "insufficient_depth"


def test_orderbook_one_sided_limit_and_missing_bbo():
    """验证单边封板与缺对手盘明确拒单，绝不以 0 价成交。"""
    # 涨停封板：无卖盘，买一在涨停价
    up_limit = match_orderbook_levels(
        security="000001.XSHE",
        is_buy=True,
        quantity=100,
        asks=[(0.0, 0.0)],
        bids=[(11.00, 50000)],
        high_limit=11.00,
        low_limit=9.00,
    )
    assert up_limit.status == "rejected"
    assert up_limit.filled_quantity == 0
    assert up_limit.avg_price == 0.0
    assert up_limit.reject_reason == "price_at_upper_limit"

    # 跌停封板：无买盘，卖一在跌停价
    down_limit = match_orderbook_levels(
        security="000001.XSHE",
        is_buy=False,
        quantity=100,
        asks=[(9.00, 50000)],
        bids=[(0.0, 0.0)],
        high_limit=11.00,
        low_limit=9.00,
    )
    assert down_limit.status == "rejected"
    assert down_limit.filled_quantity == 0
    assert down_limit.reject_reason == "price_at_lower_limit"

    # 正常价位但缺对手盘 -> missing_bbo
    missing = match_orderbook_levels(
        security="000001.XSHE",
        is_buy=True,
        quantity=100,
        asks=[],
        bids=[(10.00, 1000)],
        high_limit=11.00,
        low_limit=9.00,
    )
    assert missing.status == "rejected"
    assert missing.filled_quantity == 0
    assert missing.reject_reason == "missing_bbo"


def test_orderbook_price_limit_clamping_and_star_min_lot():
    """验证涨跌停价格钳位、科创板 688/689 200 股起买及卖全仓零股放行。"""
    assert is_star_market("688001.XSHG") is True
    assert is_star_market("689009.XSHG") is True
    assert is_star_market("600519.XSHG") is False
    assert is_star_market("000001.XSHE") is False

    assert normalize_a_share_quantity("688001.XSHG", 100, True, enforce_star_min_lot=True) == 0
    assert normalize_a_share_quantity("688001.XSHG", 250, True, enforce_star_min_lot=True) == 200
    assert (
        normalize_a_share_quantity("688001.XSHG", 150, False, closeable_amount=150, enforce_star_min_lot=True)
        == 150
    )

    # 科创板买 100 股取消
    star_small = match_orderbook_levels(
        security="688001.XSHG",
        is_buy=True,
        quantity=100,
        asks=[(50.00, 1000)],
        bids=[(49.99, 1000)],
        enforce_star_min_lot=True,
    )
    assert star_small.filled_quantity == 0
    assert star_small.reject_reason == "below_star_min_lot"

    # 买价加滑点不能超过涨停价
    clamped = match_orderbook_levels(
        security="688001.XSHG",
        is_buy=True,
        quantity=200,
        asks=[(59.98, 1000)],
        bids=[(59.97, 1000)],
        high_limit=60.00,
        extra_slippage=0.05,
        enforce_star_min_lot=True,
    )
    assert clamped.status == "filled"
    assert clamped.filled_quantity == 200
    assert clamped.avg_price == pytest.approx(60.00)

    # 卖全仓 135 股零股允许一次性出清
    sell_odd = match_orderbook_levels(
        security="688001.XSHG",
        is_buy=False,
        quantity=135,
        asks=[(50.01, 1000)],
        bids=[(50.00, 1000)],
        closeable_amount=135,
        enforce_star_min_lot=True,
    )
    assert sell_odd.status == "filled"
    assert sell_odd.filled_quantity == 135


def test_call_auction_strict_crossing_and_three_caps():
    """验证集合竞价严格穿价与三限参与率上限（指示量/竞价量/20日均额）。"""
    # strict_crossing=True：买限价等于开盘价不能成交
    not_crossed_buy = match_call_auction_order(
        security="000001.XSHE",
        is_buy=True,
        quantity=1000,
        open_price=10.00,
        auction_volume=50000,
        limit_price=10.00,
        strict_crossing=True,
    )
    assert not_crossed_buy.filled_quantity == 0
    assert not_crossed_buy.reject_reason == "limit_not_crossed"

    # 卖限价等于开盘价同样不能严格穿价成交
    not_crossed_sell = match_call_auction_order(
        security="000001.XSHE",
        is_buy=False,
        quantity=1000,
        open_price=10.00,
        auction_volume=50000,
        limit_price=10.00,
        strict_crossing=True,
    )
    assert not_crossed_sell.filled_quantity == 0
    assert not_crossed_sell.reject_reason == "limit_not_crossed"

    # 买限价严格高于开盘价，触发三限参与率取最小值：
    # indicative: 20000 * 0.1 = 2000 股
    # auction:    10000 * 0.1 = 1000 股
    # adv20:      500000 * 0.01 / 10.0 = 500 股 -> 最小上限 500 股
    capped = match_call_auction_order(
        security="000001.XSHE",
        is_buy=True,
        quantity=1500,
        open_price=10.00,
        auction_volume=10000,
        limit_price=10.10,
        strict_crossing=True,
        indicative_volume=20000,
        adv20_money=500000.0,
        indicative_participation_cap=0.10,
        auction_participation_cap=0.10,
        adv20_participation_cap=0.01,
    )
    assert capped.status == "partial"
    assert capped.filled_quantity == 500
    assert capped.exec_price == pytest.approx(10.00)
    assert capped.max_allowed_quantity == 500
    assert capped.cap_breakdown == {"indicative": 2000, "auction": 1000, "adv20": 500}


def test_call_auction_conservative_limit_down_buy():
    """验证集合竞价跌停被动买入保守开关。"""
    # 开启保守开关：跌停价挂单买入被拦
    conservative = match_call_auction_order(
        security="000001.XSHE",
        is_buy=True,
        quantity=500,
        open_price=9.00,
        auction_volume=20000,
        limit_price=9.00,
        low_limit=9.00,
        high_limit=11.00,
        strict_crossing=True,
        conservative_limit_down_buy=True,
    )
    assert conservative.filled_quantity == 0
    assert conservative.reject_reason == "conservative_limit_down_buy"

    # 关闭保守开关：跌停被动买入可成交
    permissive = match_call_auction_order(
        security="000001.XSHE",
        is_buy=True,
        quantity=500,
        open_price=9.00,
        auction_volume=20000,
        limit_price=9.00,
        low_limit=9.00,
        high_limit=11.00,
        strict_crossing=True,
        conservative_limit_down_buy=False,
    )
    assert permissive.status == "filled"
    assert permissive.filled_quantity == 500
    assert permissive.exec_price == pytest.approx(9.00)


def test_china_historical_fee_model_cutovers_and_etf_exemptions():
    """验证中国 A 股印花税与三阶段过户费历史分界日，以及 ETF 豁免规则。"""
    model = ChinaHistoricalFeeModel(commission_rate=0.0003, min_commission=5.0, round_decimals=4)

    # 1. 2015-07-31：沪市面值千 0.3（1000 股 -> 0.30 元），深市成交额千 0.0255，卖方印花税千 1
    sh_2015 = model.calculate(
        security="600519.XSHG",
        trade_date=date(2015, 7, 31),
        is_buy=False,
        notional=100_000.0,
        shares=1000,
    )
    assert sh_2015.stamp_duty == pytest.approx(100.0)
    assert sh_2015.transfer_fee == pytest.approx(0.3)
    assert sh_2015.commission == pytest.approx(30.0)

    sz_2015 = model.calculate(
        security="000001.XSHE",
        trade_date=date(2015, 7, 31),
        is_buy=True,
        notional=100_000.0,
        shares=10000,
    )
    assert sz_2015.stamp_duty == pytest.approx(0.0)
    assert sz_2015.transfer_fee == pytest.approx(2.55)

    # 2. 2015-08-01 ~ 2022-04-28：双边过户费千 0.02（万 0.2）
    mid_stage = model.calculate(
        security="600519.XSHG",
        trade_date=date(2022, 4, 28),
        is_buy=True,
        notional=100_000.0,
        shares=100,
    )
    assert mid_stage.transfer_fee == pytest.approx(2.0)

    # 3. 2022-04-29 起：双边过户费千 0.01（万 0.1）；2023-08-27 仍为千 1 印花税
    before_stamp_cut = model.calculate(
        security="600519.XSHG",
        trade_date=date(2023, 8, 27),
        is_buy=False,
        notional=100_000.0,
        shares=100,
    )
    assert before_stamp_cut.transfer_fee == pytest.approx(1.0)
    assert before_stamp_cut.stamp_duty == pytest.approx(100.0)

    # 4. 2023-08-28 起：卖出印花税降至万 5
    after_stamp_cut = model.calculate(
        security="600519.XSHG",
        trade_date=date(2023, 8, 28),
        is_buy=False,
        notional=100_000.0,
        shares=100,
    )
    assert after_stamp_cut.transfer_fee == pytest.approx(1.0)
    assert after_stamp_cut.stamp_duty == pytest.approx(50.0)

    # 5. ETF/LOF 免印花税、免过户费
    etf_sell = model.calculate(
        security="510300.XSHG",
        trade_date=date(2020, 6, 1),
        is_buy=False,
        notional=100_000.0,
        shares=25000,
        security_type="fund",
    )
    assert etf_sell.stamp_duty == 0.0
    assert etf_sell.transfer_fee == 0.0
    assert etf_sell.commission == pytest.approx(30.0)


def test_china_historical_fee_model_parent_order_incremental_min_commission():
    """验证母单当日分笔成交按累计成交额增量补足最低佣金。"""
    model = ChinaHistoricalFeeModel(commission_rate=0.0003, min_commission=5.0, round_decimals=2)
    day = date(2024, 5, 10)

    # 第 1 笔 5000 元：5000 * 0.0003 = 1.50 < 5.00 -> 扣 5.00
    f1 = model.calculate_for_parent_order(
        parent_order_id="P001",
        security="510300.XSHG",
        trade_date=day,
        is_buy=True,
        notional=5000.0,
        shares=1000,
    )
    assert f1.commission == pytest.approx(5.0)

    # 第 2 笔 5000 元：累计 10000 元 -> 10000 * 0.0003 = 3.00 < 5.00 -> 增量佣金 0.00
    f2 = model.calculate_for_parent_order(
        parent_order_id="P001",
        security="510300.XSHG",
        trade_date=day,
        is_buy=True,
        notional=5000.0,
        shares=1000,
    )
    assert f2.commission == pytest.approx(0.0)

    # 第 3 笔 20000 元：累计 30000 元 -> 30000 * 0.0003 = 9.00 -> 增量佣金 4.00
    f3 = model.calculate_for_parent_order(
        parent_order_id="P001",
        security="510300.XSHG",
        trade_date=day,
        is_buy=True,
        notional=20000.0,
        shares=4000,
    )
    assert f3.commission == pytest.approx(4.0)
    assert (f1.commission + f2.commission + f3.commission) == pytest.approx(9.0)
