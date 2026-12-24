"""作者：BruceLee。

职责：验收实时引擎提交未知的原号与状态，不把含糊结果当作拒单或重发。
输入：公共order、真实LiveEngine、明确未知的异步Broker夹具；输出：单次写调用与保留语义。
上下游：RemoteSubmissionUnknownError由原适配器产生；本测试不连接SDK或任何服务。
约定：只检查一次明确意图，不禁止策略下一次明确产生新意图。
"""

import asyncio
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from bullet_trade.core.globals import reset_globals
from bullet_trade.core.live_engine import LiveEngine
from bullet_trade.core.live_runtime import init_live_runtime
from bullet_trade.core.models import OrderStatus
from bullet_trade.core.orders import LimitOrderStyle, cancel_order, clear_order_queue, order
from bullet_trade.core.runtime import set_current_engine
from bullet_trade.remote import RemoteSubmissionUnknownError
from bullet_trade.server.adapters.big_qmt import _ensure_gateway_submission_identity


@pytest.mark.parametrize("identity", ["original", "big_qmt", "adapter"])
def test_unknown_keeps_original_key_and_is_not_requeued(tmp_path, identity):
    """输入临时目录及柜台回显类型，无返回；未知不重发，迟到部分成交可按柜台号查撤。"""
    reset_globals()
    clear_order_queue()
    path = tmp_path / "strategy.py"
    path.write_text("def initialize(context):\n    pass\n")
    runtime = str(tmp_path / "runtime")
    init_live_runtime(runtime)
    unknown = RemoteSubmissionUnknownError(
        "broker.place_order", "original-key", {"account_key": "a", "reference": "original"}
    )
    rows = []
    broker = SimpleNamespace(
        buy=AsyncMock(side_effect=unknown),
        cancel_order=AsyncMock(return_value=True),
        account_key="a",
        get_positions=lambda: [],
        get_orders=lambda: rows,
        get_trades=lambda: [],
        supports_account_sync=lambda: False,
    )
    engine = LiveEngine(
        path,
        broker_factory=lambda: broker,
        live_config={
            "runtime_dir": runtime,
            "risk_check_enabled": False,
            "g_autosave_enabled": False,
        },
    )
    engine.broker = broker
    engine.context.portfolio.available_cash = 100000
    engine.context.portfolio.total_value = 100000
    set_current_engine(engine)
    try:
        request = order("510300.XSHG", 100, LimitOrderStyle(3))

        async def exercise():
            """无输入返回；反复处理真实队列，原未知意图不能被再次提交。"""
            await engine._process_orders(datetime(2026, 10, 9, 10))
            await engine._process_orders(datetime(2026, 10, 9, 10, 1))

        asyncio.run(exercise())
        assert broker.buy.await_count == 1
        assert request.status is OrderStatus.new
        assert request.extra["submission_state"] == "unknown"
        assert request.extra["idempotency_key"] == "original-key"

        partial = dict(
            order_id="late",
            account_key="a",
            security="510300.SH",
            side="BUY",
            amount=100,
            filled=40,
            status="partly_filled",
        )
        customer = {"idempotency_key": "original-key"}
        _ensure_gateway_submission_identity(customer)
        if identity == "big_qmt":
            partial["raw"] = {"m_strUserOrderId": customer["qmt_user_order_id"]}
        else:
            partial["idempotency_key"] = "original-key"

        for invalid in (
            [
                dict(
                    partial,
                    raw={},
                    idempotency_key=None,
                    order_remark=request.extra["order_remark"],
                )
            ],
            [dict(partial, account_key="b")],
            [dict(partial, side="SELL")],
            [dict(partial, security="510500.SH")],
            [dict(partial, amount=200)],
            [dict(partial, qmt_user_order_id="BT-other")],
            [dict(partial, raw={"m_strUserOrderId": "BT-other"})],
            [dict(partial, sub_account_id="other")],
            [partial, dict(partial, order_id="other")],
        ):
            rows[:] = invalid
            assert request.order_id in engine.get_open_orders()
            assert request.extra["submission_state"] == "unknown"
        rows[:] = [partial]
        broker.account_key = "b"
        engine.get_orders()
        assert request.extra["submission_state"] == "unknown"
        broker.account_key = "a"
        if identity == "adapter":
            checked = []

            def matches(original, snapshot):
                """输入原请求及候选快照，记录核对参数，模拟异常、无结论、冲突及最终匹配。"""
                checked.append((original["idempotency_key"], original["reference"]))
                if snapshot.get("reference") == "error":
                    raise ValueError("暂不能确认")
                return snapshot.get("reference") and snapshot["reference"] == original["reference"]

            broker.matches_recovered_order = matches
            for reference in ("error", None, "other"):
                rows[:] = [dict(partial, reference=reference)]
                engine.get_orders()
                assert request.extra["submission_state"] == "unknown"
                assert not getattr(request, "_broker_order_id", None)
                assert not request.filled
            rows[:] = [dict(partial, reference="original")]
            assert checked == [("original-key", "original")] * 3
        assert engine.get_open_orders()[request.order_id] is request
        assert request.status is OrderStatus.filling and request.filled == 40
        assert request.extra["submission_state"] == "accepted"
        assert not engine.get_orders(from_broker=True)["late"].extra["is_external"]
        if identity == "big_qmt":
            assert cancel_order(request)
            broker.cancel_order.assert_awaited_once_with("late")
            rows[:] = [dict(order_id="late", status="partly_canceled", filled=40)]
        else:
            rows[:] = [dict(order_id="late", status="filled", filled=100)]
        assert not engine.get_open_orders()
        assert request.filled == rows[0]["filled"]
        assert request.status.value == rows[0]["status"]
        assert broker.buy.await_count == 1
    finally:
        set_current_engine(None)
        clear_order_queue()
        reset_globals()
