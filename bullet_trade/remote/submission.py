"""作者：BruceLee。
职责：远程提交与迟到回报共用的订单标识；输入原请求键和同账户委托，返回唯一对应的回报。
上下游：大 QMT 适配器写入客户键，实时引擎只在结果未知时读取已有快照；无需配置或网络。
"""

import hashlib
from typing import Any, Dict, List, Optional

__all__ = ["qmt_submission_id", "order_matches_qmt_user_order_id", "find_submission_order"]

QMT_USER_ORDER_ID_MAX_LENGTH = 23


def qmt_submission_id(key: str) -> str:
    """输入原幂等键，按既有协议返回大 QMT 可回显的固定长度客户键。"""
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
    return "BT-" + digest[: QMT_USER_ORDER_ID_MAX_LENGTH - 3]


def order_matches_qmt_user_order_id(
    order: Dict[str, Any], qmt_user_order_id: str, *, original_key_matched: bool = False
) -> bool:
    """输入回报、预期客户键与原键匹配情况，返回至少一处精确回显且无客户键冲突的结果。"""
    if not qmt_user_order_id:
        return False
    identity_fields = [order.get("qmt_user_order_id"), order.get("m_strUserOrderId")]
    candidates = [
        order.get("qmt_user_order_id"),
        order.get("order_remark"),
        order.get("remark"),
        order.get("m_strRemark"),
        order.get("m_strUserOrderId"),
    ]
    raw = order.get("raw")
    if isinstance(raw, dict):
        identity_fields.extend([raw.get("qmt_user_order_id"), raw.get("m_strUserOrderId")])
        candidates.extend(
            [
                raw.get("qmt_user_order_id"),
                raw.get("m_strRemark"),
                raw.get("m_strUserOrderId"),
            ]
        )
    if any(
        str(item).strip() != qmt_user_order_id for item in identity_fields if item not in (None, "")
    ):
        return False
    # helper 可补全普通业务备注，但任何位置的非空 BT 客户键都不能相互冲突。
    if any(
        str(item or "").strip().startswith("BT-") and str(item).strip() != qmt_user_order_id
        for item in candidates
    ):
        return False
    return original_key_matched or any(
        str(item or "").strip() == qmt_user_order_id for item in candidates
    )


def find_submission_order(key: str, rows: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """输入幂等键与同一路由的委托列表，只返回唯一强键回报；歧义或未回显时返回 None。"""
    if not key:
        return None
    customer_id = qmt_submission_id(key)
    match = None
    for row in rows:
        if not isinstance(row, dict):
            continue
        actual = row.get("idempotency_key")
        if actual and actual != key:
            continue
        if not order_matches_qmt_user_order_id(
            row, customer_id, original_key_matched=actual == key
        ):
            continue
        if match is not None:
            return None
        match = row
    return match
