"""수납 취소는 거래가 한 번도 없을 때만 허용

취소는 잘못 만든 청구를 없애는 것이다. 수납·환불 거래가 한 번도 없는
요청 상태(payout = 0, refund = 0)에서만 canceled가 될 수 있다.
돈이 오간 수납은 환불로 정리하고 환불 상태로 남기며, 그 뒤에 취소하지 않는다.

Revision ID: 20261209_0004
Revises: 20261129_0003
"""

from alembic import op


revision = "20261209_0004"
down_revision = "20261129_0003"

BASE_STATUS_CHECK = (
    "(payment_status = 'unpaid' AND paid_amount_krw < request_amount_krw "
    "AND unpaid_amount_krw = request_amount_krw - paid_amount_krw) OR "
    "(payment_status = 'paid' AND paid_amount_krw = request_amount_krw "
    "AND unpaid_amount_krw = 0 AND needs_repayment = 0) OR "
    "(payment_status = 'partially_refunded' AND paid_amount_krw > 0 "
    "AND paid_amount_krw < request_amount_krw AND refund_amount_krw > 0 "
    "AND unpaid_amount_krw = 0 AND needs_repayment = 0) OR "
    "(payment_status = 'refunded' AND paid_amount_krw = 0 "
    "AND refund_amount_krw > 0 AND unpaid_amount_krw = 0 "
    "AND needs_repayment = 0)"
)
# 0003 규칙: 환불로 paid가 0이 되면 취소 가능.
CANCEL_AFTER_REFUND = (
    BASE_STATUS_CHECK + " OR "
    "(payment_status = 'canceled' AND paid_amount_krw = 0 "
    "AND unpaid_amount_krw = 0 AND needs_repayment = 0)"
)
# 0004 규칙: 거래가 한 번도 없을 때만 취소 가능.
CANCEL_WITHOUT_TRANSACTIONS = (
    BASE_STATUS_CHECK + " OR "
    "(payment_status = 'canceled' AND payout_amount_krw = 0 "
    "AND refund_amount_krw = 0 AND paid_amount_krw = 0 "
    "AND unpaid_amount_krw = 0 AND needs_repayment = 0)"
)


def upgrade() -> None:
    op.drop_constraint("chk_payments_status_matches_amounts", "payments", type_="check")
    op.create_check_constraint(
        "chk_payments_status_matches_amounts", "payments", CANCEL_WITHOUT_TRANSACTIONS
    )


def downgrade() -> None:
    op.drop_constraint("chk_payments_status_matches_amounts", "payments", type_="check")
    op.create_check_constraint(
        "chk_payments_status_matches_amounts", "payments", CANCEL_AFTER_REFUND
    )
