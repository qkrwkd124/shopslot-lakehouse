"""방문·차트 추가, 수납을 차트의 자식으로 전환

예약 -> 방문 -> 차트 -> 수납 -> 수납 거래.
- visits: 실제 방문(booked / walk_in / no_reception). booking_id는 없을 수 있다.
- charts: 방문 안의 업무 기록. payments.id = charts.id (Joined Table Inheritance).
- payments: booking_id를 지운다. 예약은 차트 -> 방문을 따라가 찾는다.
- payment_transactions: 거래 1건 = 결제수단 1개, 1회 수납 묶음은 payment_group_id.

기존 행은 그대로 변환한다. 체크인했거나 결제가 있는 예약마다 booked 방문을 만들고,
결제마다 같은 id의 차트를 만들고, 기존 거래는 method 'card'와 거래별 묶음 id로 채운다.

Revision ID: 20261129_0003
Revises: 20261119_0002
"""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import mysql


revision = "20261129_0003"
down_revision = "20261119_0002"

BIGINT = mysql.BIGINT(unsigned=True)
TIMESTAMP = mysql.DATETIME(fsp=6)
CREATED_AT = sa.text("CURRENT_TIMESTAMP(6)")
UPDATED_AT = sa.text("CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)")

OLD_STATUS_CHECK = (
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
# 받은 돈을 모두 환불했거나(또는 받은 적이 없으면) 취소할 수 있다. 0004에서 거래가 없을 때만으로 강화.
NEW_STATUS_CHECK = (
    OLD_STATUS_CHECK + " OR "
    "(payment_status = 'canceled' AND paid_amount_krw = 0 "
    "AND unpaid_amount_krw = 0 AND needs_repayment = 0)"
)


def upgrade() -> None:
    op.create_table(
        "visits",
        sa.Column("id", BIGINT, primary_key=True, autoincrement=True),
        sa.Column("booking_id", BIGINT, nullable=True),
        sa.Column("shop_id", BIGINT, nullable=False),
        sa.Column("customer_id", BIGINT, nullable=False),
        sa.Column("visit_type", sa.String(length=32), nullable=False),
        sa.Column("checked_in_at", TIMESTAMP, nullable=False),
        sa.Column("created_at", TIMESTAMP, nullable=False, server_default=CREATED_AT),
        sa.Column("updated_at", TIMESTAMP, nullable=False, server_default=UPDATED_AT),
        sa.CheckConstraint(
            "visit_type IN ('booked', 'walk_in', 'no_reception')",
            name=op.f("ck_visits_type"),
        ),
        # 예약 방문은 항상 booking_id가 있고, 워크인·접수없음은 항상 없다.
        sa.CheckConstraint(
            "(visit_type = 'booked') = (booking_id IS NOT NULL)",
            name=op.f("ck_visits_booking_matches_type"),
        ),
        sa.ForeignKeyConstraint(["booking_id"], ["bookings.id"], name="fk_visits_booking"),
        sa.ForeignKeyConstraint(["shop_id"], ["shops.id"], name="fk_visits_shop"),
        sa.ForeignKeyConstraint(["customer_id"], ["customers.id"], name="fk_visits_customer"),
        # 예약 1건은 방문 최대 1건. NULL(워크인)은 UNIQUE에 걸리지 않는다.
        sa.UniqueConstraint("booking_id", name="uq_visits_booking"),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )
    op.create_index("idx_visits_shop_checked_in", "visits", ["shop_id", "checked_in_at"])
    op.create_index(
        "idx_visits_customer_checked_in", "visits", ["customer_id", "checked_in_at"]
    )

    op.create_table(
        "charts",
        sa.Column("id", BIGINT, primary_key=True, autoincrement=True),
        sa.Column("visit_id", BIGINT, nullable=False),
        sa.Column("type", sa.String(length=32), nullable=False),
        sa.Column("created_at", TIMESTAMP, nullable=False, server_default=CREATED_AT),
        sa.Column("updated_at", TIMESTAMP, nullable=False, server_default=UPDATED_AT),
        # 지금은 수납 차트만 있다. 상담·진료는 나중에 이 목록에 추가한다.
        sa.CheckConstraint("type IN ('payment')", name=op.f("ck_charts_type")),
        sa.ForeignKeyConstraint(["visit_id"], ["visits.id"], name="fk_charts_visit"),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )

    # --- 기존 행 변환 ------------------------------------------------------------
    # 체크인했거나 결제가 있는 예약마다 booked 방문을 만든다.
    # 체크인 시각은 outbox의 checked_in 이벤트 시각, 없으면 start_at을 쓴다.
    op.execute("""
        INSERT INTO visits (booking_id, shop_id, customer_id, visit_type, checked_in_at)
        SELECT b.id, b.shop_id, b.customer_id, 'booked',
               COALESCE(
                 (SELECT MIN(o.event_time) FROM outbox_events o
                  WHERE o.aggregate_type = 'booking'
                    AND o.aggregate_id = CAST(b.id AS CHAR)
                    AND o.event_type = 'checked_in'),
                 b.start_at)
        FROM bookings b
        WHERE b.status = 'checked_in'
           OR EXISTS (SELECT 1 FROM payments p WHERE p.booking_id = b.id)
    """)
    # 결제마다 같은 id를 가진 수납 차트를 만든다.
    op.execute("""
        INSERT INTO charts (id, visit_id, type, created_at, updated_at)
        SELECT p.id, v.id, 'payment', p.created_at, p.updated_at
        FROM payments p JOIN visits v ON v.booking_id = p.booking_id
    """)

    # --- payments: booking_id 제거, id를 charts.id FK로 --------------------------
    op.drop_constraint("fk_payments_booking", "payments", type_="foreignkey")
    op.drop_constraint("uq_payments_booking", "payments", type_="unique")
    op.drop_column("payments", "booking_id")
    # payment_transactions가 payments.id를 참조한다. MySQL은 참조되는 컬럼을
    # MODIFY할 수 없어서, 변경하는 동안 그 FK를 잠시 내렸다가 다시 건다.
    op.drop_constraint(
        "fk_payment_transactions_payment", "payment_transactions", type_="foreignkey"
    )
    op.alter_column(
        "payments", "id", existing_type=BIGINT, existing_nullable=False, autoincrement=False
    )
    op.create_foreign_key(
        "fk_payment_transactions_payment",
        "payment_transactions", "payments", ["payment_id"], ["id"],
    )
    op.create_foreign_key("fk_payments_chart", "payments", "charts", ["id"], ["id"])
    op.drop_constraint("chk_payments_status_matches_amounts", "payments", type_="check")
    op.create_check_constraint(
        "chk_payments_status_matches_amounts", "payments", NEW_STATUS_CHECK
    )

    # --- payment_transactions: 결제수단 + 수납 묶음 ------------------------------
    op.add_column(
        "payment_transactions", sa.Column("method", sa.String(length=32), nullable=True)
    )
    op.add_column(
        "payment_transactions",
        sa.Column("payment_group_id", mysql.CHAR(length=36), nullable=True),
    )
    # 변경 전 거래에는 결제수단 정보가 없다. card로 기록하고 거래마다 묶음 하나씩.
    op.execute(
        "UPDATE payment_transactions SET method = 'card', payment_group_id = UUID()"
    )
    op.alter_column(
        "payment_transactions", "method",
        existing_type=sa.String(length=32), nullable=False,
    )
    op.alter_column(
        "payment_transactions", "payment_group_id",
        existing_type=mysql.CHAR(length=36), nullable=False,
    )
    op.create_check_constraint(
        op.f("ck_payment_transactions_method"),
        "payment_transactions",
        "method IN ('card', 'cash', 'bank_transfer', 'easy_pay')",
    )
    op.create_index(
        "idx_payment_transactions_group", "payment_transactions", ["payment_group_id"]
    )


def downgrade() -> None:
    # 취소된 수납과 예약 없는 방문은 이전 모델에 자리가 없다(되돌리기 전에 정리 필요).
    op.drop_index("idx_payment_transactions_group", table_name="payment_transactions")
    op.drop_constraint(
        op.f("ck_payment_transactions_method"), "payment_transactions", type_="check"
    )
    op.drop_column("payment_transactions", "payment_group_id")
    op.drop_column("payment_transactions", "method")

    op.drop_constraint("chk_payments_status_matches_amounts", "payments", type_="check")
    op.create_check_constraint(
        "chk_payments_status_matches_amounts", "payments", OLD_STATUS_CHECK
    )
    op.drop_constraint("fk_payments_chart", "payments", type_="foreignkey")
    op.drop_constraint(
        "fk_payment_transactions_payment", "payment_transactions", type_="foreignkey"
    )
    op.alter_column(
        "payments", "id", existing_type=BIGINT, existing_nullable=False, autoincrement=True
    )
    op.create_foreign_key(
        "fk_payment_transactions_payment",
        "payment_transactions", "payments", ["payment_id"], ["id"],
    )
    op.add_column("payments", sa.Column("booking_id", BIGINT, nullable=True))
    op.execute("""
        UPDATE payments p
        JOIN charts c ON c.id = p.id
        JOIN visits v ON v.id = c.visit_id
        SET p.booking_id = v.booking_id
    """)
    op.alter_column("payments", "booking_id", existing_type=BIGINT, nullable=False)
    op.create_unique_constraint("uq_payments_booking", "payments", ["booking_id"])
    op.create_foreign_key(
        "fk_payments_booking", "payments", "bookings", ["booking_id"], ["id"]
    )

    op.drop_table("charts")
    op.drop_table("visits")
