"""add visits and charts; payments become chart children

Booking -> visit -> chart -> payment -> payment_transactions.
- visits: a real visit (booked / walk_in / no_reception). booking_id is optional.
- charts: one record inside a visit. payments.id = charts.id (joined table inheritance).
- payments: booking_id removed; reach the booking through chart -> visit.
- payment_transactions: one transaction = one payment method, grouped per collection.

Existing rows are converted in place: each checked-in or paid booking gets a booked
visit, each payment gets a chart with the same id, and each transaction gets
method 'card' and its own group id.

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
# A payment can be canceled only after every won was refunded (or none was paid).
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
        # A booked visit always has its booking; walk-in and no-reception never do.
        sa.CheckConstraint(
            "(visit_type = 'booked') = (booking_id IS NOT NULL)",
            name=op.f("ck_visits_booking_matches_type"),
        ),
        sa.ForeignKeyConstraint(["booking_id"], ["bookings.id"], name="fk_visits_booking"),
        sa.ForeignKeyConstraint(["shop_id"], ["shops.id"], name="fk_visits_shop"),
        sa.ForeignKeyConstraint(["customer_id"], ["customers.id"], name="fk_visits_customer"),
        # One booking leads to at most one visit; NULLs (walk-ins) are not limited.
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
        # Only payment charts exist for now; consultation/treatment join this list later.
        sa.CheckConstraint("type IN ('payment')", name=op.f("ck_charts_type")),
        sa.ForeignKeyConstraint(["visit_id"], ["visits.id"], name="fk_charts_visit"),
        mysql_engine="InnoDB",
        mysql_charset="utf8mb4",
    )

    # --- convert existing rows -------------------------------------------------
    # A booked visit for every checked-in booking and every booking that has a payment.
    # Check-in time comes from the outbox event; start_at is the fallback.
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
    # Each payment becomes a payment chart that keeps the payment's id.
    op.execute("""
        INSERT INTO charts (id, visit_id, type, created_at, updated_at)
        SELECT p.id, v.id, 'payment', p.created_at, p.updated_at
        FROM payments p JOIN visits v ON v.booking_id = p.booking_id
    """)

    # --- payments: booking_id out, id becomes charts.id ------------------------
    op.drop_constraint("fk_payments_booking", "payments", type_="foreignkey")
    op.drop_constraint("uq_payments_booking", "payments", type_="unique")
    op.drop_column("payments", "booking_id")
    # payment_transactions points at payments.id; MySQL refuses to MODIFY a
    # referenced column, so that foreign key is lifted around the change.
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

    # --- payment_transactions: method + collection group -----------------------
    op.add_column(
        "payment_transactions", sa.Column("method", sa.String(length=32), nullable=True)
    )
    op.add_column(
        "payment_transactions",
        sa.Column("payment_group_id", mysql.CHAR(length=36), nullable=True),
    )
    # History before this change has no method; record it as card, one group per row.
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
    # Canceled payments and visits without a booking have no place in the old model.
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
