from __future__ import annotations

from datetime import date, datetime
from typing import Any

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    Index,
    JSON,
    String,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.mysql import BIGINT, CHAR, DATETIME, INTEGER, SMALLINT
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, BaseModel


class Shop(BaseModel):
    __tablename__ = "shops"
    __table_args__ = (
        CheckConstraint(
            "closed_on >= opened_on",
            name="operating_dates",
        ),
    )

    shop_name: Mapped[str] = mapped_column(String(100))
    region: Mapped[str] = mapped_column(String(64))
    is_active: Mapped[bool] = mapped_column(Boolean, server_default=text("1"))
    opened_on: Mapped[date | None] = mapped_column(Date)
    closed_on: Mapped[date | None] = mapped_column(Date)

    services: Mapped[list[Service]] = relationship(back_populates="shop")
    staffs: Mapped[list[Staff]] = relationship(back_populates="shop")
    bookings: Mapped[list[Booking]] = relationship(back_populates="shop")
    visits: Mapped[list[Visit]] = relationship(back_populates="shop")


class Customer(BaseModel):
    __tablename__ = "customers"

    segment: Mapped[str] = mapped_column(String(32))

    bookings: Mapped[list[Booking]] = relationship(back_populates="customer")
    visits: Mapped[list[Visit]] = relationship(back_populates="customer")


class Service(BaseModel):
    __tablename__ = "services"
    __table_args__ = (
        CheckConstraint("list_price_krw >= 0", name="services_price_nonnegative"),
        CheckConstraint("duration_minutes > 0", name="services_duration_positive"),
        Index("idx_services_shop_active", "shop_id", "is_active"),
    )

    shop_id: Mapped[int] = mapped_column(ForeignKey("shops.id", name="fk_services_shop"))
    service_name: Mapped[str] = mapped_column(String(100))
    list_price_krw: Mapped[int] = mapped_column(INTEGER(unsigned=True))
    duration_minutes: Mapped[int] = mapped_column(SMALLINT(unsigned=True))
    is_active: Mapped[bool] = mapped_column(Boolean, server_default=text("1"))

    shop: Mapped[Shop] = relationship(back_populates="services")
    bookings: Mapped[list[Booking]] = relationship(back_populates="service")


class Staff(BaseModel):
    __tablename__ = "staffs"
    __table_args__ = (Index("idx_staffs_shop_active", "shop_id", "is_active"),)

    shop_id: Mapped[int] = mapped_column(ForeignKey("shops.id", name="fk_staffs_shop"))
    staff_name: Mapped[str] = mapped_column(String(100))
    is_active: Mapped[bool] = mapped_column(Boolean, server_default=text("1"))

    shop: Mapped[Shop] = relationship(back_populates="staffs")
    bookings: Mapped[list[Booking]] = relationship(back_populates="staff")


class Booking(BaseModel):
    __tablename__ = "bookings"
    __table_args__ = (
        CheckConstraint("booked_price_krw >= 0", name="bookings_price_nonnegative"),
        Index("idx_bookings_shop_start", "shop_id", "start_at"),
        Index("idx_bookings_customer_start", "customer_id", "start_at"),
        Index("idx_bookings_service_start", "service_id", "start_at"),
        Index("idx_bookings_staff_start", "staff_id", "start_at"),
    )

    shop_id: Mapped[int] = mapped_column(ForeignKey("shops.id", name="fk_bookings_shop"))
    customer_id: Mapped[int] = mapped_column(
        ForeignKey("customers.id", name="fk_bookings_customer")
    )
    service_id: Mapped[int] = mapped_column(
        ForeignKey("services.id", name="fk_bookings_service")
    )
    staff_id: Mapped[int] = mapped_column(
        ForeignKey("staffs.id", name="fk_bookings_staff")
    )
    start_at: Mapped[datetime] = mapped_column(DATETIME(fsp=6))
    status: Mapped[str] = mapped_column(String(32))
    booked_price_krw: Mapped[int] = mapped_column(INTEGER(unsigned=True))
    cancelled_at: Mapped[datetime | None] = mapped_column(DATETIME(fsp=6))

    shop: Mapped[Shop] = relationship(back_populates="bookings")
    customer: Mapped[Customer] = relationship(back_populates="bookings")
    service: Mapped[Service] = relationship(back_populates="bookings")
    staff: Mapped[Staff] = relationship(back_populates="bookings")
    visit: Mapped[Visit | None] = relationship(back_populates="booking", uselist=False)


class Visit(BaseModel):
    """A real visit. Booked visits come from a booking; walk-in and no-reception do not."""

    __tablename__ = "visits"
    __table_args__ = (
        CheckConstraint(
            "visit_type IN ('booked', 'walk_in', 'no_reception')", name="type"
        ),
        CheckConstraint(
            "(visit_type = 'booked') = (booking_id IS NOT NULL)",
            name="booking_matches_type",
        ),
        UniqueConstraint("booking_id", name="uq_visits_booking"),
        Index("idx_visits_shop_checked_in", "shop_id", "checked_in_at"),
        Index("idx_visits_customer_checked_in", "customer_id", "checked_in_at"),
    )

    booking_id: Mapped[int | None] = mapped_column(
        ForeignKey("bookings.id", name="fk_visits_booking")
    )
    shop_id: Mapped[int] = mapped_column(ForeignKey("shops.id", name="fk_visits_shop"))
    customer_id: Mapped[int] = mapped_column(
        ForeignKey("customers.id", name="fk_visits_customer")
    )
    visit_type: Mapped[str] = mapped_column(String(32))
    checked_in_at: Mapped[datetime] = mapped_column(DATETIME(fsp=6))

    booking: Mapped[Booking | None] = relationship(back_populates="visit")
    shop: Mapped[Shop] = relationship(back_populates="visits")
    customer: Mapped[Customer] = relationship(back_populates="visits")
    charts: Mapped[list[Chart]] = relationship(back_populates="visit")


class Chart(BaseModel):
    """Parent of every record made during a visit (joined table inheritance)."""

    __tablename__ = "charts"
    __table_args__ = (CheckConstraint("type IN ('payment')", name="type"),)
    __mapper_args__ = {"polymorphic_on": "type"}

    visit_id: Mapped[int] = mapped_column(ForeignKey("visits.id", name="fk_charts_visit"))
    type: Mapped[str] = mapped_column(String(32))

    visit: Mapped[Visit] = relationship(back_populates="charts")


class Payment(Chart):
    __tablename__ = "payments"
    __table_args__ = (
        CheckConstraint("request_amount_krw > 0", name="payments_request_positive"),
        CheckConstraint("payout_amount_krw >= 0", name="payments_payout_nonnegative"),
        CheckConstraint("paid_amount_krw >= 0", name="payments_paid_nonnegative"),
        CheckConstraint("refund_amount_krw >= 0", name="payments_refund_nonnegative"),
        CheckConstraint("unpaid_amount_krw >= 0", name="payments_unpaid_nonnegative"),
        CheckConstraint(
            "payout_amount_krw = paid_amount_krw + refund_amount_krw",
            name="payments_net_amount_matches_movements",
        ),
        CheckConstraint(
            "paid_amount_krw <= request_amount_krw",
            name="payments_paid_not_over_request",
        ),
        CheckConstraint(
            "(payment_status = 'unpaid' AND paid_amount_krw < request_amount_krw "
            "AND unpaid_amount_krw = request_amount_krw - paid_amount_krw) OR "
            "(payment_status = 'paid' AND paid_amount_krw = request_amount_krw "
            "AND unpaid_amount_krw = 0 AND needs_repayment = 0) OR "
            "(payment_status = 'partially_refunded' AND paid_amount_krw > 0 "
            "AND paid_amount_krw < request_amount_krw AND refund_amount_krw > 0 "
            "AND unpaid_amount_krw = 0 AND needs_repayment = 0) OR "
            "(payment_status = 'refunded' AND paid_amount_krw = 0 "
            "AND refund_amount_krw > 0 AND unpaid_amount_krw = 0 "
            "AND needs_repayment = 0) OR "
            "(payment_status = 'canceled' AND payout_amount_krw = 0 "
            "AND refund_amount_krw = 0 AND paid_amount_krw = 0 "
            "AND unpaid_amount_krw = 0 AND needs_repayment = 0)",
            name="payments_status_matches_amounts",
        ),
        CheckConstraint(
            "needs_repayment = 0 OR payment_status = 'unpaid'",
            name="payments_repayment_requires_unpaid",
        ),
    )
    __mapper_args__ = {"polymorphic_identity": "payment"}

    # Same id as its chart: the chart row is inserted first, in the same transaction.
    id: Mapped[int] = mapped_column(
        ForeignKey("charts.id", name="fk_payments_chart"), primary_key=True
    )
    request_amount_krw: Mapped[int] = mapped_column(INTEGER(unsigned=True))
    payout_amount_krw: Mapped[int] = mapped_column(INTEGER(unsigned=True), server_default=text("0"))
    paid_amount_krw: Mapped[int] = mapped_column(INTEGER(unsigned=True), server_default=text("0"))
    refund_amount_krw: Mapped[int] = mapped_column(INTEGER(unsigned=True), server_default=text("0"))
    unpaid_amount_krw: Mapped[int] = mapped_column(INTEGER(unsigned=True), server_default=text("0"))
    needs_repayment: Mapped[bool] = mapped_column(Boolean, server_default=text("0"))
    payment_status: Mapped[str] = mapped_column(String(32))
    paid_at: Mapped[datetime | None] = mapped_column(DATETIME(fsp=6))
    refunded_at: Mapped[datetime | None] = mapped_column(DATETIME(fsp=6))
    # The payments table keeps its own audit columns; the chart's are created_at/updated_at.
    payment_created_at: Mapped[datetime] = mapped_column(
        "created_at", DATETIME(fsp=6), server_default=text("CURRENT_TIMESTAMP(6)")
    )
    payment_updated_at: Mapped[datetime] = mapped_column(
        "updated_at",
        DATETIME(fsp=6),
        server_default=text("CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)"),
    )

    transactions: Mapped[list[PaymentTransaction]] = relationship(back_populates="payment")


class PaymentTransaction(BaseModel):
    __tablename__ = "payment_transactions"
    __table_args__ = (
        CheckConstraint("amount_krw > 0", name="payment_transactions_amount_positive"),
        CheckConstraint(
            "method IN ('card', 'cash', 'bank_transfer', 'easy_pay')", name="method"
        ),
        Index("idx_payment_transactions_payment_occurred", "payment_id", "occurred_at"),
        Index("idx_payment_transactions_group", "payment_group_id"),
    )

    payment_id: Mapped[int] = mapped_column(
        ForeignKey("payments.id", name="fk_payment_transactions_payment")
    )
    transaction_type: Mapped[str] = mapped_column(String(32))
    amount_krw: Mapped[int] = mapped_column(INTEGER(unsigned=True))
    occurred_at: Mapped[datetime] = mapped_column(DATETIME(fsp=6))
    # One transaction = one payment method; a split payment shares one group id.
    method: Mapped[str] = mapped_column(String(32))
    payment_group_id: Mapped[str] = mapped_column(CHAR(36))
    payment: Mapped[Payment] = relationship(back_populates="transactions")


class OutboxEvent(Base):
    __tablename__ = "outbox_events"
    __table_args__ = (
        CheckConstraint("schema_version > 0", name="outbox_schema_version_positive"),
        Index("idx_outbox_created_at", "created_at"),
        Index("idx_outbox_aggregate", "aggregate_type", "aggregate_id"),
        Index("idx_outbox_partition_time", "partition_key", "event_time"),
    )

    # 기본키는 저장 순서용 자동 증가 번호. event_id(UUID)는 밖으로 나가는 이벤트 신원이며 UNIQUE를 두지 않는다.
    id: Mapped[int] = mapped_column(BIGINT(unsigned=True), primary_key=True, autoincrement=True)
    event_id: Mapped[str] = mapped_column(CHAR(36))
    aggregate_type: Mapped[str] = mapped_column(String(64))
    aggregate_id: Mapped[str] = mapped_column(CHAR(36))
    event_type: Mapped[str] = mapped_column(String(64))
    partition_key: Mapped[str] = mapped_column(String(32))
    payload: Mapped[dict[str, Any]] = mapped_column(JSON)
    schema_version: Mapped[int] = mapped_column(SMALLINT(unsigned=True), server_default=text("1"))
    event_time: Mapped[datetime] = mapped_column(DATETIME(fsp=6))
    created_at: Mapped[datetime] = mapped_column(
        DATETIME(fsp=6), server_default=text("CURRENT_TIMESTAMP(6)")
    )
