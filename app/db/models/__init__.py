"""Import every mapped model so Alembic receives one complete metadata graph."""

from app.db.models.operational import (
    Booking,
    Chart,
    Customer,
    OutboxEvent,
    Payment,
    PaymentTransaction,
    Service,
    Shop,
    Staff,
    Visit,
)

__all__ = [
    "Booking",
    "Chart",
    "Customer",
    "OutboxEvent",
    "Payment",
    "PaymentTransaction",
    "Service",
    "Shop",
    "Staff",
    "Visit",
]
