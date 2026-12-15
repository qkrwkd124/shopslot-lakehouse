"""Operational writes shared by data generators.

Each function saves business rows and its outbox event in the caller's transaction,
the way the web service would. IDs come from MySQL AUTO_INCREMENT and business times
are passed in, so a generator can drive its own (simulated) clock.

The SQL and payload shapes follow produce_p0_events.py. P0 keeps its own copy for now
because its fixed 57-event dataset is the verification baseline.
"""
from __future__ import annotations

import json
import uuid
from contextlib import contextmanager
from datetime import datetime
from typing import Any, Iterator
from zoneinfo import ZoneInfo

import pymysql

KST = ZoneInfo("Asia/Seoul")


def mysql_datetime(value: datetime) -> datetime:
    """Store the Asia/Seoul wall clock in MySQL's timezone-naive DATETIME."""
    return value.astimezone(KST).replace(tzinfo=None)


@contextmanager
def transaction(connection: pymysql.connections.Connection) -> Iterator[pymysql.cursors.Cursor]:
    """Commit all writes in the block together and roll back the whole block on error."""
    try:
        with connection.cursor() as cursor:
            yield cursor
        connection.commit()
    except Exception:
        connection.rollback()
        raise


def new_event_id() -> str:
    return str(uuid.uuid4())


def require_one_updated(cursor: pymysql.cursors.Cursor, *, operation: str) -> None:
    if cursor.rowcount != 1:
        raise RuntimeError(f"{operation} expected to update one row, updated {cursor.rowcount}")


def base_event_payload(
    *, event_id: str, event_type: str, event_time: datetime, booking_id: int | None, shop_id: int
) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "event_type": event_type,
        "event_time": event_time.isoformat(),
        "ingest_time": event_time.isoformat(),
        "schema_version": 1,
        "booking_id": booking_id,
        "shop_id": shop_id,
    }


def insert_outbox_event(
    cursor: pymysql.cursors.Cursor,
    *,
    event_id: str,
    event_type: str,
    shop_id: int,
    payload: dict[str, Any],
    event_time: datetime,
    aggregate_type: str,
    aggregate_id: int,
) -> None:
    """The aggregate is copied into the payload because Kafka consumers only see the payload."""
    payload = {**payload, "aggregate_type": aggregate_type, "aggregate_id": aggregate_id}
    cursor.execute(
        """
        INSERT INTO outbox_events
          (event_id, aggregate_type, aggregate_id, event_type, partition_key,
           payload, schema_version, event_time)
        VALUES (%s, %s, %s, %s, %s, %s, 1, %s)
        """,
        (
            event_id,
            aggregate_type,
            aggregate_id,
            event_type,
            shop_id,
            json.dumps(payload),
            mysql_datetime(event_time),
        ),
    )


# --- bookings -----------------------------------------------------------------


def create_booking(
    cursor: pymysql.cursors.Cursor,
    *,
    shop_id: int,
    customer_id: int,
    service_id: int,
    staff_id: int,
    start_at: datetime,
    booked_price_krw: int,
    event_time: datetime,
) -> int:
    """Insert a scheduled booking and its booking_created event. Returns the booking id."""
    cursor.execute(
        """
        INSERT INTO bookings
          (shop_id, customer_id, service_id, staff_id, start_at, status, booked_price_krw)
        VALUES (%s, %s, %s, %s, %s, 'scheduled', %s)
        """,
        (shop_id, customer_id, service_id, staff_id, mysql_datetime(start_at), booked_price_krw),
    )
    booking_id = cursor.lastrowid
    event_id = new_event_id()
    payload = {
        **base_event_payload(
            event_id=event_id,
            event_type="booking_created",
            event_time=event_time,
            booking_id=booking_id,
            shop_id=shop_id,
        ),
        "staff_id": staff_id,
        "customer_id": customer_id,
        "service_id": service_id,
        "start_at": start_at.isoformat(),
        "booked_price_krw": booked_price_krw,
        "status": "scheduled",
    }
    insert_outbox_event(
        cursor,
        event_id=event_id,
        event_type="booking_created",
        shop_id=shop_id,
        payload=payload,
        event_time=event_time,
        aggregate_type="booking",
        aggregate_id=booking_id,
    )
    return booking_id


def reschedule_booking(
    cursor: pymysql.cursors.Cursor,
    *,
    booking_id: int,
    shop_id: int,
    old_start_at: datetime,
    new_start_at: datetime,
    event_time: datetime,
) -> None:
    cursor.execute(
        """
        UPDATE bookings SET start_at = %s, status = 'rescheduled'
        WHERE id = %s AND status = 'scheduled'
        """,
        (mysql_datetime(new_start_at), booking_id),
    )
    require_one_updated(cursor, operation="booking_rescheduled")
    event_id = new_event_id()
    payload = {
        **base_event_payload(
            event_id=event_id,
            event_type="booking_rescheduled",
            event_time=event_time,
            booking_id=booking_id,
            shop_id=shop_id,
        ),
        "old_start_at": old_start_at.isoformat(),
        "start_at": new_start_at.isoformat(),
        "status": "rescheduled",
    }
    insert_outbox_event(
        cursor,
        event_id=event_id,
        event_type="booking_rescheduled",
        shop_id=shop_id,
        payload=payload,
        event_time=event_time,
        aggregate_type="booking",
        aggregate_id=booking_id,
    )


def cancel_booking(
    cursor: pymysql.cursors.Cursor, *, booking_id: int, shop_id: int, event_time: datetime
) -> None:
    cursor.execute(
        """
        UPDATE bookings SET status = 'cancelled', cancelled_at = %s
        WHERE id = %s AND status IN ('scheduled', 'rescheduled')
        """,
        (mysql_datetime(event_time), booking_id),
    )
    require_one_updated(cursor, operation="booking_cancelled")
    event_id = new_event_id()
    payload = {
        **base_event_payload(
            event_id=event_id,
            event_type="booking_cancelled",
            event_time=event_time,
            booking_id=booking_id,
            shop_id=shop_id,
        ),
        "status": "cancelled",
        "cancelled_at": event_time.isoformat(),
    }
    insert_outbox_event(
        cursor,
        event_id=event_id,
        event_type="booking_cancelled",
        shop_id=shop_id,
        payload=payload,
        event_time=event_time,
        aggregate_type="booking",
        aggregate_id=booking_id,
    )


def mark_no_show(
    cursor: pymysql.cursors.Cursor, *, booking_id: int, shop_id: int, event_time: datetime
) -> None:
    cursor.execute(
        """
        UPDATE bookings SET status = 'no_show'
        WHERE id = %s AND status IN ('scheduled', 'rescheduled')
        """,
        (booking_id,),
    )
    require_one_updated(cursor, operation="no_show_marked")
    event_id = new_event_id()
    payload = {
        **base_event_payload(
            event_id=event_id,
            event_type="no_show_marked",
            event_time=event_time,
            booking_id=booking_id,
            shop_id=shop_id,
        ),
        "status": "no_show",
    }
    insert_outbox_event(
        cursor,
        event_id=event_id,
        event_type="no_show_marked",
        shop_id=shop_id,
        payload=payload,
        event_time=event_time,
        aggregate_type="booking",
        aggregate_id=booking_id,
    )
