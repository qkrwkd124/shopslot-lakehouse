"""데이터 생성기들이 함께 쓰는 운영 DB 쓰기 함수.

각 함수는 업무 행과 그 Outbox 이벤트를 호출한 쪽의 트랜잭션 안에서 저장한다(웹서비스와 같은 방식).
ID는 MySQL AUTO_INCREMENT가 정하고 업무 시각은 인자로 받아서, 생성기가 자기(가상) 시계를 쓸 수 있다.

SQL과 payload 모양은 produce_p0_events.py를 따른다. P0는 57건 고정 데이터가 검증 기준이라
당분간 자기 사본을 그대로 쓴다.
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
    """한국 시각을 시간대 없는 MySQL DATETIME에 그대로 저장한다."""
    return value.astimezone(KST).replace(tzinfo=None)


@contextmanager
def transaction(connection: pymysql.connections.Connection) -> Iterator[pymysql.cursors.Cursor]:
    """블록 안의 쓰기를 한 번에 커밋하고, 오류가 나면 블록 전체를 롤백한다."""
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
    """Kafka 소비자는 payload만 받으므로 aggregate를 payload에도 복사한다."""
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


# --- 예약 ------------------------------------------------------------------------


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
    """scheduled 예약과 booking_created 이벤트를 저장하고 예약 ID를 돌려준다."""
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


# --- 방문 ------------------------------------------------------------------------


def insert_visit_row(
    cursor: pymysql.cursors.Cursor,
    *,
    visit_type: str,
    booking_id: int | None,
    shop_id: int,
    customer_id: int,
    checked_in_at: datetime,
) -> int:
    """visits 행만 저장하고 방문 ID를 돌려준다. 이벤트는 호출한 쪽이 순서에 맞춰 넣는다."""
    cursor.execute(
        """
        INSERT INTO visits (booking_id, shop_id, customer_id, visit_type, checked_in_at)
        VALUES (%s, %s, %s, %s, %s)
        """,
        (booking_id, shop_id, customer_id, visit_type, mysql_datetime(checked_in_at)),
    )
    return cursor.lastrowid


def insert_visit_created_event(
    cursor: pymysql.cursors.Cursor,
    *,
    visit_id: int,
    visit_type: str,
    booking_id: int | None,
    shop_id: int,
    customer_id: int,
    checked_in_at: datetime,
) -> None:
    event_id = new_event_id()
    payload = {
        **base_event_payload(
            event_id=event_id,
            event_type="visit_created",
            event_time=checked_in_at,
            booking_id=booking_id,
            shop_id=shop_id,
        ),
        "visit_id": visit_id,
        "visit_type": visit_type,
        "customer_id": customer_id,
        "checked_in_at": checked_in_at.isoformat(),
    }
    insert_outbox_event(
        cursor,
        event_id=event_id,
        event_type="visit_created",
        shop_id=shop_id,
        payload=payload,
        event_time=checked_in_at,
        aggregate_type="visit",
        aggregate_id=visit_id,
    )


def create_walk_in_visit(
    cursor: pymysql.cursors.Cursor,
    *,
    shop_id: int,
    customer_id: int,
    checked_in_at: datetime,
    visit_type: str = "walk_in",
) -> int:
    """예약 없이 온 방문(walk_in)이나 접수 없는 방문(no_reception)을 저장하고 visit_created를 넣는다."""
    visit_id = insert_visit_row(
        cursor,
        visit_type=visit_type,
        booking_id=None,
        shop_id=shop_id,
        customer_id=customer_id,
        checked_in_at=checked_in_at,
    )
    insert_visit_created_event(
        cursor,
        visit_id=visit_id,
        visit_type=visit_type,
        booking_id=None,
        shop_id=shop_id,
        customer_id=customer_id,
        checked_in_at=checked_in_at,
    )
    return visit_id


def check_in_booking(
    cursor: pymysql.cursors.Cursor,
    *,
    booking_id: int,
    shop_id: int,
    customer_id: int,
    event_time: datetime,
) -> int:
    """예약을 checked_in으로 끝내고 booked 방문을 연다. 한 트랜잭션 안에서 이벤트 두 개를 넣는다.

    소비자가 순서대로 보도록 checked_in을 visit_created보다 먼저 Outbox에 넣는다.
    checked_in payload에 visit_id를 실어야 해서, 방문 행을 먼저 저장해 ID를 받은 뒤 이벤트를 넣는다.
    """
    cursor.execute(
        """
        UPDATE bookings SET status = 'checked_in'
        WHERE id = %s AND status IN ('scheduled', 'rescheduled')
        """,
        (booking_id,),
    )
    require_one_updated(cursor, operation="checked_in")
    visit_id = insert_visit_row(
        cursor,
        visit_type="booked",
        booking_id=booking_id,
        shop_id=shop_id,
        customer_id=customer_id,
        checked_in_at=event_time,
    )
    event_id = new_event_id()
    payload = {
        **base_event_payload(
            event_id=event_id,
            event_type="checked_in",
            event_time=event_time,
            booking_id=booking_id,
            shop_id=shop_id,
        ),
        "status": "checked_in",
        "visit_id": visit_id,
    }
    insert_outbox_event(
        cursor,
        event_id=event_id,
        event_type="checked_in",
        shop_id=shop_id,
        payload=payload,
        event_time=event_time,
        aggregate_type="booking",
        aggregate_id=booking_id,
    )
    insert_visit_created_event(
        cursor,
        visit_id=visit_id,
        visit_type="booked",
        booking_id=booking_id,
        shop_id=shop_id,
        customer_id=customer_id,
        checked_in_at=event_time,
    )
    return visit_id
