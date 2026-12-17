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
from dataclasses import dataclass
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


# --- 수납 ------------------------------------------------------------------------


@dataclass(frozen=True)
class PaymentRef:
    """수납 이벤트가 매번 싣고 다니는 소속 정보(event-carried state)."""

    payment_id: int
    visit_id: int
    visit_type: str
    booking_id: int | None
    shop_id: int
    customer_id: int


def payment_payload_head(
    ref: PaymentRef, *, event_id: str, event_type: str, event_time: datetime
) -> dict[str, Any]:
    return {
        **base_event_payload(
            event_id=event_id,
            event_type=event_type,
            event_time=event_time,
            booking_id=ref.booking_id,
            shop_id=ref.shop_id,
        ),
        "payment_id": ref.payment_id,
        "visit_id": ref.visit_id,
        "visit_type": ref.visit_type,
        "customer_id": ref.customer_id,
    }


def payment_state_for(
    *, request_amount: int, paid_amount: int, refund_amount: int, needs_repayment: bool
) -> tuple[str, int]:
    """거래가 반영된 뒤의 수납 상태와 실제 미수액을 돌려준다(P0와 같은 규칙)."""
    if not 0 <= paid_amount <= request_amount:
        raise RuntimeError(f"paid amount out of range: paid={paid_amount}, request={request_amount}")
    if needs_repayment or refund_amount == 0:
        if paid_amount == request_amount:
            return "paid", 0
        return "unpaid", request_amount - paid_amount
    if paid_amount == request_amount:
        return "paid", 0
    if paid_amount == 0:
        return "refunded", 0
    return "partially_refunded", 0


def create_payment_request(
    cursor: pymysql.cursors.Cursor,
    *,
    visit_id: int,
    visit_type: str,
    booking_id: int | None,
    shop_id: int,
    customer_id: int,
    request_amount_krw: int,
    event_time: datetime,
) -> PaymentRef:
    """차트(type=payment)를 먼저 만들고 같은 ID로 수납 요청을 저장한다. 아직 돈은 오가지 않았다."""
    cursor.execute(
        "INSERT INTO charts (visit_id, type) VALUES (%s, 'payment')",
        (visit_id,),
    )
    ref = PaymentRef(
        payment_id=cursor.lastrowid,
        visit_id=visit_id,
        visit_type=visit_type,
        booking_id=booking_id,
        shop_id=shop_id,
        customer_id=customer_id,
    )
    cursor.execute(
        """
        INSERT INTO payments
          (id, request_amount_krw, payout_amount_krw, refund_amount_krw,
           paid_amount_krw, unpaid_amount_krw, needs_repayment, payment_status)
        VALUES (%s, %s, 0, 0, 0, %s, 0, 'unpaid')
        """,
        (ref.payment_id, request_amount_krw, request_amount_krw),
    )
    event_id = new_event_id()
    payload = {
        **payment_payload_head(
            ref, event_id=event_id, event_type="payment_requested", event_time=event_time
        ),
        "request_amount_krw": request_amount_krw,
        "payout_amount_krw": 0,
        "refund_amount_krw": 0,
        "paid_amount_krw": 0,
        "unpaid_amount_krw": request_amount_krw,
        "payment_status": "unpaid",
        "needs_repayment": False,
    }
    insert_outbox_event(
        cursor,
        event_id=event_id,
        event_type="payment_requested",
        shop_id=shop_id,
        payload=payload,
        event_time=event_time,
        aggregate_type="payment",
        aggregate_id=ref.payment_id,
    )
    return ref


def insert_payment_movement(
    cursor: pymysql.cursors.Cursor,
    ref: PaymentRef,
    *,
    transaction_type: str,
    method: str,
    amount_krw: int,
    payment_group_id: str,
    event_time: datetime,
    needs_repayment: bool = False,
) -> None:
    """거래 1건(결제수단 1개)을 쌓고 수납 요약을 고친 뒤 payment_received나 payment_refunded를 넣는다.

    needs_repayment는 환불 때만 쓴다. 결제수단을 바꾸려고 전액 환불한 뒤 다시 받을 수납이면 True다.
    """
    if transaction_type not in {"payment", "refund"}:
        raise ValueError(f"unsupported transaction_type={transaction_type}")
    if amount_krw <= 0:
        raise ValueError("amount_krw must be positive")
    cursor.execute(
        """
        SELECT request_amount_krw, payout_amount_krw, refund_amount_krw,
               paid_amount_krw, needs_repayment
        FROM payments WHERE id = %s FOR UPDATE
        """,
        (ref.payment_id,),
    )
    row = cursor.fetchone()
    if row is None:
        raise RuntimeError(f"payment_id={ref.payment_id} does not exist")
    request_amount, payout_amount, refund_amount, paid_amount = map(int, row[:4])
    current_needs_repayment = bool(row[4])

    if transaction_type == "payment":
        new_payout_amount = payout_amount + amount_krw
        new_refund_amount = refund_amount
        new_paid_amount = paid_amount + amount_krw
        if new_paid_amount > request_amount:
            raise RuntimeError(
                f"payment_id={ref.payment_id} cannot collect more than its request: "
                f"paid={paid_amount}, amount={amount_krw}, request={request_amount}"
            )
        # 재수납 대상이었더라도 다 받으면 재수납 표시를 내린다.
        new_needs_repayment = current_needs_repayment and new_paid_amount < request_amount
    else:
        if amount_krw > paid_amount:
            raise RuntimeError(
                f"payment_id={ref.payment_id} cannot refund more than it holds: "
                f"amount={amount_krw}, paid={paid_amount}"
            )
        new_payout_amount = payout_amount
        new_refund_amount = refund_amount + amount_krw
        new_paid_amount = paid_amount - amount_krw
        new_needs_repayment = current_needs_repayment or needs_repayment

    payment_status, unpaid_amount = payment_state_for(
        request_amount=request_amount,
        paid_amount=new_paid_amount,
        refund_amount=new_refund_amount,
        needs_repayment=new_needs_repayment,
    )
    time_column = "paid_at" if transaction_type == "payment" else "refunded_at"
    cursor.execute(
        f"""
        UPDATE payments
        SET payout_amount_krw = %s, refund_amount_krw = %s, paid_amount_krw = %s,
            unpaid_amount_krw = %s, needs_repayment = %s, payment_status = %s,
            {time_column} = %s
        WHERE id = %s
        """,
        (
            new_payout_amount, new_refund_amount, new_paid_amount, unpaid_amount,
            new_needs_repayment, payment_status, mysql_datetime(event_time), ref.payment_id,
        ),
    )
    event_type = "payment_received" if transaction_type == "payment" else "payment_refunded"
    require_one_updated(cursor, operation=event_type)
    cursor.execute(
        """
        INSERT INTO payment_transactions
          (payment_id, transaction_type, method, payment_group_id, amount_krw, occurred_at)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (
            ref.payment_id, transaction_type, method, payment_group_id,
            amount_krw, mysql_datetime(event_time),
        ),
    )
    transaction_id = cursor.lastrowid

    event_id = new_event_id()
    payload = {
        **payment_payload_head(ref, event_id=event_id, event_type=event_type, event_time=event_time),
        # 이번 거래: 이벤트 1건 = 거래 1건 = 결제수단 1개.
        "payment_transaction_id": transaction_id,
        "payment_group_id": payment_group_id,
        "transaction_type": transaction_type,
        "method": method,
        "amount_krw": amount_krw,
        "occurred_at": event_time.isoformat(),
        # 거래가 반영된 뒤의 수납 요약.
        "request_amount_krw": request_amount,
        "payout_amount_krw": new_payout_amount,
        "refund_amount_krw": new_refund_amount,
        "paid_amount_krw": new_paid_amount,
        "unpaid_amount_krw": unpaid_amount,
        "payment_status": payment_status,
        "needs_repayment": new_needs_repayment,
    }
    if transaction_type == "refund":
        payload["refund_type"] = "full" if new_paid_amount == 0 else "partial"
    insert_outbox_event(
        cursor,
        event_id=event_id,
        event_type=event_type,
        shop_id=ref.shop_id,
        payload=payload,
        event_time=event_time,
        aggregate_type="payment",
        aggregate_id=ref.payment_id,
    )


def collect_payment(
    cursor: pymysql.cursors.Cursor,
    ref: PaymentRef,
    *,
    parts: list[tuple[str, int]],
    event_time: datetime,
) -> int:
    """한 번에 낸 돈을 저장한다. 결제수단마다 거래·이벤트 1건씩이고 같은 payment_group_id로 묶는다.

    분할 결제(카드 + 현금)는 parts가 2개다. 넣은 이벤트 수를 돌려준다.
    """
    payment_group_id = str(uuid.uuid4())
    for method, amount_krw in parts:
        insert_payment_movement(
            cursor, ref, transaction_type="payment", method=method, amount_krw=amount_krw,
            payment_group_id=payment_group_id, event_time=event_time,
        )
    return len(parts)


def refund_payment(
    cursor: pymysql.cursors.Cursor,
    ref: PaymentRef,
    *,
    parts: list[tuple[str, int]],
    event_time: datetime,
    needs_repayment: bool = False,
) -> int:
    """한 번에 돌려준 돈을 저장한다. 환불은 원래 낸 결제수단으로 나가며 수단마다 거래 1건이다."""
    payment_group_id = str(uuid.uuid4())
    for method, amount_krw in parts:
        insert_payment_movement(
            cursor, ref, transaction_type="refund", method=method, amount_krw=amount_krw,
            payment_group_id=payment_group_id, event_time=event_time,
            needs_repayment=needs_repayment,
        )
    return len(parts)


def cancel_payment(cursor: pymysql.cursors.Cursor, ref: PaymentRef, *, event_time: datetime) -> None:
    """돈이 한 번도 오가지 않은 수납 요청만 취소한다(0004 규칙). 돈이 오갔으면 환불로 정리한다."""
    cursor.execute(
        """
        UPDATE payments
        SET payment_status = 'canceled', unpaid_amount_krw = 0, needs_repayment = 0
        WHERE id = %s AND payment_status = 'unpaid'
          AND payout_amount_krw = 0 AND refund_amount_krw = 0
        """,
        (ref.payment_id,),
    )
    require_one_updated(cursor, operation="payment_canceled")
    cursor.execute("SELECT request_amount_krw FROM payments WHERE id = %s", (ref.payment_id,))
    (request_amount,) = cursor.fetchone()
    event_id = new_event_id()
    payload = {
        **payment_payload_head(
            ref, event_id=event_id, event_type="payment_canceled", event_time=event_time
        ),
        "request_amount_krw": int(request_amount),
        "payout_amount_krw": 0,
        "refund_amount_krw": 0,
        "paid_amount_krw": 0,
        "unpaid_amount_krw": 0,
        "payment_status": "canceled",
        "needs_repayment": False,
    }
    insert_outbox_event(
        cursor,
        event_id=event_id,
        event_type="payment_canceled",
        shop_id=ref.shop_id,
        payload=payload,
        event_time=event_time,
        aggregate_type="payment",
        aggregate_id=ref.payment_id,
    )


def create_no_reception_payment(
    cursor: pymysql.cursors.Cursor,
    *,
    shop_id: int,
    customer_id: int,
    amount_krw: int,
    method: str,
    event_time: datetime,
) -> int:
    """접수 없이 바로 수납한 경우: 방문·수납 요청·수납을 한 트랜잭션에서 같은 시각으로 만든다.

    넣은 이벤트 수(visit_created, payment_requested, payment_received)를 돌려준다.
    """
    visit_id = create_walk_in_visit(
        cursor, shop_id=shop_id, customer_id=customer_id,
        checked_in_at=event_time, visit_type="no_reception",
    )
    ref = create_payment_request(
        cursor, visit_id=visit_id, visit_type="no_reception", booking_id=None,
        shop_id=shop_id, customer_id=customer_id,
        request_amount_krw=amount_krw, event_time=event_time,
    )
    return 2 + collect_payment(cursor, ref, parts=[(method, amount_krw)], event_time=event_time)


# --- 불량 이벤트 -------------------------------------------------------------------
# 웹서비스 버그나 at-least-once 재전송을 흉내 낸다. 업무 행은 건드리지 않고 Outbox에만 넣으므로
# MySQL은 정상이고, Silver 검증이 걸러내야 한다.

BAD_EVENT_KINDS = {
    # 종류: (원본 event_type, Silver에서 기대하는 결과)
    "duplicate": (None, "event_id 중복 제거"),
    "negative_booking_price": ("booking_created", "invalid_booking_created_fields"),
    "overpaid_payment": ("payment_received", "inconsistent_payment_amounts"),
    "wrong_payment_status": ("payment_received", "inconsistent_payment_status"),
}


def insert_bad_event(cursor: pymysql.cursors.Cursor, *, kind: str) -> bool:
    """가장 최근 정상 이벤트를 골라 망가뜨린 사본을 Outbox에 넣는다. 원본이 없으면 False."""
    source_type, _ = BAD_EVENT_KINDS[kind]
    if source_type is None:
        cursor.execute(
            "SELECT event_id, aggregate_type, aggregate_id, event_type, partition_key, payload, event_time"
            " FROM outbox_events ORDER BY id DESC LIMIT 1"
        )
    else:
        cursor.execute(
            "SELECT event_id, aggregate_type, aggregate_id, event_type, partition_key, payload, event_time"
            " FROM outbox_events WHERE event_type = %s ORDER BY id DESC LIMIT 1",
            (source_type,),
        )
    row = cursor.fetchone()
    if row is None:
        return False
    event_id, aggregate_type, aggregate_id, event_type, partition_key, payload, event_time = row
    payload = json.loads(payload)

    if kind == "duplicate":
        # 같은 event_id로 한 번 더 보낸다(재전송). 내용은 그대로다.
        pass
    else:
        event_id = new_event_id()
        payload["event_id"] = event_id
        if kind == "negative_booking_price":
            payload["booked_price_krw"] = -1
        elif kind == "overpaid_payment":
            # 받은 돈이 청구액보다 크다.
            payload["paid_amount_krw"] = payload["request_amount_krw"] + 1000
            payload["payout_amount_krw"] = payload["paid_amount_krw"] + payload["refund_amount_krw"]
        elif kind == "wrong_payment_status":
            # 금액은 다 받았는데 상태는 미수라고 적었다.
            payload["payment_status"] = "unpaid" if payload["payment_status"] == "paid" else "paid"

    cursor.execute(
        """
        INSERT INTO outbox_events
          (event_id, aggregate_type, aggregate_id, event_type, partition_key,
           payload, schema_version, event_time)
        VALUES (%s, %s, %s, %s, %s, %s, 1, %s)
        """,
        (event_id, aggregate_type, aggregate_id, event_type, partition_key, json.dumps(payload), event_time),
    )
    return True
