"""부하 생성기: 병원 트래픽을 정해진 속도로 MySQL에 계속 쓴다.

업무 시각은 앞으로만 흐르는 가상 시계를 따르므로, 실제 몇 시간에 몇 주치 업무 데이터가 생긴다.
시스템 시각(created_at, Kafka, Bronze)은 실제 시각 그대로라 CDC 지연을 잴 수 있다.
업무 1건 = MySQL 트랜잭션 1개 + Outbox 이벤트로, 웹서비스와 같은 경로(MySQL → Debezium → Kafka)를 탄다.

1단계: 기준 데이터, 가상 시계, 속도 조절, 예약 생애주기(생성·변경·취소·노쇼).
2단계: 예약 시각 체크인(booked 방문), 예약 없이 오는 워크인 방문.
3단계: 방문마다 수납 요청과 수납(단일·분할·덜 낸 뒤 나중에 재수납), 접수 없이 바로 수납.
4단계: 환불(전액·부분), 결제수단 변경(전액 환불 후 재수납), 수납 취소, 불량 이벤트 0.1%.
5단계: 수납 없이 끝나는 방문 5%, 켤 때 DB에서 진행 중인 일(예약·진료 중 방문·미수)을 복구.
"""
from __future__ import annotations

import argparse
import heapq
import itertools
import os
import random
import signal
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Callable

import pymysql

from domain_writes import (
    KST,
    cancel_booking,
    check_in_booking,
    create_booking,
    BAD_EVENT_KINDS,
    PaymentRef,
    cancel_payment,
    collect_payment,
    create_no_reception_payment,
    create_payment_request,
    create_walk_in_visit,
    insert_bad_event,
    mark_no_show,
    mysql_datetime,
    refund_payment,
    reschedule_booking,
    transaction,
)

SHOP_NAME_PREFIX = "Load Shop"
REGIONS = ["seoul", "gyeonggi", "incheon", "busan", "daegu", "daejeon", "gwangju"]
SERVICES = [("consultation", 30_000, 30), ("standard_care", 80_000, 60), ("premium_care", 200_000, 90)]
STAFF_PER_SHOP = 3

# 예약의 결말 비율 (2026-12-14 확정).
CANCEL_RATE = 0.10
NO_SHOW_RATE = 0.05
RESCHEDULE_RATE = 0.15
# 워크인은 전체 방문의 20%. 예약 방문은 예약의 85%(취소 10%·노쇼 5% 제외)이므로
# 워크인 수 = 예약 방문 수 × 0.2 / 0.8 = 예약 수 × 0.85 × 0.25
WALK_IN_PER_BOOKING = (1 - CANCEL_RATE - NO_SHOW_RATE) * 0.25

BOOKING_HOURS = (8, 22)   # 온라인 예약은 08:00~22:00 사이에 생긴다
SLOT_HOURS = (10, 19)     # 예약 슬롯은 10:00~19:30 사이에 시작한다
CLINIC_HOURS = (10, 20)   # 워크인은 진료 시간 10:00~20:00 사이에 온다

NO_PAYMENT_VISIT_RATE = 0.05    # 상담만 받는 등 수납 없이 끝나는 방문 (5단계)

# 수납 (3단계). 금액은 예약 방문이면 예약 금액, 예약 없는 방문이면 그 매장 서비스 가격 중 하나.
NO_RECEPTION_SHARE = 0.20       # 예약 없는 방문 중 접수 없이 바로 수납한 비율
TREATMENT_MINUTES = (20, 60)    # 체크인 → 수납 요청 (진료 시간)
PAY_DELAY_MINUTES = (1, 10)     # 수납 요청 → 결제
SPLIT_RATE = 0.10               # 카드 + 현금으로 나눠 낸 비율
UNDERPAID_RATE = 0.05           # 일부만 내고 1~7일 뒤 나머지를 낸 비율
METHODS = ["card", "easy_pay", "cash", "bank_transfer"]
METHOD_WEIGHTS = [70, 15, 10, 5]

# 환불·취소 (4단계)
PAYMENT_CANCEL_RATE = 0.02      # 수납 요청 후 돈을 받기 전에 요청을 취소한 비율
REFUND_RATE = 0.03              # 다 받은 수납 중 1~14일 뒤 환불한 비율
FULL_REFUND_SHARE = 0.6         # 환불 중 전액 환불 비율(나머지는 한 결제수단에서 일부 환불)
REPAYMENT_RATE = 0.01           # 다 받은 수납 중 결제수단을 바꾼 비율(전액 환불 → 몇 분 뒤 다른 수단으로 재수납)
BAD_EVENT_RATE = 0.001          # 정상 이벤트 대비 불량 이벤트 비율(Silver 검증이 걸러야 한다)


@dataclass
class Catalog:
    shop_ids: list[int]
    shop_weights: list[int]
    services: dict[int, list[tuple[int, int]]]  # shop_id -> [(service_id, price)]
    staffs: dict[int, list[int]]
    customer_ids: list[int]


@dataclass(order=True)
class Action:
    at: datetime
    seq: int
    run: Callable[[], int] = field(compare=False)


class Simulation:
    def __init__(self, connection, catalog: Catalog, args, rng: random.Random, clock: datetime):
        self.connection = connection
        self.catalog = catalog
        self.args = args
        self.rng = rng
        self.clock = clock
        self.queue: list[Action] = []
        self.seq = itertools.count()
        self.events_total = 0
        self.bad_events = 0
        self.stopping = False
        bookings_per_day = sum(catalog.shop_weights) * args.bookings_per_shop_day
        window_seconds = (BOOKING_HOURS[1] - BOOKING_HOURS[0]) * 3600
        self.arrival_rate = bookings_per_day / window_seconds  # 가상 1초당 예약 수
        clinic_seconds = (CLINIC_HOURS[1] - CLINIC_HOURS[0]) * 3600
        self.walk_in_rate = bookings_per_day * WALK_IN_PER_BOOKING / clinic_seconds

    # --- 일정 관리 ------------------------------------------------------------

    def schedule(self, at: datetime, run: Callable[[], int]) -> None:
        heapq.heappush(self.queue, Action(at, next(self.seq), run))

    def next_arrival_after(
        self, moment: datetime, rate: float | None = None, hours: tuple[int, int] = BOOKING_HOURS
    ) -> datetime:
        """지수분포 간격으로 다음 도착 시각을 뽑는다. 운영 시간 밖이면 다음 운영 시작으로 미룬다."""
        candidate = moment + timedelta(seconds=self.rng.expovariate(rate or self.arrival_rate))
        opens = candidate.replace(hour=hours[0], minute=0, second=0, microsecond=0)
        closes = candidate.replace(hour=hours[1], minute=0, second=0, microsecond=0)
        if candidate < opens:
            return opens
        if candidate >= closes:
            return opens + timedelta(days=1)
        return candidate

    # --- 예약 생애주기 --------------------------------------------------------

    def pick_start_at(self, created_at: datetime) -> datetime:
        while True:
            day = created_at.date() + timedelta(days=self.rng.randint(0, 14))
            slot = self.rng.randrange(SLOT_HOURS[0] * 2, SLOT_HOURS[1] * 2 + 1)
            start_at = datetime(day.year, day.month, day.day, slot // 2, (slot % 2) * 30, tzinfo=KST)
            if start_at >= created_at + timedelta(hours=1):
                return start_at

    def between(self, start: datetime, end: datetime) -> datetime:
        return start + (end - start) * self.rng.uniform(0.05, 0.95)

    def booking_arrival(self) -> int:
        self.schedule(self.next_arrival_after(self.clock), self.booking_arrival)
        c = self.catalog
        shop_id = self.rng.choices(c.shop_ids, weights=c.shop_weights)[0]
        service_id, price = self.rng.choice(c.services[shop_id])
        staff_id = self.rng.choice(c.staffs[shop_id])
        customer_id = self.rng.choice(c.customer_ids)
        created_at = self.clock
        start_at = self.pick_start_at(created_at)

        with transaction(self.connection) as cursor:
            booking_id = create_booking(
                cursor,
                shop_id=shop_id,
                customer_id=customer_id,
                service_id=service_id,
                staff_id=staff_id,
                start_at=start_at,
                booked_price_krw=price,
                event_time=created_at,
            )

        if self.rng.random() < RESCHEDULE_RATE:
            new_start_at = start_at + timedelta(days=self.rng.randint(1, 7))
            at = self.between(created_at, start_at)
            self.schedule(
                at, lambda old=start_at, new=new_start_at: self.reschedule(booking_id, shop_id, old, new)
            )
            start_at = new_start_at
            created_at = at  # 이후 일정은 예약 변경 시각 뒤에 와야 한다

        self.plan_booking_outcome(booking_id, shop_id, customer_id, price, created_at, start_at)
        return 1

    def plan_booking_outcome(
        self, booking_id: int, shop_id: int, customer_id: int, price: int,
        after: datetime, start_at: datetime,
    ) -> None:
        """예약의 결말(취소·노쇼·체크인)을 정해 대기열에 넣는다. after 이후에만 일어난다."""
        roll = self.rng.random()
        if roll < CANCEL_RATE and start_at > after:
            self.schedule(self.between(after, start_at), lambda: self.cancel(booking_id, shop_id))
        elif roll < CANCEL_RATE + NO_SHOW_RATE:
            self.schedule(start_at + timedelta(minutes=30), lambda: self.no_show(booking_id, shop_id))
        else:
            # 예약 시각 0~10분 전에 도착해 체크인한다. 이미 지난 시각이면 바로 처리된다.
            arrives_at = start_at - timedelta(minutes=self.rng.randint(0, 10))
            self.schedule(
                arrives_at, lambda: self.check_in(booking_id, shop_id, customer_id, price)
            )

    def check_in(self, booking_id: int, shop_id: int, customer_id: int, price: int) -> int:
        with transaction(self.connection) as cursor:
            visit_id = check_in_booking(
                cursor, booking_id=booking_id, shop_id=shop_id,
                customer_id=customer_id, event_time=self.clock,
            )
        self.schedule_payment_request(visit_id, "booked", booking_id, shop_id, customer_id, price)
        return 2  # checked_in + visit_created

    def walk_in_arrival(self) -> int:
        self.schedule(
            self.next_arrival_after(self.clock, self.walk_in_rate, CLINIC_HOURS), self.walk_in_arrival
        )
        c = self.catalog
        shop_id = self.rng.choices(c.shop_ids, weights=c.shop_weights)[0]
        customer_id = self.rng.choice(c.customer_ids)
        _, price = self.rng.choice(c.services[shop_id])

        if self.rng.random() < NO_RECEPTION_SHARE:
            with transaction(self.connection) as cursor:
                return create_no_reception_payment(
                    cursor, shop_id=shop_id, customer_id=customer_id,
                    amount_krw=price, method=self.pick_method(), event_time=self.clock,
                )

        with transaction(self.connection) as cursor:
            visit_id = create_walk_in_visit(
                cursor, shop_id=shop_id, customer_id=customer_id, checked_in_at=self.clock,
            )
        self.schedule_payment_request(visit_id, "walk_in", None, shop_id, customer_id, price)
        return 1

    # --- 수납 ----------------------------------------------------------------

    def pick_method(self) -> str:
        return self.rng.choices(METHODS, weights=METHOD_WEIGHTS)[0]

    def part_of(self, amount: int) -> int:
        """금액의 30~70%를 1,000원 단위로 자른다(분할·일부 수납용)."""
        return int(amount * self.rng.uniform(0.3, 0.7)) // 1000 * 1000

    def schedule_payment_request(
        self, visit_id: int, visit_type: str, booking_id: int | None,
        shop_id: int, customer_id: int, amount: int,
    ) -> None:
        if self.rng.random() < NO_PAYMENT_VISIT_RATE:
            return  # 수납 없이 끝나는 방문
        at = self.clock + timedelta(minutes=self.rng.randint(*TREATMENT_MINUTES))
        self.schedule(
            at,
            lambda: self.request_payment(visit_id, visit_type, booking_id, shop_id, customer_id, amount),
        )

    def request_payment(
        self, visit_id: int, visit_type: str, booking_id: int | None,
        shop_id: int, customer_id: int, amount: int,
    ) -> int:
        with transaction(self.connection) as cursor:
            ref = create_payment_request(
                cursor, visit_id=visit_id, visit_type=visit_type, booking_id=booking_id,
                shop_id=shop_id, customer_id=customer_id,
                request_amount_krw=amount, event_time=self.clock,
            )
        self.plan_after_request(ref, amount)
        return 1

    def plan_after_request(self, ref: PaymentRef, amount: int) -> None:
        """수납 요청 뒤 1~10분 안에 결제하거나 요청을 취소한다."""
        at = self.clock + timedelta(minutes=self.rng.randint(*PAY_DELAY_MINUTES))
        if self.rng.random() < PAYMENT_CANCEL_RATE:
            self.schedule(at, lambda: self.cancel_request(ref))
        else:
            self.schedule(at, lambda: self.pay(ref, amount))

    def cancel_request(self, ref: PaymentRef) -> int:
        with transaction(self.connection) as cursor:
            cancel_payment(cursor, ref, event_time=self.clock)
        return 1

    def pay(self, ref: PaymentRef, amount: int) -> int:
        roll = self.rng.random()
        fully_paid = True
        if roll < SPLIT_RATE:
            card = self.part_of(amount)
            parts = [("card", card), ("cash", amount - card)]
        elif roll < SPLIT_RATE + UNDERPAID_RATE:
            first = self.part_of(amount)
            parts = [(self.pick_method(), first)]
            fully_paid = False
            later = self.clock + timedelta(days=self.rng.randint(1, 7))
            self.schedule(later, lambda: self.pay_rest(ref, amount - first, parts))
        else:
            parts = [(self.pick_method(), amount)]
        with transaction(self.connection) as cursor:
            count = collect_payment(cursor, ref, parts=parts, event_time=self.clock)
        if fully_paid:
            self.after_fully_paid(ref, parts)
        return count

    def pay_rest(self, ref: PaymentRef, amount: int, earlier: list[tuple[str, int]]) -> int:
        parts = [(self.pick_method(), amount)]
        with transaction(self.connection) as cursor:
            count = collect_payment(cursor, ref, parts=parts, event_time=self.clock)
        self.after_fully_paid(ref, earlier + parts)
        return count

    # --- 환불 ----------------------------------------------------------------

    def after_fully_paid(self, ref: PaymentRef, parts: list[tuple[str, int]]) -> None:
        """다 받은 수납의 뒷일을 정한다. parts는 지금까지 받은 (결제수단, 금액) 전부다."""
        roll = self.rng.random()
        if roll < REPAYMENT_RATE:
            at = self.clock + timedelta(minutes=self.rng.randint(10, 60))
            self.schedule(at, lambda: self.change_method(ref, parts))
        elif roll < REPAYMENT_RATE + REFUND_RATE:
            at = self.clock + timedelta(days=self.rng.randint(1, 14))
            self.schedule(at, lambda: self.refund(ref, parts))

    def refund(self, ref: PaymentRef, parts: list[tuple[str, int]]) -> int:
        if self.rng.random() < FULL_REFUND_SHARE:
            refunds = parts  # 받은 수단 그대로 전부 돌려준다
        else:
            method, amount = self.rng.choice(parts)
            refunds = [(method, max(1000, self.part_of(amount)))]
        with transaction(self.connection) as cursor:
            return refund_payment(cursor, ref, parts=refunds, event_time=self.clock)

    def change_method(self, ref: PaymentRef, parts: list[tuple[str, int]]) -> int:
        """전액 환불하며 재수납 표시를 남기고, 몇 분 뒤 다른 결제수단으로 다시 받는다."""
        with transaction(self.connection) as cursor:
            count = refund_payment(
                cursor, ref, parts=parts, event_time=self.clock, needs_repayment=True
            )
        total = sum(amount for _, amount in parts)
        old_methods = {method for method, _ in parts}
        new_method = self.rng.choice([m for m in METHODS if m not in old_methods] or METHODS)
        at = self.clock + timedelta(minutes=self.rng.randint(1, 5))
        self.schedule(at, lambda: self.recollect(ref, new_method, total))
        return count

    def recollect(self, ref: PaymentRef, method: str, amount: int) -> int:
        with transaction(self.connection) as cursor:
            return collect_payment(cursor, ref, parts=[(method, amount)], event_time=self.clock)

    # --- 재시작 복구 -----------------------------------------------------------

    def restore_pending(self) -> None:
        """켤 때 DB에서 진행 중인 일을 찾아 대기열에 다시 넣는다. 메모리 대기열은 재시작하면 사라진다.

        Outbox 이벤트가 아니라 아직 안 끝난 업무 행만, 기존 인덱스를 타는 시간 범위 안에서 본다.
        그래서 데이터가 쌓여도 읽는 양은 "진행 중인 일" 크기에 머문다.
        환불·결제수단 변경처럼 확률로 정하던 뒷일은 복구하지 않는다(빠져도 비율만 조금 준다).
        """
        shops = self.catalog.shop_ids
        placeholders = ", ".join(["%s"] * len(shops))
        now = mysql_datetime(self.clock)
        with self.connection.cursor() as cursor:
            # 예약: 아직 결말이 없는 것. 결말은 예약 시각 +30분 안에 나므로 하루 전부터 보면 된다.
            cursor.execute(
                f"""
                SELECT id, shop_id, customer_id, start_at, booked_price_krw
                FROM bookings
                WHERE shop_id IN ({placeholders}) AND start_at >= %s
                  AND status IN ('scheduled', 'rescheduled')
                """,
                (*shops, now - timedelta(days=1)),
            )
            bookings = cursor.fetchall()
            # 진료 중 방문: 수납 요청이 아직 없고 체크인한 지 진료 최대 시간이 안 지난 것.
            # 그보다 오래됐는데 요청이 없으면 수납 없이 끝난 방문으로 본다.
            cursor.execute(
                f"""
                SELECT v.id, v.visit_type, v.booking_id, v.shop_id, v.customer_id,
                       v.checked_in_at, b.booked_price_krw
                FROM visits v
                LEFT JOIN charts c ON c.visit_id = v.id
                LEFT JOIN bookings b ON b.id = v.booking_id
                WHERE v.shop_id IN ({placeholders}) AND v.checked_in_at >= %s
                  AND v.visit_type IN ('booked', 'walk_in') AND c.id IS NULL
                """,
                (*shops, now - timedelta(minutes=TREATMENT_MINUTES[1])),
            )
            visits = cursor.fetchall()
            # 미수: 나머지 수납은 최대 7일 뒤라 최근 8일 방문만 보면 된다.
            cursor.execute(
                f"""
                SELECT p.id, v.id, v.visit_type, v.booking_id, v.shop_id, v.customer_id,
                       p.request_amount_krw, p.payout_amount_krw, p.unpaid_amount_krw,
                       p.needs_repayment
                FROM visits v
                JOIN charts c ON c.visit_id = v.id
                JOIN payments p ON p.id = c.id
                WHERE v.shop_id IN ({placeholders}) AND v.checked_in_at >= %s
                  AND p.payment_status = 'unpaid'
                """,
                (*shops, now - timedelta(days=8)),
            )
            payments = cursor.fetchall()
            partial_ids = [row[0] for row in payments if row[7] > 0 and not row[9]]
            earlier: dict[int, list[tuple[str, int]]] = {}
            if partial_ids:
                cursor.execute(
                    f"""
                    SELECT payment_id, method, amount_krw FROM payment_transactions
                    WHERE payment_id IN ({", ".join(["%s"] * len(partial_ids))})
                      AND transaction_type = 'payment'
                    """,
                    partial_ids,
                )
                for payment_id, method, amount in cursor.fetchall():
                    earlier.setdefault(payment_id, []).append((method, int(amount)))
        self.connection.commit()  # 읽기 트랜잭션(스냅샷)을 닫는다

        for booking_id, shop_id, customer_id, start_at, price in bookings:
            self.plan_booking_outcome(
                booking_id, shop_id, customer_id, int(price), self.clock, start_at.replace(tzinfo=KST)
            )
        for visit_id, visit_type, booking_id, shop_id, customer_id, checked_in_at, price in visits:
            if price is None:
                _, price = self.rng.choice(self.catalog.services[shop_id])
            at = checked_in_at.replace(tzinfo=KST) + timedelta(minutes=self.rng.randint(*TREATMENT_MINUTES))
            self.schedule(
                max(at, self.clock),
                lambda v=visit_id, t=visit_type, b=booking_id, s=shop_id, c=customer_id, a=int(price):
                    self.request_payment(v, t, b, s, c, a),
            )
        for (payment_id, visit_id, visit_type, booking_id, shop_id, customer_id,
             request, payout, unpaid, needs_repayment) in payments:
            ref = PaymentRef(payment_id, visit_id, visit_type, booking_id, shop_id, customer_id)
            if payout == 0:
                self.plan_after_request(ref, int(request))
            elif needs_repayment:
                at = self.clock + timedelta(minutes=self.rng.randint(1, 5))
                self.schedule(at, lambda r=ref, u=int(unpaid): self.recollect(r, self.pick_method(), u))
            else:
                at = self.clock + timedelta(days=self.rng.randint(0, 3), minutes=self.rng.randint(1, 60))
                self.schedule(
                    at, lambda r=ref, u=int(unpaid), e=earlier.get(payment_id, []): self.pay_rest(r, u, e)
                )
        print(
            f"restored bookings={len(bookings)} visits={len(visits)} unpaid_payments={len(payments)}",
            flush=True,
        )

    # --- 불량 이벤트 -----------------------------------------------------------

    def inject_bad_event(self) -> int:
        kind = self.rng.choice(list(BAD_EVENT_KINDS))
        with transaction(self.connection) as cursor:
            if not insert_bad_event(cursor, kind=kind):
                return 0
        self.bad_events += 1
        return 1

    def reschedule(self, booking_id: int, shop_id: int, old: datetime, new: datetime) -> int:
        with transaction(self.connection) as cursor:
            reschedule_booking(
                cursor, booking_id=booking_id, shop_id=shop_id,
                old_start_at=old, new_start_at=new, event_time=self.clock,
            )
        return 1

    def cancel(self, booking_id: int, shop_id: int) -> int:
        with transaction(self.connection) as cursor:
            cancel_booking(cursor, booking_id=booking_id, shop_id=shop_id, event_time=self.clock)
        return 1

    def no_show(self, booking_id: int, shop_id: int) -> int:
        with transaction(self.connection) as cursor:
            mark_no_show(cursor, booking_id=booking_id, shop_id=shop_id, event_time=self.clock)
        return 1

    # --- 메인 루프 ------------------------------------------------------------

    def run(self) -> None:
        self.restore_pending()
        self.schedule(self.next_arrival_after(self.clock), self.booking_arrival)
        self.schedule(
            self.next_arrival_after(self.clock, self.walk_in_rate, CLINIC_HOURS), self.walk_in_arrival
        )
        started = time.monotonic()
        last_report = started
        while not self.stopping:
            action = heapq.heappop(self.queue)
            self.clock = max(self.clock, action.at)
            count = action.run()
            if self.rng.random() < BAD_EVENT_RATE * count:
                count += self.inject_bad_event()
            self.events_total += count

            # 속도 조절: 실제 1초에 --rate개보다 많이 쓰지 않는다.
            elapsed = time.monotonic() - started
            ahead = self.events_total / self.args.rate - elapsed
            if ahead > 0:
                time.sleep(ahead)

            now = time.monotonic()
            if now - last_report >= 60:
                rate = self.events_total / (now - started)
                print(
                    f"sim_clock={self.clock.isoformat(timespec='minutes')} "
                    f"events={self.events_total} bad={self.bad_events} avg_rate={rate:.1f}/s "
                    f"pending={len(self.queue)}",
                    flush=True,
                )
                last_report = now
        print(f"stopped at sim_clock={self.clock.isoformat()} events={self.events_total}", flush=True)


# --- 기준 데이터 -----------------------------------------------------------------


def ensure_reference_data(connection, args, rng: random.Random) -> Catalog:
    """부하용 매장·서비스·직원·고객을 처음 한 번만 만들고, 재시작하면 재사용한다."""
    with transaction(connection) as cursor:
        cursor.execute("SELECT id FROM shops WHERE shop_name LIKE %s ORDER BY id", (f"{SHOP_NAME_PREFIX}%",))
        shop_ids = [row[0] for row in cursor.fetchall()]
        if not shop_ids:
            for index in range(1, args.shops + 1):
                cursor.execute(
                    "INSERT INTO shops (shop_name, region, opened_on) VALUES (%s, %s, %s)",
                    (f"{SHOP_NAME_PREFIX} {index:03d}", rng.choice(REGIONS),
                     date(2025, 1, 1) + timedelta(days=rng.randint(0, 300))),
                )
                shop_id = cursor.lastrowid
                shop_ids.append(shop_id)
                for name, price, minutes in SERVICES:
                    cursor.execute(
                        "INSERT INTO services (shop_id, service_name, list_price_krw, duration_minutes)"
                        " VALUES (%s, %s, %s, %s)",
                        (shop_id, name, price, minutes),
                    )
                for staff_no in range(1, STAFF_PER_SHOP + 1):
                    cursor.execute(
                        "INSERT INTO staffs (shop_id, staff_name) VALUES (%s, %s)",
                        (shop_id, f"Load Staff {index:03d}-{staff_no}"),
                    )
            cursor.executemany(
                "INSERT INTO customers (segment) VALUES (%s)",
                [(rng.choice(["new", "returning"]),) for _ in range(args.customers)],
            )

        placeholders = ", ".join(["%s"] * len(shop_ids))
        cursor.execute(
            f"SELECT shop_id, id, list_price_krw FROM services WHERE shop_id IN ({placeholders})",
            shop_ids,
        )
        services: dict[int, list[tuple[int, int]]] = {}
        for shop_id, service_id, price in cursor.fetchall():
            services.setdefault(shop_id, []).append((service_id, price))
        cursor.execute(f"SELECT shop_id, id FROM staffs WHERE shop_id IN ({placeholders})", shop_ids)
        staffs: dict[int, list[int]] = {}
        for shop_id, staff_id in cursor.fetchall():
            staffs.setdefault(shop_id, []).append(staff_id)
        cursor.execute("SELECT id FROM customers ORDER BY id DESC LIMIT %s", (args.customers,))
        customer_ids = [row[0] for row in cursor.fetchall()]

    # 매장 하나를 다른 매장보다 크게 만든다(핫 파티션 실험: 파티션 키 = shop_id).
    weights = [1] * len(shop_ids)
    weights[0] = args.big_shop_factor
    return Catalog(shop_ids, weights, services, staffs, customer_ids)


def starting_clock(connection, catalog: Catalog, start: date) -> datetime:
    """부하 매장에 이미 쓴 마지막 업무 시각부터 이어서 시작한다."""
    placeholders = ", ".join(["%s"] * len(catalog.shop_ids))
    with transaction(connection) as cursor:
        cursor.execute(
            f"SELECT MAX(event_time) FROM outbox_events WHERE partition_key IN ({placeholders})",
            catalog.shop_ids,
        )
        (latest,) = cursor.fetchone()
    if latest is None:
        return datetime(start.year, start.month, start.day, tzinfo=KST)
    return latest.replace(tzinfo=KST)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rate", type=float, default=20.0, help="max events per real second")
    parser.add_argument("--start", type=date.fromisoformat, default=date(2026, 1, 1))
    parser.add_argument("--shops", type=int, default=100)
    parser.add_argument("--customers", type=int, default=50_000)
    parser.add_argument("--bookings-per-shop-day", type=int, default=30)
    parser.add_argument("--big-shop-factor", type=int, default=10)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    connection = pymysql.connect(
        host=os.environ.get("MYSQL_HOST", "localhost"),
        port=int(os.environ.get("MYSQL_PORT", "3306")),
        user=os.environ.get("MYSQL_USER", "shopslot"),
        password=os.environ.get("MYSQL_PASSWORD", "shopslot"),
        database=os.environ.get("MYSQL_DATABASE", "shopslot"),
        charset="utf8mb4",
        autocommit=False,
    )
    try:
        catalog = ensure_reference_data(connection, args, rng)
        clock = starting_clock(connection, catalog, args.start)
        print(f"load generator: shops={len(catalog.shop_ids)} start sim_clock={clock.isoformat()} "
              f"rate={args.rate}/s", flush=True)
        simulation = Simulation(connection, catalog, args, rng, clock)

        def stop(signum, frame):  # 진행 중인 트랜잭션을 끝낸 뒤 종료한다
            simulation.stopping = True

        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        simulation.run()
    finally:
        connection.close()


if __name__ == "__main__":
    main()
