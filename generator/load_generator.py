"""Continuous load generator: writes realistic clinic traffic into MySQL at a fixed rate.

Business times follow a simulated clock that only moves forward, so a few real hours
produce weeks of business data. System times (created_at, Kafka, Bronze) stay real,
which keeps CDC lag measurable. Every business action is one MySQL transaction with
its outbox event, the same path the web service uses (MySQL -> Debezium -> Kafka).

Step 1: reference data, simulated clock, rate control, and the booking lifecycle
(create, reschedule, cancel, no-show). Check-in, visits and payments come next.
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
    create_booking,
    mark_no_show,
    reschedule_booking,
    transaction,
)

SHOP_NAME_PREFIX = "Load Shop"
REGIONS = ["seoul", "gyeonggi", "incheon", "busan", "daegu", "daejeon", "gwangju"]
SERVICES = [("consultation", 30_000, 30), ("standard_care", 80_000, 60), ("premium_care", 200_000, 90)]
STAFF_PER_SHOP = 3

# Shares of bookings by fate (confirmed 2026-12-14).
CANCEL_RATE = 0.10
NO_SHOW_RATE = 0.05
RESCHEDULE_RATE = 0.15

BOOKING_HOURS = (8, 22)   # bookings are made online between 08:00 and 22:00
SLOT_HOURS = (10, 19)     # appointment slots start between 10:00 and 19:30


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
        self.stopping = False
        bookings_per_day = sum(catalog.shop_weights) * args.bookings_per_shop_day
        window_seconds = (BOOKING_HOURS[1] - BOOKING_HOURS[0]) * 3600
        self.arrival_rate = bookings_per_day / window_seconds  # bookings per simulated second

    # --- scheduling -----------------------------------------------------------

    def schedule(self, at: datetime, run: Callable[[], int]) -> None:
        heapq.heappush(self.queue, Action(at, next(self.seq), run))

    def next_arrival_after(self, moment: datetime) -> datetime:
        candidate = moment + timedelta(seconds=self.rng.expovariate(self.arrival_rate))
        opens = candidate.replace(hour=BOOKING_HOURS[0], minute=0, second=0, microsecond=0)
        closes = candidate.replace(hour=BOOKING_HOURS[1], minute=0, second=0, microsecond=0)
        if candidate < opens:
            return opens
        if candidate >= closes:
            return opens + timedelta(days=1)
        return candidate

    # --- booking lifecycle ----------------------------------------------------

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
            created_at = at  # later actions must come after the reschedule

        roll = self.rng.random()
        if roll < CANCEL_RATE:
            self.schedule(self.between(created_at, start_at), lambda: self.cancel(booking_id, shop_id))
        elif roll < CANCEL_RATE + NO_SHOW_RATE:
            self.schedule(start_at + timedelta(minutes=30), lambda: self.no_show(booking_id, shop_id))
        # else: checked in at start_at (step 2: visits)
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

    # --- main loop ------------------------------------------------------------

    def run(self) -> None:
        self.schedule(self.next_arrival_after(self.clock), self.booking_arrival)
        started = time.monotonic()
        last_report = started
        while not self.stopping:
            action = heapq.heappop(self.queue)
            self.clock = max(self.clock, action.at)
            self.events_total += action.run()

            # Rate control: never run ahead of --rate events per real second.
            elapsed = time.monotonic() - started
            ahead = self.events_total / self.args.rate - elapsed
            if ahead > 0:
                time.sleep(ahead)

            now = time.monotonic()
            if now - last_report >= 60:
                rate = self.events_total / (now - started)
                print(
                    f"sim_clock={self.clock.isoformat(timespec='minutes')} "
                    f"events={self.events_total} avg_rate={rate:.1f}/s pending={len(self.queue)}",
                    flush=True,
                )
                last_report = now
        print(f"stopped at sim_clock={self.clock.isoformat()} events={self.events_total}", flush=True)


# --- reference data -------------------------------------------------------------


def ensure_reference_data(connection, args, rng: random.Random) -> Catalog:
    """Create load shops, services, staff and customers once; reuse them on restart."""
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

    # One shop is much bigger than the rest (hot partition experiment: key = shop_id).
    weights = [1] * len(shop_ids)
    weights[0] = args.big_shop_factor
    return Catalog(shop_ids, weights, services, staffs, customer_ids)


def starting_clock(connection, catalog: Catalog, start: date) -> datetime:
    """Resume from the latest business time already written for load shops."""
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

        def stop(signum, frame):  # finish the current transaction, then exit
            simulation.stopping = True

        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        simulation.run()
    finally:
        connection.close()


if __name__ == "__main__":
    main()
