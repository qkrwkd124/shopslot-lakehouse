COMPOSE := docker compose
.DEFAULT_GOAL := up

.PHONY: add-booking add-dq-fixture add-booking-dq-fixture
.PHONY: up down reset migrate connector generate-p0 verify-p0 smoke logs ps api
.PHONY: iceberg-up iceberg-demo iceberg-sql
.PHONY: thrift-up thrift-stop thrift-logs
.PHONY: dbt-build dbt-version dbt-debug dbt-booking-events dbt-booking dbt-shops refresh-shops
.PHONY: bronze-once bronze-up bronze-stop bronze-logs bronze-shops verify-bronze
.PHONY: silver-events-clean silver-bookings-events silver-bookings-current silver-visit-events silver-payment-events silver-payments-current silver-payment-transactions

add-booking:
	$(COMPOSE) --profile tools run --build --rm generator python add_booking.py

add-dq-fixture:
	$(COMPOSE) --profile tools run --build --rm generator python add_dq_fixture.py

add-booking-dq-fixture:
	$(COMPOSE) --profile tools run --build --rm generator python add_dq_fixture.py --domain booking

thrift-up:
	$(COMPOSE) up -d --build spark-thrift

thrift-stop:
	$(COMPOSE) stop spark-thrift

thrift-logs:
	$(COMPOSE) logs --follow --tail=80 spark-thrift

dbt-build:
	$(COMPOSE) --profile tools build dbt

dbt-shops: dbt-build
	$(COMPOSE) --profile tools run --rm dbt build --select dim_shops

refresh-shops: bronze-shops
	$(MAKE) dbt-shops

dbt-version:
	$(COMPOSE) --profile tools run --rm dbt --version

dbt-debug:
	$(COMPOSE) --profile tools run --rm dbt debug

dbt-booking-events: dbt-build
	$(COMPOSE) --profile tools run --rm dbt build --select +booking_events_clean +booking_event_dq

dbt-booking: dbt-build
	$(COMPOSE) --profile tools run --rm dbt build --selector booking

silver-events-clean:
	$(COMPOSE) exec -T spark python3 /opt/spark/work-dir/spark/run.py submit /opt/spark/work-dir/spark/jobs/silver_events_clean.py

silver-bookings-current:
	$(COMPOSE) exec -T spark python3 /opt/spark/work-dir/spark/run.py submit /opt/spark/work-dir/spark/jobs/silver_bookings_current.py

silver-bookings-events:
	$(COMPOSE) exec -T spark python3 /opt/spark/work-dir/spark/run.py submit /opt/spark/work-dir/spark/jobs/silver_bookings_events.py

silver-visit-events:
	$(COMPOSE) exec -T spark python3 /opt/spark/work-dir/spark/run.py submit /opt/spark/work-dir/spark/jobs/silver_visit_events.py

silver-payment-events:
	$(COMPOSE) exec -T spark python3 /opt/spark/work-dir/spark/run.py submit /opt/spark/work-dir/spark/jobs/silver_payment_events.py

silver-payments-current:
	$(COMPOSE) exec -T spark python3 /opt/spark/work-dir/spark/run.py submit /opt/spark/work-dir/spark/jobs/silver_payments_current.py

silver-payment-transactions:
	$(COMPOSE) exec -T spark python3 /opt/spark/work-dir/spark/run.py submit /opt/spark/work-dir/spark/jobs/silver_payment_transactions.py

bronze-once:
	$(COMPOSE) exec -T spark python3 /opt/spark/work-dir/spark/run.py submit /opt/spark/work-dir/spark/jobs/bronze_stream.py --available-now

bronze-shops:
	$(COMPOSE) --profile tools run --build --rm bronze-shops

bronze-up:
	$(COMPOSE) --profile streaming up -d --build bronze

bronze-stop:
	$(COMPOSE) stop bronze

bronze-logs:
	$(COMPOSE) logs --follow --tail=80 bronze

verify-bronze:
	bash scripts/verify_bronze.sh

iceberg-up:
	$(COMPOSE) up -d --build spark

iceberg-demo:
	$(COMPOSE) exec -T spark python3 /opt/spark/work-dir/spark/run.py submit /opt/spark/work-dir/spark/jobs/iceberg_demo.py

iceberg-sql:
	$(COMPOSE) exec spark python3 /opt/spark/work-dir/spark/run.py sql

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down --remove-orphans

reset:
	$(COMPOSE) --profile streaming --profile tools --profile api down -v --remove-orphans

migrate:
	$(COMPOSE) run --build --rm migrate

connector:
	./debezium/register-connector.sh

generate-p0:
	$(COMPOSE) --profile tools run --build --rm generator python produce_p0_events.py

verify-p0:
	./scripts/verify_p0.sh

smoke: reset up connector generate-p0 verify-p0

logs:
	$(COMPOSE) logs --follow --tail=100

ps:
	$(COMPOSE) ps

api:
	$(COMPOSE) --profile api up -d api
