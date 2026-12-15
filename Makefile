COMPOSE := docker compose
.DEFAULT_GOAL := up

.PHONY: add-booking add-dq-fixture add-booking-dq-fixture load-start load-stop load-logs
.PHONY: up down reset migrate connector generate-p0 verify-p0 smoke logs ps api
.PHONY: iceberg-up iceberg-demo iceberg-sql
.PHONY: thrift-up thrift-stop thrift-logs
.PHONY: dbt-build dbt-version dbt-debug dbt-booking-events dbt-booking dbt-shops refresh-shops dbt-gold dbt-docs
.PHONY: bronze-once bronze-up bronze-stop bronze-logs bronze-shops verify-bronze
.PHONY: silver-events-clean silver-bookings-events silver-bookings-current silver-visit-events silver-payment-events silver-payments-current

# 부하 생성기 (가상 시계, 초당 RATE개 이벤트). 멈췄다 다시 start하면 마지막 가상 시각부터 이어서 간다.
RATE ?= 20
load-start:
	LOAD_RATE=$(RATE) $(COMPOSE) --profile load up -d --build load-generator

load-stop:
	$(COMPOSE) --profile load stop load-generator

load-logs:
	$(COMPOSE) --profile load logs -f --tail 50 load-generator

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

# Gold 전체를 한 번의 dbt 실행으로 만든다. dbt가 의존 순서(dim → fact → 집계 → 테스트)를 정한다.
# + 는 상위 source까지 선택해 Silver → Gold 계약 테스트(sources.yml)도 함께 돌린다.
dbt-gold: dbt-build
	$(COMPOSE) --profile tools run --rm dbt build --select +path:models/gold

# dbt 문서 사이트는 make up으로 함께 뜬다. 모델이 바뀐 뒤 문서를 다시 만들 때 실행한다. http://localhost:8081
dbt-docs:
	$(COMPOSE) up -d --build --force-recreate dbt-docs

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
