# Models

- `sources.yml`: PySpark가 만든 `lakehouse.silver`·`lakehouse.bronze` 테이블을 source로 등록하고, Silver → Gold 계약 테스트를 둔다.
- `gold/`: Gold 모델. `dim_shops`, `fact_payment_transactions`, `shop_daily_revenue`, `shop_daily_booking_metrics`. 설명은 `docs/GOLD_GUIDE.md`.

아래 `intermediate/`, `silver/`는 예전 dbt Silver 예약 비교 모델이며 사용 중단 상태다(삭제 예정).
- `intermediate/booking/int_booking_events_validated.sql`: 예약 lifecycle을 타입화하고 `validation_error`를 계산하는 ephemeral 중간 모델이다. 실제 테이블을 만들지 않고 이를 참조하는 SQL의 CTE로 컴파일된다.
- `intermediate/booking/_int_booking_events_validated.yml`: 중간 모델과 검증 결과 컬럼을 문서화한다.
- `silver/booking_events_clean.sql`: 중간 모델에서 정상 행만 선택해 저장하는 첫 full-refresh dbt 모델이다.
- `silver/_booking_events_clean.yml`: 모델 설명과 event_id·event_type·업무 ID 기본 테스트를 정의한다.

dbt 결과는 `lakehouse.gold`에 생성한다(Silver = PySpark, Gold = dbt).
