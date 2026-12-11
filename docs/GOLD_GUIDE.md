# Gold 가이드

Gold는 비즈니스 질문에 맞춰 모델링한 분석용 테이블이다. Silver는 PySpark가, Gold는 dbt가 만든다. 모든 Gold 모델은 `lakehouse.gold`에 생성된다(`dbt_shopslot/profiles.yml`의 기본 스키마).

## 실행

```bash
make bronze-shops   # 처음 한 번 또는 매장 원본이 바뀌었을 때 (Spark 배치)
make dbt-gold       # Gold 전체 + 상위 source 계약 테스트를 한 번에
make dbt-docs       # 모델·컬럼 설명과 lineage 문서 갱신, http://localhost:8081
```

`make dbt-gold`는 `dbt build --select +path:models/gold`다. 서로 엮인 모델(차원, 팩트, 집계)을 한 번의 실행에 넣어야 dbt가 의존 순서(source 테스트 → 차원 → 팩트 → 집계 → 테스트)를 맞춘다. 차원과 팩트를 따로 실행하면, 팩트를 가리키는 relationships 테스트가 아직 없는 팩트 테이블을 읽다가 실패할 수 있다. 앞의 `+`는 상위 source까지 선택해 `sources.yml`의 계약 테스트도 함께 돌리게 한다.

## 모델 구성

```text
bronze.shops ─────────────────────→ dim_shops ─────────────┐
silver.payment_events_clean ──────→ fact_payment_transactions ┴→ shop_daily_revenue
silver.booking_events_clean ──────→ shop_daily_booking_metrics (dim_shops 사용)
```

| 모델 | 한 행 | 입력 |
| --- | --- | --- |
| `dim_shops` | 매장 1곳 (현재값, SCD1) | `bronze.shops` |
| `fact_payment_transactions` | 수납 또는 환불 거래 1건 | `silver.payment_events_clean` |
| `shop_daily_revenue` | 매장 × 거래 날짜 1일 | `fact_payment_transactions`, `dim_shops` |
| `shop_daily_booking_metrics` | 매장 × 이벤트 날짜 1일 | `silver.booking_events_clean`, `dim_shops` |

## 매장 차원 (`dim_shops`)

매장은 운영 DB 테이블을 그대로 복사한 데이터라 Silver에서 할 일이 없다. 그래서 Silver를 거치지 않고 `bronze.shops`에서 바로 Gold 차원을 만든다. 지금은 현재값만 둔다(SCD1). 매장 지역 변경 같은 시점별 이력이 필요해지면 `bronze.shops`와 이 모델 사이에 dbt snapshot을 두고 `valid_from`/`valid_to` 구간(SCD2)으로 바꾼다. 값 검증·정제가 필요해지면 그때 PySpark Silver(`silver.shops`)를 추가한다.

## 결제 거래 팩트 (`fact_payment_transactions`)

한 행은 돈이 오간 거래 1건이다. `payment_events_clean`에서 `payment_received`, `payment_refunded`만 고른다. 요청·취소 이벤트는 돈이 움직이지 않아 제외한다. 분할 결제는 결제수단마다 1행이다.

- `transaction_date`: 거래 발생 시각(`occurred_at`)을 한국 날짜로 자른 값. Spark 세션 시간대가 `Asia/Seoul`이다.
- `signed_amount_krw`: 수납은 +, 환불은 −. 합계만 내면 순매출이다.
- 필터·그룹 기준이 될 값은 ID와 코드(`shop_id`, `customer_id`, `visit_type`, `method`, `transaction_type`)로 둔다. 이름 같은 속성은 차원에서 붙인다.

금액은 Silver가 검증한 값을 그대로 쓴다. Gold는 업무 규칙을 다시 계산하지 않고 집계만 한다.

## 매장 일일 매출 (`shop_daily_revenue`)

한 행은 매장 한 곳의 하루 매출 요약이다. 날짜는 **거래 날짜(수납일)** 기준이다. 9월 5일 결제를 9월 6일에 환불하면 9월 5일은 +, 9월 6일은 −로 잡히고, 과거 날짜 숫자는 바뀌지 않는다.

| 컬럼 | 의미 |
| --- | --- |
| `payout_krw` | 그날 받은 돈 합계 |
| `refund_krw` | 그날 돌려준 돈 합계(양수) |
| `net_revenue_krw` | `payout_krw − refund_krw`. 0이어도 거래가 없었다는 뜻은 아니다 |
| `card_krw`, `easy_pay_krw`, `bank_transfer_krw`, `cash_krw` | 결제수단별 순매출. 네 값의 합은 `net_revenue_krw` |
| `payout_count`, `refund_count` | 거래 건수. 분할 결제는 수단마다 1건 |

합계와 건수만 저장한다. 객단가·비율처럼 더할 수 없는 값은 조회할 때 계산한다. 청구액·미수액은 거래가 아니라 결제의 상태라서 여기 없고 `silver.payments_current`에서 본다. 컬럼별 상세 설명은 `models/gold/_shop_daily_revenue.yml`과 dbt docs에 있다.

**대사 테스트** `tests/assert_shop_daily_revenue_reconciles.sql`: 어제까지의 팩트 순매출 합계가 일일 집계 합계와 같아야 한다. 매장 개점일보다 이른 날짜의 거래는 날짜 뼈대에 없어 조용히 빠질 수 있는데, 그 경우 이 테스트가 실패한다.

P0 기준 결과: 300행(매장 1·2·3이 각각 9/1·9/2·9/3 개점, 어제까지), 순매출 합계 370,000원.

## 매장별 일일 예약 지표

`shop_daily_booking_metrics`는 매장별 일일 예약 생성·취소 건수를 보여준다. 한 행은 **매장 한 곳의 하루**이며, `(shop_id, report_date)` 조합은 유일해야 한다.

| 컬럼 | 의미 |
| --- | --- |
| `shop_id` | 매장 식별자 |
| `shop_name` | `dim_shops`의 매장 이름 |
| `report_date` | 집계 기준일 |
| `created_count` | 해당 날짜에 발생한 `booking_created` 이벤트 건수 |
| `cancelled_count` | 해당 날짜에 발생한 `booking_cancelled` 이벤트 건수 |

생성과 취소는 PySpark Silver `booking_events_clean`(dbt source)의 `event_time` 날짜로 각각 집계한다. 9월 4일에 생성한 예약을 9월 5일에 취소했다면 9월 4일의 생성과 9월 5일의 취소에 각각 1건이 들어간다.

## 날짜 범위와 0건 처리 (두 일일 모델 공통)

- `dim_shops.opened_on`부터 매장별로 날짜 행을 만든다. 오픈일을 포함하고 오픈 전에는 행을 만들지 않는다.
- 집계는 어제까지다. `closed_on`이 어제보다 이르면 폐업일까지 포함하고, 폐업일이 비어 있거나 오늘 이후면 어제까지 집계한다. 오늘이나 이후에 여는 매장은 행이 없다.
- 범위 안의 날짜는 이벤트나 거래가 없어도 행을 만들고 값을 `0`으로 표시한다.

Spark SQL에서 `sequence`와 `explode`로 매장별 날짜 행을 만들고, `booking_events_clean`에서 구한 집계를 `shop_id`와 `report_date` 두 컬럼으로 `LEFT JOIN`한다. 집계가 비어 있는 날에는 `coalesce`로 건수를 `0`으로 채운다.

## 기대 결과 예시

B매장이 9월 3일에 열고 9월 5일에 폐업했다고 가정한다. 어제가 9월 6일이고, 예약 1건이 9월 4일에 생성돼 9월 5일에 취소됐다면 결과는 아래와 같다. 9월 2일과 9월 6일에는 B매장 행이 없어야 한다.

| report_date | created_count | cancelled_count |
| --- | ---: | ---: |
| 9월 3일 | 0 | 0 |
| 9월 4일 | 1 | 0 |
| 9월 5일 | 0 | 1 |

이 문서는 목표 요구사항을 기록한다. [dbt 모델](../dbt_shopslot/models/gold/shop_daily_booking_metrics.sql)에 날짜 범위와 0건 처리까지 반영한 뒤, 위 예시와 `(shop_id, report_date)`의 유일성을 확인한다.
