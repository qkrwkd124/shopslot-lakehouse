{{
  config(
    materialized='table',
    tblproperties={
      'format-version': '2',
      'write.format.default': 'parquet'
    }
  )
}}
-- 한 행 = 매장 1곳. 팩트와 집계가 조인하는 분석용 매장 차원이다(현재값만, SCD1).
-- 매장은 운영 DB 테이블 복사본이라 정제할 일이 없어 Silver를 거치지 않고 Bronze에서 바로 만든다.
-- 시점별 이력이 필요하면 bronze.shops와 이 모델 사이에 dbt snapshot을 둔다(SCD2).
-- 값 검증·정제가 필요해지면 그때 PySpark Silver(silver.shops)를 추가한다.
select
    id as shop_id,
    shop_name,
    region,
    is_active,
    created_at,
    updated_at,
    opened_on,
    closed_on,
    bronze_ingested_at
from {{ source('bronze', 'shops') }}