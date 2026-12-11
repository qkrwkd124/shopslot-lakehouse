{{
  config(
    materialized='table',
    tblproperties={
      'format-version': '2',
      'write.format.default': 'parquet'
    }
  )
}}
-- 한 행 = 매장 1곳의 하루(거래 날짜 = 수납일 기준) 매출 요약.
-- 거래가 없는 날도 0원으로 한 행을 둔다. 날짜 범위는 매장 영업 기간이며 어제까지다.
-- (shop_daily_booking_metrics와 같은 날짜 뼈대. Spark least는 NULL을 건너뛰어 영업 중 매장은 어제까지.)
-- 합계와 건수만 둔다. 객단가·비율처럼 더할 수 없는 값은 조회할 때 계산한다.
with daily as (
    select
        shop_id,
        transaction_date as report_date,
        sum(case when transaction_type = 'payment' then amount_krw else 0 end) as payout_krw,
        sum(case when transaction_type = 'refund' then amount_krw else 0 end) as refund_krw,
        sum(signed_amount_krw) as net_revenue_krw,
        -- 결제수단별 순매출. 환불은 signed_amount가 음수라 그 수단 매출에서 빠진다.
        sum(case when method = 'card' then signed_amount_krw else 0 end) as card_krw,
        sum(case when method = 'easy_pay' then signed_amount_krw else 0 end) as easy_pay_krw,
        sum(case when method = 'bank_transfer' then signed_amount_krw else 0 end) as bank_transfer_krw,
        sum(case when method = 'cash' then signed_amount_krw else 0 end) as cash_krw,
        count(case when transaction_type = 'payment' then 1 end) as payout_count,
        count(case when transaction_type = 'refund' then 1 end) as refund_count
    from {{ ref('fact_payment_transactions') }}
    group by shop_id, transaction_date
),
report_dates as (
    select
        shop_id,
        shop_name,
        explode(
            sequence(opened_on, least(closed_on, date_sub(current_date(), 1)))
        ) as report_date
    from {{ ref('dim_shops') }}
    where opened_on < current_date()
)
select
    rd.shop_id,
    rd.shop_name,
    rd.report_date,
    coalesce(d.payout_krw, 0) as payout_krw,
    coalesce(d.refund_krw, 0) as refund_krw,
    coalesce(d.net_revenue_krw, 0) as net_revenue_krw,
    coalesce(d.card_krw, 0) as card_krw,
    coalesce(d.easy_pay_krw, 0) as easy_pay_krw,
    coalesce(d.bank_transfer_krw, 0) as bank_transfer_krw,
    coalesce(d.cash_krw, 0) as cash_krw,
    coalesce(d.payout_count, 0) as payout_count,
    coalesce(d.refund_count, 0) as refund_count
from report_dates rd
left join daily d
    on rd.shop_id = d.shop_id
    and rd.report_date = d.report_date
