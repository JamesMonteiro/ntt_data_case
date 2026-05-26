-- 4.2 How much sales ($ Volume) each brand (BRAND_NM) achieved per month?
SELECT
  BRAND_NM,
  YEAR,
  MONTH,
  MONTH_NAME,
  TOTAL_DOLLAR_VOLUME,
  TRANSACTION_COUNT
FROM
  summary_brand_month
ORDER BY
  BRAND_NM,
  YEAR,
  MONTH