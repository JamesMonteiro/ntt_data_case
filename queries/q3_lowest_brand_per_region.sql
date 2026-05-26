-- 4.3 Which are the lowest brand (BRAND_NM) in sales ($ Volume) for each region (Btlr_Org_LVL_C_Desc)?
WITH ranked AS (
  SELECT
    REGION_DESC,
    BRAND_NM,
    TOTAL_DOLLAR_VOLUME,
    ROW_NUMBER() OVER (PARTITION BY REGION_DESC ORDER BY TOTAL_DOLLAR_VOLUME ASC) AS RANK
  FROM
    summary_brand_region
)
SELECT
  REGION_DESC AS region,
  BRAND_NM,
  TOTAL_DOLLAR_VOLUME
FROM
  ranked
WHERE
  RANK = 1
ORDER BY
  REGION_DESC