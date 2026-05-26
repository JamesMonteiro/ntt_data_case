-- 4.1 What are the Top 3 Trade Groups (TRADE_GROUP_DESC) for each Region (Btlr_Org_LVL_C_Desc) in sales ($ Volume)? 
WITH ranked AS (
        SELECT
            REGION_DESC,
            TRADE_GROUP_DESC,
            TOTAL_DOLLAR_VOLUME,
            ROW_NUMBER() OVER (
                PARTITION BY REGION_DESC
                ORDER BY TOTAL_DOLLAR_VOLUME DESC
            ) AS RANK
        FROM summary_channel_region
    )
SELECT REGION_DESC AS region, RANK, TRADE_GROUP_DESC AS TRADE_GROUP, TOTAL_DOLLAR_VOLUME
FROM ranked
WHERE RANK <= 3
ORDER BY REGION_DESC, RANK