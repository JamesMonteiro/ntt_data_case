# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

fact    = spark.read.table("beverage.silver.fact_sales")
dim_date = spark.read.table("beverage.silver.dim_date")
dim_brand = spark.read.table("beverage.silver.dim_brand")
dim_channel  = spark.read.table("beverage.silver.dim_channel")
dim_region   = spark.read.table("beverage.silver.dim_region")
dim_package   = spark.read.table("beverage.silver.dim_package")

# COMMAND ----------


fact_wide = (
    fact
    .join(dim_date.select("DATE_KEY", "YEAR", "MONTH", "MONTH_NAME", "PERIOD"), "DATE_KEY", "left")
    .join(dim_brand.select("BRAND_KEY", "BRAND_NM"), "BRAND_KEY", "left")
    .join(dim_channel.select("CHANNEL_KEY", "TRADE_CHNL_DESC", "CHNL_GROUP", "TRADE_GROUP_DESC"), "CHANNEL_KEY", "left")
    .join(dim_region.select("REGION_KEY", "REGION_DESC"),"REGION_KEY", "left")
    .join(dim_package.select(
        "PACKAGE_KEY", "PKG_CAT", "PKG_CAT_DESC", "TSR_PCKG_NM",
        "PKG_SIZE_ML", "PKG_UNITS", "IS_PROMO_VARIANT", "IS_SINGLE_SERVE", "PKG_FORMAT"
    ), "PACKAGE_KEY", "left")
)

fact_wide.createOrReplaceTempView("fact_wide")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Total Sales by Region and Trade Group in dollar

# COMMAND ----------

# DBTITLE 1,summary Channel by region
summary_channel_region = (
    fact_wide
    .groupBy("REGION_DESC", "TRADE_GROUP_DESC")
    .agg(F.round(F.sum("DOLAR_VOLUME"), 2).alias("TOTAL_DOLLAR_VOLUME"))
    .orderBy("REGION_DESC", F.desc("TOTAL_DOLLAR_VOLUME"))
)

# COMMAND ----------

summary_channel_region.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable("beverage.gold.summary_channel_region")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Total Sales by Brand per month in dollar

# COMMAND ----------

summary_brand_month = (
    fact_wide
    .filter(F.col("is_return") == False)
    .groupBy("BRAND_NM", "YEAR", "MONTH", "MONTH_NAME")
    .agg(
        F.round(F.sum("DOLAR_VOLUME"), 2).alias("TOTAL_DOLLAR_VOLUME"),
        F.count("SALE_ID").alias("TRANSACTION_COUNT"),
        F.round(F.avg("DOLAR_VOLUME"), 2).alias("AVG_DOLLAR_VOLUME"),
    )
    .orderBy("BRAND_NM", "YEAR", "MONTH")
)

# COMMAND ----------

summary_brand_month.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable("beverage.gold.summary_brand_month")

# COMMAND ----------

# MAGIC %md 
# MAGIC ### Total Sales by Brand per Region in dollar

# COMMAND ----------

from pyspark.sql import Window

summary_brand_region = (
    fact_wide
    .groupBy("REGION_DESC", "BRAND_NM")
    .agg(F.round(F.sum("DOLAR_VOLUME"), 2).alias("TOTAL_DOLLAR_VOLUME"))
    .orderBy("REGION_DESC", "TOTAL_DOLLAR_VOLUME")
)

# COMMAND ----------

summary_brand_region.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable("beverage.gold.summary_brand_region")

# COMMAND ----------

