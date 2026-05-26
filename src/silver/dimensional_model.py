# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, BooleanType, StringType
from pyspark.sql.window import Window
import re

# COMMAND ----------

df_sales   = spark.read.table("beverage.bronze.beverage_sales")
df_channel = spark.read.table("beverage.bronze.beverage_channel_group")

# COMMAND ----------

df_sales_enriched = df_sales.join(
    df_channel.select("TRADE_CHNL_DESC", "TRADE_GROUP_DESC", "TRADE_TYPE_DESC"),
    on="TRADE_CHNL_DESC",
    how="left"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### dim date

# COMMAND ----------

window_date = Window.orderBy("date_key")

df_date = (
    df_sales_enriched
    .select("DATE", "YEAR", "MONTH", "PERIOD")
    .distinct()
    .withColumn("FULL_DATE",
                F.to_date(F.col("DATE"), "M/d/yyyy"))
    .withColumn("MONTH_NAME",
        F.date_format(F.col("FULL_DATE"), "MMMM"))
    .withColumn("DATE_KEY",
        F.date_format(F.col("FULL_DATE"), "yyyyMMdd").cast("int"))
    .select("DATE_KEY", "FULL_DATE", "YEAR", "MONTH", "MONTH_NAME", "PERIOD")
    .orderBy("DATE_KEY")
)

# COMMAND ----------

df_date.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable("beverage.silver.dim_date")

# COMMAND ----------

# MAGIC %md
# MAGIC ### dim_brand

# COMMAND ----------

# DBTITLE 1,Cell 5

window_brand = Window.orderBy("BRAND_NM")

df_brand = (
    df_sales_enriched
    .select("BRAND_NM", "CE_BRAND_FLVR")
    .distinct()
    .withColumn("BRAND_KEY", F.row_number().over(window_brand))
    .withColumnRenamed("CE_BRAND_FLVR", "BRAND_FLVR")
    .select("BRAND_KEY", "BRAND_NM", "BRAND_FLVR")
)

# COMMAND ----------

df_brand.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable("beverage.silver.dim_brand")

# COMMAND ----------

# MAGIC %md
# MAGIC ### dim_channel

# COMMAND ----------

window_channel = Window.orderBy("TRADE_CHNL_DESC")

df_dim_channel = (
    df_sales_enriched
    .select("TRADE_CHNL_DESC", "CHNL_GROUP", "TRADE_GROUP_DESC", "TRADE_TYPE_DESC")
    .distinct()
    .withColumn("CHANNEL_KEY", F.row_number().over(window_channel))
    .select("CHANNEL_KEY", "TRADE_CHNL_DESC", "CHNL_GROUP", "TRADE_GROUP_DESC", "TRADE_TYPE_DESC")
)

# COMMAND ----------

df_dim_channel.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable("beverage.silver.dim_channel")

# COMMAND ----------

# MAGIC %md 
# MAGIC ## dim_region

# COMMAND ----------

window_region = Window.orderBy("BTLR_ORG_LVL_C_DESC")

df_region = (
    df_sales_enriched
    .select("BTLR_ORG_LVL_C_DESC")
    .distinct()
    .withColumn("REGION_KEY", F.row_number().over(window_region))
    .withColumnRenamed("BTLR_ORG_LVL_C_DESC", "REGION_DESC")
    .select("REGION_KEY", "REGION_DESC")
)

# COMMAND ----------

df_region.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable("beverage.silver.dim_region")

# COMMAND ----------

# MAGIC %md
# MAGIC ### dim_package

# COMMAND ----------

#Idealmente seria uma função catalogada para ser reutilizada em outros projetos

pkg_parse_schema = StructType([
    StructField("PKG_SIZE_ML",       IntegerType(), True),
    StructField("PKG_UNITS",         IntegerType(), True),
    StructField("IS_PROMO_VARIANT",  BooleanType(),  False),
    StructField("IS_SINGLE_SERVE",   BooleanType(),  False),
    StructField("PKG_FORMAT",        StringType(),   False),
])

@F.udf(returnType=pkg_parse_schema)
def parse_tsr_pckg_nm(name: str):
    """
    Parseia o TSR_PCKG_NM em atributos analíticos estruturados.

    Padrão dos dados:
        [tamanho] NRP [formato] [sufixo_opcional]

    Exemplos cobertos:
        .591L NRP 24L      → size=591ml, units=24, PACK, padrão
        .591L NRP 24L *    → size=591ml, units=24, PACK, promo
        20Z NRP 24L        → size=591ml, units=24, PACK, padrão
        20z NRP 24L S      → size=591ml, units=24, PACK, single-serve
        .5L NRP 6P         → size=500ml, units=6,  PACK, padrão
        .5L NRP 6P S       → size=500ml, units=6,  PACK, single-serve
        .5L NRP 6P*        → size=500ml, units=6,  PACK, promo
        12Z NRP 8P F       → size=355ml, units=8,  FRIDGE, padrão
    """
    import re

    if not name:
        return (None, None, False, False, "UNKNOWN")

    raw          = str(name).strip()
    is_promo     = "*" in raw
    clean        = raw.replace("*", "").strip()
    is_single    = clean.endswith(" S")
    clean        = clean.rstrip("S").strip() if is_single else clean

    size_ml  = None
    pkg_units = None
    fmt      = "PACK"

    # Padrão: .591L NRP 24L
    m = re.match(r"\.(591)L\s+NRP\s+(\d+)L", clean, re.IGNORECASE)
    if m:
        size_ml   = 591
        pkg_units = int(m.group(2))

    # Padrão: 20Z NRP 24L (20oz ≈ 591mL)
    if not size_ml:
        m = re.match(r"20Z\s+NRP\s+(\d+)L", clean, re.IGNORECASE)
        if m:
            size_ml   = 591
            pkg_units = int(m.group(1))

    # Padrão: .5L NRP 6P
    if not size_ml:
        m = re.match(r"\.5L\s+NRP\s+(\d+)P", clean, re.IGNORECASE)
        if m:
            size_ml   = 500
            pkg_units = int(m.group(1))

    # Padrão: 12Z NRP 8P F (12oz ≈ 355mL, fridge pack)
    if not size_ml:
        m = re.match(r"12Z\s+NRP\s+(\d+)P\s+F", clean, re.IGNORECASE)
        if m:
            size_ml   = 355
            pkg_units = int(m.group(1))
            fmt       = "FRIDGE"

    return (size_ml, pkg_units, is_promo, is_single, fmt)


# Aplica UDF e expande struct resultante
window_pkg = Window.orderBy("PKG_CAT", "TSR_PCKG_NM")

df_package_base = (
    df_sales_enriched
    .select("PKG_CAT", "PKG_CAT_DESC", "TSR_PCKG_NM")
    .distinct()
)

df_package = (
    df_package_base
    .withColumn("_parsed", parse_tsr_pckg_nm(F.col("TSR_PCKG_NM")))
    .withColumn("PKG_SIZE_ML",      F.col("_parsed.PKG_SIZE_ML"))
    .withColumn("PKG_UNITS",        F.col("_parsed.PKG_UNITS"))
    .withColumn("IS_PROMO_VARIANT", F.col("_parsed.IS_PROMO_VARIANT"))
    .withColumn("IS_SINGLE_SERVE",  F.col("_parsed.IS_SINGLE_SERVE"))
    .withColumn("PKG_FORMAT",       F.col("_parsed.PKG_FORMAT"))
    .drop("_parsed")
    .withColumn("PACKAGE_KEY", F.row_number().over(window_pkg))
    .select(
        "PACKAGE_KEY",
        "PKG_CAT",
        "PKG_CAT_DESC",
        "TSR_PCKG_NM",
        "PKG_SIZE_ML",
        "PKG_UNITS",
        "IS_PROMO_VARIANT",
        "IS_SINGLE_SERVE",
        "PKG_FORMAT",
    )
)

# COMMAND ----------

df_package.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable("beverage.silver.dim_package")

# COMMAND ----------

# Validação
nulls = df_package.filter(F.col("pkg_size_ml").isNull()).count()
print(f"Registros com pkg_size_ml nulo (esperado 0): {nulls}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## fact table

# COMMAND ----------

# DBTITLE 1,Cell 13

# Aliases para evitar ambiguidade
df_sales_base = df_sales_enriched.alias("sales")
df_brand_dim = df_brand.alias("brand")
df_channel_dim = df_dim_channel.alias("channel")
df_region_dim = df_region.alias("region")
df_package_dim = df_package.alias("package")

df_fact = (
    df_sales_base
    .withColumn("FULL_DATE_TMP", F.to_date(F.col("DATE"), "M/d/yyyy"))
    .withColumn("DATE_KEY", F.date_format(F.col("FULL_DATE_TMP"), "yyyyMMdd").cast("int"))
    # dim_brand → brand_key
    .join(df_brand_dim.select("BRAND_KEY", "BRAND_NM"),
          F.col("sales.BRAND_NM") == F.col("brand.BRAND_NM"), "left")
    # dim_channel → channel_key
    .join(df_channel_dim.select("CHANNEL_KEY", "TRADE_CHNL_DESC"),
          F.col("sales.TRADE_CHNL_DESC") == F.col("channel.TRADE_CHNL_DESC"), "left")
    # dim_region → region_key
    .join(df_region_dim.select("REGION_KEY", "REGION_DESC"),
          F.col("sales.BTLR_ORG_LVL_C_DESC") == F.col("region.REGION_DESC"), "left")
    # dim_package → package_key via TSR_PCKG_NM
    .join(df_package_dim.select("PACKAGE_KEY", "TSR_PCKG_NM"),
          F.col("sales.TSR_PCKG_NM") == F.col("package.TSR_PCKG_NM"), "left")
    # Returned sale
    .withColumn("IS_RETURN", F.col("DOLAR_VOLUME") < 0)
    # Table key
    .withColumn("SALE_ID", F.monotonically_increasing_id())
    .select(
        "SALE_ID",
        "DATE_KEY",
        "BRAND_KEY",
        "CHANNEL_KEY",
        "REGION_KEY",
        "PACKAGE_KEY",
        "DOLAR_VOLUME",
        "IS_RETURN",
    )
)

# COMMAND ----------

df_fact.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable("beverage.silver.fact_sales")

# COMMAND ----------

# Validação
print(f"Registros com package_key nulo: "
      f"{df_fact.filter(F.col('package_key').isNull()).count()}")