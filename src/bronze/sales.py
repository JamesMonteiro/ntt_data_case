# Databricks notebook source
import requests
import pandas as pd
from io import StringIO
import os
from pyspark.sql import functions as F
from pyspark.logger import PySparkLogger

# COMMAND ----------

# DBTITLE 1,Parâmetros e credenciais
logger = PySparkLogger.getLogger()

storage_account = "datapipelinenttdata"
container       = "beverage/sales"
sas_token       = dbutils.secrets.get(scope="azure-storage",key="sas-token")

# COMMAND ----------

# DBTITLE 1,Leitura arquivos em blob
logger.info("Lendo dados de vendas do Azure Blob Storage a partir de csv com UTF-16")

blob_path = "abi_bus_case1_beverage_sales_20210726.csv"

url = (
    f"https://{storage_account}.blob.core.windows.net/"
    f"{container}/{blob_path}?{sas_token}"
)

local_path = "/Volumes/beverage/sandbox/datasets/tmp/sales/abi_bus_case1_beverage_sales_20210726.csv"

response = requests.get(url)
response.raise_for_status()

with open(local_path, "wb") as f:
    f.write(response.content)

df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .option("delimiter", "\t")
    .option("encoding", "UTF-16")
    .load(local_path)
)

# Atentar a limitação do Free Edition do Databricks

# COMMAND ----------

# DBTITLE 1,Tratamento_prévio
# Renomeia todas as colunas para CAPSLOCK
for col_name in df.columns:
    df = df.withColumnRenamed(col_name, col_name.upper())

# Tratamento de colunas
df = df.withColumnRenamed("$ VOLUME", "DOLAR_VOLUME")

# Metadados para controle
df = df.withColumn("_ingestion_ts", F.current_timestamp()).withColumn(
    "_file_name", F.col("_metadata.file_name")
)

# COMMAND ----------

# DBTITLE 1,Salva como delta table
df.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable("beverage.bronze.beverage_sales")

# COMMAND ----------

# DBTITLE 1,Exclui os arquivos temporários do diretório
if os.path.exists(local_path):
    os.remove(local_path)

# COMMAND ----------

