# Databricks notebook source
import requests
import pandas as pd
from io import StringIO
import os
from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Parâmetros e credenciais
storage_account = "datapipelinenttdata"
container       = "beverage/channel_features"
sas_token       = dbutils.secrets.get(scope="azure-storage",key="sas-token")

# COMMAND ----------

# DBTITLE 1,Leitura arquivos em blob
blob_path = "abi_bus_case1_beverage_channel_group_20210726.csv"

url = (
    f"https://{storage_account}.blob.core.windows.net/"
    f"{container}/{blob_path}?{sas_token}"
)

local_path = "/Volumes/beverage/sandbox/datasets/tmp/abi_bus_case1_beverage_channel_group_20210726.csv"

response = requests.get(url)
response.raise_for_status()

with open(local_path, "wb") as f:
    f.write(response.content)

df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .load(local_path)
)

#metadados para controle
df = df.withColumn("_ingestion_ts", F.current_timestamp())\
        .withColumn("_file_name", F.col("_metadata.file_name"))

# Atentar a limitação do Free Edition do Databricks

# COMMAND ----------

# DBTITLE 1,Salva como delta table
df.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable("beverage.bronze.beverage_channel_group")

# COMMAND ----------

# DBTITLE 1,Exclui os arquivos temporários do diretório
if os.path.exists(local_path):
    os.remove(local_path)