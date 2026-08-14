# Databricks notebook source
# MAGIC %md # 
# MAGIC <h5> Script: Raw Ingest </h5> <br>
# MAGIC <b>Autor:</b> Claudio Mercante <br>
# MAGIC <b>Descrição: </b> Ingest da planilha KPI Periodicidade na camada Standardized <br>
# MAGIC <b>Histórico:</b> <br>
# MAGIC 22.07.2022 - Criação do Script <br>

# COMMAND ----------

import sys
import logging
from pyspark.sql.window import Window
from pyspark.sql.types import LongType
from pyspark.sql.functions import *
from datetime import date, datetime
import re
spark.catalog.clearCache()

# COMMAND ----------

# MAGIC %run ./utils/Utils

# COMMAND ----------

# DBTITLE 1,Definição das variaveis
logger = spark._jvm.org.apache.log4j.LogManager.getLogger(('Ingest___TOP_KPI_STD_DATABASE___periodicidade'.replace('__TOP_KPI_STD_DATABASE__', STD_DATABASE)))
lake = spark.conf.get("spark.okr.datalake.default")

# Monta o diretorio HDFS
abfss = spark.conf.get("spark.okr.datalake.default")

database = ('__TOP_KPI_STD_DATABASE__'.replace('__TOP_KPI_STD_DATABASE__', STD_DATABASE))
tabela = 'periodicidade' 

path_standardized = "{lake}standardized/analytics/top_kpi/{tabela}".format(lake=lake,tabela=tabela)


logger.info('Iniciando a ingestão de {0}.'.format(tabela))

# COMMAND ----------

# DBTITLE 1,Faz leitura do CSV da RAW
base_gmr= f'{abfss}/raw/analytics/top_kpi/dataset/Dataset.xlsx'
name_sheet="tb_periodicidade"
try:
  df_std = spark.read.format("com.crealytics.spark.excel")\
    .option("header", "true")\
    .option("inferSchema", "True")\
    .option("maxRowsInMemory", 500)\
    .option("dataAddress","'{name_sheet}'!A1".format(name_sheet=name_sheet) )\
    .load(base_gmr)
except:
  dbutils.notebook.exit("Arquivo não enviado ainda")

# COMMAND ----------

# DBTITLE 1,Insere coluna data inclusão do registro
df_std = cria_insert_date(df_std)

# COMMAND ----------

# DBTITLE 1,Mapeia campos do dataframe
campos = mapFields(df_std)

# COMMAND ----------

# DBTITLE 1,Grava no storage a tabela Delta
cria_tabela_delta(df_std,tabela,path_standardized)

# COMMAND ----------

# DBTITLE 1,Criação do database/table no Databricks
createDatabase(database)
createDeltaTable(database, tabela, path_standardized)

# COMMAND ----------

logger.info('Ingestão de {0} finalizada com sucesso.'.format(tabela))
