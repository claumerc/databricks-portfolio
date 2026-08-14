# Databricks notebook source
# MAGIC %md # 
# MAGIC <h5> Script: Raw Ingest </h5> <br>
# MAGIC <b>Autor:</b> Claudio Mercante <br>
# MAGIC <b>Descrição: </b> Ingest da planilha Key People na camada Standardized <br>
# MAGIC <b>Histórico:</b> <br>
# MAGIC 02.01.2022 - Criação do Script <br>

# COMMAND ----------

import sys
import logging
from pyspark.sql.window import Window
from pyspark.sql import Row
from pyspark.sql.types import *
from pyspark.sql.functions import *
from datetime import date, datetime
import re
spark.catalog.clearCache()

# COMMAND ----------

# MAGIC %run ./utils/Utils

# COMMAND ----------

# DBTITLE 1,Definição das variaveis
logger = spark._jvm.org.apache.log4j.LogManager.getLogger('Ingest_std_pe_cenario')
lake = spark.conf.get("spark.okr.datalake.default")

database = ('__TOP_KPI_STD_DATABASE__'.replace('__TOP_KPI_STD_DATABASE__', STD_DATABASE))
tabela = 'keypeople' 

path_standardized = "{lake}standardized/analytics/top_kpi/{tabela}".format(lake=lake,tabela=tabela)


logger.info('Iniciando a ingestão de {0}.'.format(tabela))

# COMMAND ----------

# DBTITLE 1,Faz leitura do CSV da RAW
main_schema = StructType([
                              StructField("cpf", StringType(), True),
                              StructField("data_inicio", StringType(), True)
                          ])  

df_std = spark.read.format('csv')\
          .option('delimiter', ';')\
          .schema(main_schema)\
          .option('encoding', 'UTF-8')\
          .option('header', 'true')\
          .load(f'{abfss}/raw/analytics/top_kpi/keypeople/keypeople.csv')\
          .select( 
                   col('cpf').alias('cpf')
                  ,to_date(col('data_inicio'),"dd/MM/yyyy").alias('data_inicio')
                  )

# COMMAND ----------

# DBTITLE 1,Insere coluna data inclusão do registro
df_std = cria_insert_date(df_std)

# COMMAND ----------

# DBTITLE 1,Grava no storage a tabela Delta
cria_tabela_delta(df_std,tabela,path_standardized)

# COMMAND ----------

# DBTITLE 1,Criação do database/table no Databricks
createDatabase(database)
createDeltaTable(database, tabela, path_standardized)

# COMMAND ----------

logger.info('Ingestão de {0} finalizada com sucesso.'.format(tabela))

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from STD_DATABASE.keypeople
