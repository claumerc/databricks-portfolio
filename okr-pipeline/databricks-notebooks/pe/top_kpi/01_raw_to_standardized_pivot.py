# Databricks notebook source
# MAGIC %md # 
# MAGIC <h5> Script: Raw Ingest </h5> <br>
# MAGIC <b>Autor:</b> Claudio Mercante <br>
# MAGIC <b>Descrição: </b> Ingest da planilha KPI Pivot na camada Standardized <br>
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
logger = spark._jvm.org.apache.log4j.LogManager.getLogger(('Ingest___TOP_KPI_STD_DATABASE___pivot'.replace('__TOP_KPI_STD_DATABASE__', STD_DATABASE)))
lake = spark.conf.get("spark.okr.datalake.default")

# Monta o diretorio HDFS
abfss = spark.conf.get("spark.okr.datalake.default")

database = ('__TOP_KPI_STD_DATABASE__'.replace('__TOP_KPI_STD_DATABASE__', STD_DATABASE))
tabela = 'pivot' 

path_standardized = "{lake}standardized/analytics/top_kpi/{tabela}".format(lake=lake,tabela=tabela)


logger.info('Iniciando a ingestão de {0}.'.format(tabela))

# COMMAND ----------

base_gmr= f'{abfss}/raw/analytics/top_kpi/pivot/2021.csv'

df_std_2021 = spark.read.format('csv')\
          .option('delimiter', ';')\
          .option('encoding', 'UTF-8')\
          .option('header', 'true')\
          .load(base_gmr)\
          .select( col('Consolidação').alias('periodicidade')
                  ,col('Cenário').alias('cenario')
                  ,col('Indicador').alias('businesskey_metric')
                  ,col('SPE').alias('spe')
                  ,to_date(col('Data'),"dd/MM/yyyy").alias('periodo')
                  ,col('Valor').alias('valor')
                  )
df_std_2021 = df_std_2021.withColumn( 'valor' , regexp_replace('Valor', ',', '.') )
df_std_2021 = df_std_2021.withColumn( 'flag' , lit('AnoAnterior.csv') )

# COMMAND ----------

# DBTITLE 1,Faz leitura do CSV da RAW - Ano Anterior
base_gmr= f'{abfss}/raw/analytics/top_kpi/pivot/AnoAnterior.csv'

df_std_AnoAnterior = spark.read.format('csv')\
          .option('delimiter', ';')\
          .option('encoding', 'UTF-8')\
          .option('header', 'true')\
          .load(base_gmr)\
          .select( col('Consolidação').alias('periodicidade')
                  ,col('Cenário').alias('cenario')
                  ,col('Indicador').alias('businesskey_metric')
                  ,col('SPE').alias('spe')
                  ,to_date(col('Data'),"dd/MM/yyyy").alias('periodo')
                  ,col('Valor').alias('valor')
                  )
df_std_AnoAnterior = df_std_AnoAnterior.withColumn( 'valor' , regexp_replace('Valor', ',', '.') )
df_std_AnoAnterior = df_std_AnoAnterior.withColumn( 'flag' , lit('AnoAnterior.csv') )

# COMMAND ----------

# DBTITLE 1,Faz leitura do CSV da RAW - Historico
base_gmr= f'{abfss}/raw/analytics/top_kpi/pivot/Historico.csv'

df_std_hist = spark.read.format('csv')\
          .option('delimiter', ';')\
          .option('encoding', 'UTF-8')\
          .option('header', 'true')\
          .load(base_gmr)\
          .select( col('Consolidação').alias('periodicidade')
                  ,col('Cenário').alias('cenario')
                  ,col('Indicador').alias('businesskey_metric')
                  ,col('SPE').alias('spe')
                  ,to_date(col('Data'),"dd/MM/yyyy").alias('periodo')
                  ,col('Valor').alias('valor')
                  )
df_std_hist = df_std_hist.withColumn( 'valor' , regexp_replace('Valor', ',', '.') )
df_std_hist = df_std_hist.withColumn( 'flag' , lit('Historico.csv') )

# COMMAND ----------

# DBTITLE 1,Faz leitura do CSV da RAW - Ano Atual
base_gmr= f'{abfss}/raw/analytics/top_kpi/pivot/AnoAtual.csv'

df_std_AnoAtual = spark.read.format('csv')\
          .option('delimiter', ';')\
          .option('encoding', 'UTF-8')\
          .option('header', 'true')\
          .load(base_gmr)\
          .select( col('Consolidação').alias('periodicidade')
                  ,col('Cenário').alias('cenario')
                  ,col('Indicador').alias('businesskey_metric')
                  ,col('SPE').alias('spe')
                  ,to_date(col('Data'),"dd/MM/yyyy").alias('periodo')
                  ,col('Valor').alias('valor')
                  )
df_std_AnoAtual = df_std_AnoAtual.withColumn( 'valor' , regexp_replace('Valor', ',', '.') )
df_std_AnoAtual = df_std_AnoAtual.withColumn( 'flag' , lit('AnoAtual.csv') )

# COMMAND ----------

# DBTITLE 1,Union ate 2021 e 2022
df_std = df_std_AnoAnterior.union(df_std_AnoAtual).union(df_std_hist).union(df_std_2021)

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
