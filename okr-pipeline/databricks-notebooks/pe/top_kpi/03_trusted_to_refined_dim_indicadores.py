# Databricks notebook source
# MAGIC %md # 
# MAGIC <h5> Script: Raw Ingest </h5> <br>
# MAGIC <b>Autor:</b> Claudio Mercante <br>
# MAGIC <b>Descrição: </b> Criação da dimensão indicadores na camada refined <br>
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
logger = spark._jvm.org.apache.log4j.LogManager.getLogger('Ingest_ref_pe_cenario')
lake = spark.conf.get("spark.okr.datalake.default")

database = ('__TOP_KPI_REFINED_DATABASE__'.replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))
tabela = 'dim_indicadores' 
path_trusted = "{lake}refined/pe/{tabela}".format(lake=lake,tabela=tabela)


logger.info('Iniciando a ingestão de {0}.'.format(tabela))

# COMMAND ----------

# DBTITLE 1,Faz leitura do Tabela da Standardized
df_categoria = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.categoria".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))).select("id_categoria","nom_categoria")


df_main = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.guia_indicadores".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
               .select('id_indicador'                 
                       ,'indicador' 
                       ,'categoria' 
                       ,'id_semaforo' 
                       ,'id_unidade_medida' 
                       ,'num_casas_decimais' 
                       ,'formatacao' 
                       ,'nom_resumido')

df_main = df_main.join(df_categoria, df_categoria.nom_categoria == df_main.categoria,how="inner").drop(df_categoria.nom_categoria)      

df_main = df_main.select('id_indicador'                 
                       ,'indicador' 
                       ,'id_categoria'
                       ,'categoria' 
                       ,'id_semaforo' 
                       ,'id_unidade_medida' 
                       ,'num_casas_decimais' 
                       ,'formatacao' 
                       ,'nom_resumido')

# COMMAND ----------

# DBTITLE 1,Insere coluna data inclusão do registro
df_main = cria_insert_date(df_main)

# COMMAND ----------

df_main = df_main.withColumn("id_semaforo", df_main["id_semaforo"].cast("int"))

# COMMAND ----------

# DBTITLE 1,Grava no storage a tabela Delta
cria_tabela_delta(df_main,tabela,path_trusted)

# COMMAND ----------

# DBTITLE 1,Criação do database/table no Databricks
createDatabase(database)
createDeltaTable(database, tabela, path_trusted)

# COMMAND ----------

logger.info('Ingestão de {0} finalizada com sucesso.'.format(tabela))
