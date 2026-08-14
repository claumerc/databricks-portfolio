# Databricks notebook source
# MAGIC %md # 
# MAGIC <h5> Script: Raw Ingest </h5> <br>
# MAGIC <b>Autor:</b> Claudio Mercante <br>
# MAGIC <b>Descrição: </b> Criação da estrutura da Acompanhamento Apex na camada trusted <br>
# MAGIC <b>Histórico:</b> <br>
# MAGIC 22.07.2022 - Criação do Script <br>

# COMMAND ----------

import sys
import logging
from pyspark.sql.window import Window
from pyspark.sql.types import LongType
from pyspark.sql.functions import *
from datetime import date, datetime
from pyspark.sql.window import Window
import re
spark.catalog.clearCache()

# COMMAND ----------

# MAGIC %run ./utils/Utils

# COMMAND ----------

# DBTITLE 1,Definição das variaveis
logger = spark._jvm.org.apache.log4j.LogManager.getLogger('Ingest_trd_pe_cenario')
lake = spark.conf.get("spark.okr.datalake.default")

database = ('__TOP_KPI_TRUSTED_DATABASE__'.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
tabela = 'apex_acompanhamento_status'

tabela_ind425_okr = 'apex_acompanhamento_status_ind425_okr'

path_trusted = "{lake}trusted/pe/{tabela}".format(lake=lake,tabela=tabela)
path_trusted_ind425_okr = "{lake}trusted/pe/{tabela}".format(lake=lake,tabela=tabela_ind425_okr)

logger.info('Iniciando a ingestão de {0}.'.format(tabela))

# COMMAND ----------

# DBTITLE 1,Faz leitura do Tabela da Standardized
df_apex = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.acompanhamento_status".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
df_apex.createOrReplaceTempView ('df_apex')

# COMMAND ----------

#    %sql
#    select  unidade,periodo, sum(valor)
#    from TRUSTED_DATABASE.acompanhamento_status
#    where id=93 and cenario=2 and periodo between '2022-01-01' and '2022-12-01' and unidade = 'MAUA'
#    group by unidade,periodo

# COMMAND ----------

# DBTITLE 1,Tratamento para pegar a maior data de execução para metricas duplicadas
sql = """
          select a.*
          from df_apex a
          inner join (select UNIDADE,id,cenario,PERIODO,max(replace(DATA_EXECUCAO,'-','')) DATA_EXECUCAO
                      from df_apex 
                      group by UNIDADE,id,cenario,PERIODO) b
          on a.UNIDADE = b.UNIDADE 
             and replace(a.DATA_EXECUCAO,'-','')  = b.DATA_EXECUCAO  
             and a.PERIODO = b.PERIODO
             and a.id = b.id
             and a.cenario = b.cenario
      """
df_main = spark.sql(sql)             

# COMMAND ----------

#Cria tabela com resultado okr do indicador 425
df_filtered = (
  df_main
  .filter(~col('UNIDADE').isin(['RMM', 'ARAGUAIA-PARA', 'CAPIVARI', 'MANSO']))
  .filter(col('CENARIO') == '2')
  .filter(col('ID').isin(408, 85))
  .groupBy(col('PERIODO')).pivot('ID').sum('Valor')
)

w85 = Window.orderBy('PERIODO').rowsBetween(-11, 0)
w408 = Window.orderBy('PERIODO').rowsBetween(-11, 0)

df_result_425 = (
  df_filtered
  .select(
    'PERIODO', '85', '408'
    ,sum('85').over(w85).alias('soma_12_periodos_ind_85')
    ,sum('408').over(w408).alias('soma_12_periodos_ind_408')
  )
  .withColumn('425', (col('soma_12_periodos_ind_408') / col('soma_12_periodos_ind_85')) * 1000)
)

# COMMAND ----------

# DBTITLE 1,Insere coluna data inclusão do registro
df_main = cria_insert_date(df_main)
df_result_425 = cria_insert_date(df_result_425)

# COMMAND ----------

# DBTITLE 1,Grava no storage a tabela Delta
cria_tabela_delta(df_main,tabela,path_trusted)
cria_tabela_delta(df_result_425,tabela_ind425_okr,path_trusted_ind425_okr)

# COMMAND ----------

# DBTITLE 1,Criação do database/table no Databricks
createDatabase(database)
createDeltaTable(database, tabela, path_trusted)
createDeltaTable(database, tabela_ind425_okr,  path_trusted_ind425_okr)

# COMMAND ----------

logger.info('Ingestão de {0} finalizada com sucesso.'.format(tabela))
