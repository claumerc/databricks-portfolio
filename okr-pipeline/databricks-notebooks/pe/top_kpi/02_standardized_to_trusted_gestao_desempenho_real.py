# Databricks notebook source
# MAGIC %md # 
# MAGIC <h5> Script: Trusted Ingest </h5> <br>
# MAGIC <b>Autor:</b> Claudio Mercante <br>
# MAGIC <b>Descrição: </b> Criação da estrutura da "Gestao de Desempenho Realizado na camada trusted <br>
# MAGIC <b>Histórico:</b> <br>
# MAGIC 07.2022 - Criação do Script <br>
# MAGIC 06.2023 - Adicionando script para calculo da inflacao - Claudio Mercante <br>
# MAGIC 06.2023 - Adicionando script para calculo da multiplicador na metrica - Claudio Mercante 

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

# MAGIC %run ./utils/functions_real

# COMMAND ----------

dbutils.widgets.text("ano", "")
param_ano = dbutils.widgets.get("ano")

# COMMAND ----------

# DBTITLE 1,Definição das variaveis
logger = spark._jvm.org.apache.log4j.LogManager.getLogger(('Ingest___TOP_KPI_TRUSTED_DATABASE___gestao_desempenho_real'.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
lake = spark.conf.get("spark.okr.datalake.default")

database = ('__TOP_KPI_TRUSTED_DATABASE__'.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
tabela = 'gestao_desempenho_real' 
path_trusted = "{lake}trusted/pe/{tabela}".format(lake=lake,tabela=tabela)

df_spe_share = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
                   .select( 'id_spe'
                           ,regexp_replace('pct_100', ',', '.').cast('double').alias("pct_100")  
                           ,regexp_replace('pct_share', ',', '.').cast('double').alias("pct_share")
                           ,regexp_replace('pct_cvm', ',', '.').cast('double').alias("pct_cvm") 
                          )
df_spe_share.createOrReplaceTempView ('df_spe_share')

df_inflacao = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.termosreais".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
df_inflacao.createOrReplaceTempView ('df_termosreais')

df_metricas = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.metricas".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
df_metricas.createOrReplaceTempView ('df_metricas')

logger.info('Iniciando a ingestão de {0}.'.format(tabela))

# COMMAND ----------

df_apex  = ingest_apex(param_ano).filter('valor is not null')
df_pivot = ingest_pivot(param_ano).filter('valor is not null')
df_qualid_agua = ingest_qualidade_agua(param_ano).filter('valor is not null')
df_qualid_esgoto = ingest_qualidade_esgoto(param_ano).filter('valor is not null')
df_calc_horas = ingest_calculated_horas(param_ano)

# COMMAND ----------

df_gd = df_apex.union(df_pivot)\
               .union(df_calc_horas)\
               .union(df_qualid_agua)\
               .union(df_qualid_esgoto)
df_gd.createOrReplaceTempView ('df_gd')

# COMMAND ----------

sql = """
        select a.periodo
              ,a.id_periodo_ano_mes
              ,a.id_periodo_ano
              ,a.periodicidade
              ,a.cenario
              ,a.id_spe
              ,a.spe
              ,a.businesskey_metric
              ,a.cd_metrica
              ,'base nominal' inflacao
              ,a.origem
              ,(a.valor*pct_100)*c.fator_multiplic valor
              ,(a.valor*b.pct_share)*c.fator_multiplic valor_share
              ,(a.valor*b.pct_cvm)*c.fator_multiplic valor_cvm
        from df_gd a
        inner join df_spe_share b
        on a.id_spe = b.id_spe
        inner join df_metricas c 
        on a.cd_metrica = c.cd_metrica
        union all
        select a.periodo
              ,a.id_periodo_ano_mes
              ,a.id_periodo_ano
              ,a.periodicidade
              ,a.cenario
              ,a.id_spe
              ,a.spe
              ,a.businesskey_metric
              ,a.cd_metrica
              ,'termos reais' inflacao
              ,a.origem
              ,case when d.inflacao = 'sim' then ((a.valor*pct_100)*c.vr_tr)*d.fator_multiplic  
                    else ((a.valor*pct_100)*d.fator_multiplic)
               end  valor
              ,case when d.inflacao = 'sim' then ((a.valor*b.pct_share)*c.vr_tr)*d.fator_multiplic  
                    else ((a.valor*b.pct_share)*d.fator_multiplic)
               end valor_share
              ,case when d.inflacao = 'sim' then ((a.valor*b.pct_cvm)*c.vr_tr)*d.fator_multiplic  
                    else ((a.valor*b.pct_cvm)*d.fator_multiplic)
               end valor_cvm
        from df_gd a
        inner join df_spe_share b
        on a.id_spe = b.id_spe
        inner join df_termosreais c
        on c.ano = a.id_periodo_ano
        inner join df_metricas d 
        on a.cd_metrica = d.cd_metrica  

    """  
df_main = spark.sql(sql)
df_main.createOrReplaceTempView ('df_main')

# COMMAND ----------

# DBTITLE 1,Insere coluna data inclusão do registro
df_main = cria_insert_date(df_main)

# COMMAND ----------

# DBTITLE 1,Grava no storage a tabela Delta
cria_tabela_delta_particionada(df_main,tabela,path_trusted,['id_periodo_ano'],'id_periodo_ano',param_ano)

# COMMAND ----------

# DBTITLE 1,Criação do database/table no Databricks
createDatabase(database)
createDeltaTable(database, tabela, path_trusted)

# COMMAND ----------

logger.info('Ingestão de {0} finalizada com sucesso.'.format(tabela))
