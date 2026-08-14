# Databricks notebook source
# MAGIC %md # 
# MAGIC <h5> Script: Refined Ingest </h5> <br>
# MAGIC <b>Autor:</b> Claudio Mercante <br>
# MAGIC <b>Descrição: </b> Criação da fato gestao de metricas na camada refined <br>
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
logger = spark._jvm.org.apache.log4j.LogManager.getLogger('Ingest_fto_gestao_metricas')
lake = spark.conf.get("spark.okr.datalake.default")

database = ('__TOP_KPI_REFINED_DATABASE__'.replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))
tabela = 'fto_gestao_metricas' 
path_trusted = "{lake}refined/pe/{tabela}".format(lake=lake,tabela=tabela)


logger.info('Iniciando a ingestão de {0}.'.format(tabela))

# COMMAND ----------

# DBTITLE 1,Faz leitura das tabelas
df_main = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
               .select('id_spe','id_hierarquia','nom_spe','ativo','regional').filter("ativo = 'Sim'")

dim_cenario       = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_cenario".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE)))
dim_cenario.createOrReplaceTempView ('dim_cenario')

dim_metricas       = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_metricas".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE)))
dim_metricas.createOrReplaceTempView ('dim_metricas')

metricas_indicador = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.metricas_indicador".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
metricas_indicador.createOrReplaceTempView ('metricas_indicador')

dim_periodicidade = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_periodicidade".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE)))
dim_periodicidade.createOrReplaceTempView ('dim_periodicidade')

dim_spe           = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_spe".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE)))
dim_spe.createOrReplaceTempView ('dim_spe')

dim_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE)))
dim_indicadores.createOrReplaceTempView ('dim_indicadores')

dim_participacao     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_participacao".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE)))
dim_participacao.createOrReplaceTempView ('dim_participacao')

dim_consolidacao       = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_consolidacao".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE)))
dim_consolidacao.createOrReplaceTempView ('dim_consolidacao')

df_gestao = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
df_gestao = df_gestao.withColumn( 'tip_agg' , lit('') ) 

dim_inflacao     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_inflacao".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE)))
dim_inflacao.createOrReplaceTempView ('dim_inflacao')



df_gestao_previsto = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
df_gestao_previsto = df_gestao_previsto.withColumn( 'tip_agg' , lit('') ) 

df_gestao_previsto = df_gestao_previsto.select( 'periodo'
                              ,'id_periodo_ano_mes'
                              ,'id_periodo_ano'
                              ,'periodicidade'
                              ,'cenario'
                              ,'id_spe'
                              ,'cd_metrica'
                              ,'inflacao'
                              ,'tip_agg'
                              ,'valor' )

df_gestao_acum_spe   = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_acum".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
df_gestao_acum_spe = df_gestao_acum_spe.withColumn( 'tip_agg' , lit('') ) 

df_gestao_acum_spe = df_gestao_acum_spe.select( 'periodo'
                                ,'id_periodo_ano_mes'
                                ,'id_periodo_ano'
                                ,'periodicidade'
                                ,'cenario'
                                ,'id_spe'
                                ,'cd_metrica'
                                ,'inflacao'
                                ,'tip_agg'
                                ,'valor')

df_gestao_previsto_acum_spe   = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_acum".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
df_gestao_previsto_acum_spe   = df_gestao_previsto_acum_spe.withColumn( 'tip_agg' , lit('') ) 


df_gestao_previsto_acum_spe = df_gestao_previsto_acum_spe.select( 'periodo'
                                ,'id_periodo_ano_mes'
                                ,'id_periodo_ano'
                                ,'periodicidade'
                                ,'cenario'
                                ,'id_spe'
                                ,'cd_metrica'
                                ,'inflacao'
                                ,'tip_agg'
                                ,'valor')

df_gestao_reg   = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_regional".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
                        .select( 'periodo'
                                ,'id_periodo_ano_mes'
                                ,'id_periodo_ano'
                                ,'periodicidade'
                                ,'cenario'
                                ,'id_spe'
                                ,'cd_metrica'
                                ,'inflacao'
                                ,'tip_agg'
                                ,'valor')

df_gestao_okr   = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_okr".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
                        .select( 'periodo'
                                ,'id_periodo_ano_mes'
                                ,'id_periodo_ano'
                                ,'periodicidade'
                                ,'cenario'
                                ,'id_spe'
                                ,'cd_metrica'
                                ,'inflacao'
                                ,'tip_agg'
                                ,'valor')

df_gestao_okr_acum  = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_okr_acum".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
                         .select( 'periodo'
                                 ,'id_periodo_ano_mes'
                                 ,'id_periodo_ano'
                                 ,'periodicidade'
                                 ,'cenario'
                                 ,'id_spe'
                                 ,'cd_metrica'
                                 ,'inflacao'
                                 ,'tip_agg'
                                 ,'valor')

df_gestao_previsto_reg   = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_regional".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
                        .select( 'periodo'
                                ,'id_periodo_ano_mes'
                                ,'id_periodo_ano'
                                ,'periodicidade'
                                ,'cenario'
                                ,'id_spe'
                                ,'cd_metrica'
                                ,'inflacao'
                                ,'tip_agg'
                                ,'valor')

df_gestao_reg_acum   = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_regional_acum".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
                        .select( 'periodo'
                                ,'id_periodo_ano_mes'
                                ,'id_periodo_ano'
                                ,'periodicidade'
                                ,'cenario'
                                ,'id_spe'
                                ,'cd_metrica'
                                ,'inflacao'
                                ,'tip_agg'
                                ,'valor')

df_gestao_previsto_reg_acum   = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_regional_acum".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
                        .select( 'periodo'
                                ,'id_periodo_ano_mes'
                                ,'id_periodo_ano'
                                ,'periodicidade'
                                ,'cenario'
                                ,'id_spe'
                                ,'cd_metrica'
                                ,'inflacao'
                                ,'tip_agg'
                                ,'valor')

df_gestao_previsto_bkr   = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_okr".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
                        .select( 'periodo'
                                ,'id_periodo_ano_mes'
                                ,'id_periodo_ano'
                                ,'periodicidade'
                                ,'cenario'
                                ,'id_spe'
                                ,'cd_metrica'
                                ,'inflacao'
                                ,'tip_agg'
                                ,'valor')

df_gestao_previsto_okr_acum   = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_okr_acum".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
                        .select( 'periodo'
                                ,'id_periodo_ano_mes'
                                ,'id_periodo_ano'
                                ,'periodicidade'
                                ,'cenario'
                                ,'id_spe'
                                ,'cd_metrica'
                                ,'inflacao'
                                ,'tip_agg'
                                ,'valor')

# COMMAND ----------

# DBTITLE 1,Faz leitura das tabela - SPE
sql = ("""
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'okr 100%' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,'' tip_agg
                ,a.valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real a
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe b
          on a.id_spe = b.id_spe and b.id_hierarquia in (3, 4)
          union all
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'share' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,'' tip_agg
                ,a.valor_share valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real a
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe b
          on a.id_spe = b.id_spe and b.id_hierarquia in (3, 4)
          where a.valor_share is not null
          union all
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'cvm' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,'' tip_agg
                ,a.valor_cvm valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real a
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe b
          on a.id_spe = b.id_spe and b.id_hierarquia in (3, 4)
          where a.valor_cvm is not null
        """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
df_gestao = spark.sql(sql)  


sql = ("""
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'okr 100%' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,'' tip_agg
                ,a.valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_acum a
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe b
          on a.id_spe = b.id_spe and b.id_hierarquia in (3, 4)
          union all
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'share' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,'' tip_agg
                ,a.valor_share valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_acum a
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe b
          on a.id_spe = b.id_spe and b.id_hierarquia in (3, 4)
          where a.valor_share is not null
          union all
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'cvm' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,'' tip_agg
                ,a.valor_cvm valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_acum a
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe b
          on a.id_spe = b.id_spe and b.id_hierarquia in (3, 4)
          where a.valor_cvm is not null
        """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
df_gestao_acum_spe = spark.sql(sql) 

# COMMAND ----------

# DBTITLE 1,Faz leitura das tabela - Previsto SPE
sql = ("""
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'okr 100%' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,'' tip_agg
                ,a.valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto a
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe b
          on a.id_spe = b.id_spe and b.id_hierarquia in (3, 4)
          union all
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'share' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,'' tip_agg
                ,a.valor_share valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto a
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe b
          on a.id_spe = b.id_spe and b.id_hierarquia in (3, 4)
          where a.valor_share is not null
          union all
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'cvm' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,'' tip_agg
                ,a.valor_cvm valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto a
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe b
          on a.id_spe = b.id_spe and b.id_hierarquia in (3, 4)
          where a.valor_cvm is not null
        """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
df_gestao_previsto = spark.sql(sql)  

sql = ("""
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'okr 100%' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,'' tip_agg
                ,a.valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_acum a
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe b
          on a.id_spe = b.id_spe and b.id_hierarquia in (3, 4)
          union all
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'share' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,'' tip_agg
                ,a.valor_share valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_acum a
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe b
          on a.id_spe = b.id_spe and b.id_hierarquia in (3, 4)
          where a.valor_share is not null
          union all
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'cvm' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,'' tip_agg
                ,a.valor_cvm valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_acum a
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe b
          on a.id_spe = b.id_spe and b.id_hierarquia in (3, 4)
          where a.valor_cvm is not null
        """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
df_gestao_previsto_acum_spe = spark.sql(sql)  

# COMMAND ----------

# DBTITLE 1,Faz leitura das tabela - REGIONAL
sql = ("""
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'okr 100%' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_regional a
          union all 
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'share' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor_share valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_regional a
          where a.valor_share is not null
          union all 
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'cvm' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor_cvm valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_regional a
          where a.valor_cvm is not null
      """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
df_gestao_reg = spark.sql(sql)  

sql = ("""
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'okr 100%' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_regional_acum a
          union all 
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'share' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor_share valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_regional_acum a
          where a.valor_share is not null
          union all 
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'cvm' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor_cvm valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_regional_acum a
          where a.valor_cvm is not null
      """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
df_gestao_reg_acum = spark.sql(sql) 

# COMMAND ----------

# DBTITLE 1,Faz leitura das tabela - REGIONAL PREVISTO
sql = ("""
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'okr 100%' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_regional a
          union all 
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'share' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor_share valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_regional a
          where a.valor_share is not null
          union all 
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'cvm' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor_cvm valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_regional a
          where a.valor_cvm is not null
      """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
df_gestao_previsto_reg = spark.sql(sql)  

sql = ("""
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'okr 100%' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_regional_acum a
          union all 
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'share' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor_share valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_regional_acum a
          where a.valor_share is not null
          union all 
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'cvm' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor_cvm valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_regional_acum a
          where a.valor_cvm is not null
      """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
df_gestao_previsto_reg_acum = spark.sql(sql) 

# COMMAND ----------

# DBTITLE 1,Faz leitura das tabela - okr
sql = ("""
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'okr 100%' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_okr a
          union all 
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'share' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor_share valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_okr a
          where a.valor_share is not null
          union all 
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'cvm' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor_cvm valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_okr a
          where a.valor_cvm is not null
      """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
df_gestao_okr = spark.sql(sql)  

sql = ("""
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'okr 100%' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_okr_acum a
          union all 
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'share' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor_share valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_okr_acum a
          where a.valor_share is not null
          union all 
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'cvm' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor_cvm valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_okr_acum a
          where a.valor_cvm is not null
      """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
df_gestao_okr_acum = spark.sql(sql) 

# COMMAND ----------

# DBTITLE 1,Faz leitura das tabela - Previsto
sql = ("""
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'okr 100%' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_okr a
          union all 
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'share' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor_share valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_okr a
          where a.valor_share is not null
          union all 
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'cvm' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor_cvm valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_okr a
          where a.valor_cvm is not null
      """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
df_gestao_previsto_okr = spark.sql(sql)  

sql = ("""
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'okr 100%' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_okr_acum a
          union all 
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'share' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor_share valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_okr_acum a
          where a.valor_share is not null
          union all 
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.cenario
                ,'cvm' as participacao
                ,a.periodicidade
                ,a.cd_metrica
                ,a.inflacao
                ,a.id_spe
                ,a.tip_agg
                ,a.valor_cvm valor
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_previsto_okr_acum a
          where a.valor_cvm is not null
      """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
df_gestao_previsto_okr_acum = spark.sql(sql) 

# COMMAND ----------

df_gestao               = df_gestao.union(df_gestao_previsto)
df_gestao_acum_spe      = df_gestao_acum_spe.union(df_gestao_previsto_acum_spe)
df_gestao_reg           = df_gestao_reg.union(df_gestao_okr).union(df_gestao_previsto_reg).union(df_gestao_previsto_okr)
df_gestao_reg_acum      = df_gestao_reg_acum.union(df_gestao_okr_acum).union(df_gestao_previsto_reg_acum).union(df_gestao_previsto_okr_acum)

# COMMAND ----------

# DBTITLE 1,REGIONAL
pivotDF_reg = df_gestao_reg.groupBy( 'periodo'
                            ,'id_periodo_ano_mes'
                            ,'id_periodo_ano'
                            ,'periodicidade'
                            ,'cenario'
                            ,'participacao'
                            ,'id_spe'
                            ,'tip_agg'                    
                            ,'cd_metrica'
                            ,'inflacao'
                            ,'valor')\
                   .sum('valor')\
                   .groupBy('periodo'
                            ,'id_periodo_ano_mes'
                            ,'id_periodo_ano'
                            ,'periodicidade'
                            ,'cenario'
                            ,'participacao'
                            ,'id_spe'
                            ,'tip_agg'
                            ,'cd_metrica'
                            ,'inflacao' )\
                   .pivot('cd_metrica')\
                   .sum('valor')

pivotDF_reg_acum = df_gestao_reg_acum.na.fill(0).groupBy( 'periodo'
                            ,'id_periodo_ano_mes'
                            ,'id_periodo_ano'
                            ,'periodicidade'
                            ,'cenario'
                            ,'participacao'                             
                            ,'id_spe'
                            ,'tip_agg'                    
                            ,'cd_metrica'
                            ,'inflacao'
                            ,'valor')\
                   .sum('valor')\
                   .groupBy('periodo'
                            ,'id_periodo_ano_mes'
                            ,'id_periodo_ano'
                            ,'periodicidade'
                            ,'cenario'
                            ,'participacao'
                            ,'id_spe'
                            ,'tip_agg'
                            ,'cd_metrica'
                            ,'inflacao')\
                   .pivot('cd_metrica')\
                   .sum('valor')

# COMMAND ----------

df_ft = df_gestao.union(df_gestao_acum_spe)\
                 .union(df_gestao_reg)\
                 .union(df_gestao_reg_acum)
df_ft.createOrReplaceTempView ('df_main')

# COMMAND ----------

# DBTITLE 1,Look up
sql = """
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,b.id_cenario
                ,c.id_periodicidade
                ,d.id_spe
                ,e.id_metrica
                ,h.id_consolidacao
                ,g.id_participacao
                ,i.id_inflacao
                ,sum(a.valor) valor
          from df_main a
          inner join dim_cenario b
          on a.cenario = b.nom_cenario
          inner join dim_periodicidade c
          on trim(a.periodicidade) = trim(c.nom_periodicidade)
          inner join dim_spe d
          on a.id_spe = d.id_spe 
          inner join dim_metricas e
          on a.cd_metrica = e.cd_metrica
          inner join dim_participacao g
          on a.participacao = g.participacao
          inner join dim_inflacao i
          on a.inflacao = i.nom_inflacao
          left join dim_consolidacao h
          on a.tip_agg = h.flg_acumulado
          where a.valor is not null 

          group by 
                 a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,b.id_cenario
                ,c.id_periodicidade
                ,d.id_spe
                ,e.id_metrica
                ,h.id_consolidacao
                ,g.id_participacao
                ,i.id_inflacao
        """
df_main = spark.sql(sql) 
df_main.createOrReplaceTempView ('df_main_fim')

# COMMAND ----------

# DBTITLE 1,Insere coluna data inclusão do registro
df_main = cria_insert_date(df_main)

# COMMAND ----------

# DBTITLE 1,Grava no storage a tabela Delta
cria_tabela_delta(df_main,tabela,path_trusted)

# COMMAND ----------

# DBTITLE 1,Criação do database/table no Databricks
createDatabase(database)
createDeltaTable(database, tabela, path_trusted)

# COMMAND ----------

logger.info('Ingestão de {0} finalizada com sucesso.'.format(tabela))
