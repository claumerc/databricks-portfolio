# Databricks notebook source
# MAGIC
# MAGIC
# MAGIC %md # 
# MAGIC <h5> Script: Refined Ingest </h5> <br>
# MAGIC <b>Autor:</b> Claudio Mercante <br>
# MAGIC <b>Descrição: </b> Criação da fato gestao de desempenho na camada refined <br>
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
tabela = 'fto_gestao_desempenho' 
path_trusted = "{lake}refined/pe/{tabela}".format(lake=lake,tabela=tabela)


logger.info('Iniciando a ingestão de {0}.'.format(tabela))

# COMMAND ----------

# DBTITLE 1,Faz leitura das tabelas dimensoes
df_main = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
               .select('id_spe','id_hierarquia','nom_spe','ativo','regional').filter("ativo = 'Sim'")

dim_cenario       = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_cenario".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE)))
dim_cenario.createOrReplaceTempView ('dim_cenario')

dim_periodicidade = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_periodicidade".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE)))
dim_periodicidade.createOrReplaceTempView ('dim_periodicidade')

dim_spe           = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_spe".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE)))
dim_spe.createOrReplaceTempView ('dim_spe')

dim_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE)))
dim_indicadores.createOrReplaceTempView ('dim_indicadores')

dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE)))
dim_guia_indicadores.createOrReplaceTempView ('dim_guia_indicadores')

dim_participacao     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_participacao".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE)))
dim_participacao.createOrReplaceTempView ('dim_participacao')

dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE)))
dim_guia_indicadores.createOrReplaceTempView ('dim_guia_indicadores')

dim_inflacao     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_inflacao".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE)))
dim_inflacao.createOrReplaceTempView ('dim_inflacao')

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

# DBTITLE 1,SPE
pivotDF_spe = df_gestao.groupBy( 'periodo'
                            ,'id_periodo_ano_mes'
                            ,'id_periodo_ano'
                            ,'periodicidade'
                            ,'cenario'
                            ,'participacao'    
                            ,'id_spe'
                            ,'inflacao'
                            ,'cd_metrica'
                            ,'valor')\
                   .sum('valor')\
                   .groupBy('periodo'
                            ,'id_periodo_ano_mes'
                            ,'id_periodo_ano'
                            ,'periodicidade'
                            ,'cenario'
                            ,'participacao'    
                            ,'id_spe'
                            ,'inflacao'
                            ,'cd_metrica')\
                   .pivot('cd_metrica')\
                   .sum('valor')

pivotDF_acum_spe = df_gestao_acum_spe.groupBy( 'periodo'
                            ,'id_periodo_ano_mes'
                            ,'id_periodo_ano'
                            ,'periodicidade'
                            ,'cenario'
                            ,'participacao'                  
                            ,'id_spe'
                            ,'inflacao'
                            ,'cd_metrica'
                            ,'valor')\
                   .sum('valor')\
                   .groupBy('periodo'
                            ,'id_periodo_ano_mes'
                            ,'id_periodo_ano'
                            ,'periodicidade'
                            ,'cenario'
                            ,'participacao'
                            ,'id_spe'
                            ,'inflacao'
                            ,'cd_metrica')\
                   .pivot('cd_metrica')\
                   .sum('valor')

# COMMAND ----------

# DBTITLE 1,Regional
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
                            ,'inflacao')\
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

# MAGIC %run ./kpi/functions_kpi_01_OpexGAporEco_Ativa

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_02_PessoalporHCdeOpexGA

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_03_EATporHCdeOpexGA

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_04_EnergiaporVol_Prod_Trat

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_05_IPT 

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_06_DEC_Agua

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_07_FEC_Agua

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_08_IAA

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_09_IEC

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_10_IET

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_11_VPL

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_12_Capex_TotalporEAT_Adicionada

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_13_IORC

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_14_DEC_Esgoto

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_15_FEC_Esgoto

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_16_ISC

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_17_IDP

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_18_ReclamacoesporEA_T

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_19_Taxa_Inad

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_20_Tarifa_Media

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_21_VolumeporEconomia_Faturada_T

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_22_QTA

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_23_QTE

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_24_HRI

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_25_TFT

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_26_TG

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_27_LicenAmb

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_28_EBITDA

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_29_EBITDA_Margem

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_30_RLO

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_36_FCA

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_37_Divida_Duracao

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_38_Divida_Custo

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_39_Unrestricted_Cash

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_40_Caixa_HoldingporCaixa_Total

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_41_Alavancagem

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_31_Reajustes_Reequilíbrios_T

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_32_FFO

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_34_ROE

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_33_AFFO

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_35_LucroLiquido

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_42_MarketShare

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_43_TurnoverTotal

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_44_TaxaRotatividade

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_46_Mulheres

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_47_MulheresLideranca

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_48_NegrosLideranca

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_49_Aproveitamento

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_50_Clima

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_45_KeyPeople

# COMMAND ----------

# MAGIC %run ./kpi/functions_kpi_51_Treinamento

# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,KPI's
#01 - Opex + G&A por Economia Ativa
df_OpexGAporEco_Ativa_main = OpexGAporEco_Ativa(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#02-Gasto Médio por Funcionário (Opex e G&A)
df_PessoalporHCdeOpexGA_main = PessoalporHCdeOpexGA(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#03 - Economias Ativas por Funcionário (Opex e G&A)
df_EATporHCdeOpexGA_main = EATporHCdeOpexGA(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#04 - Custo de Energia por Volume (Água Prod. + Esgoto Tratado)
df_EnergiaporVol_Prod_Trat_main = EnergiaporVol_Prod_Trat(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#05	- Índice de Perdas na Distribuição
df_IPD_main = IPD(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#06 - Continuidade do abast. de água (DEC água)
df_DEC_Agua_main = DEC_Agua(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#07-Paralisações e interrupções por mil econ (FEC água)
df_FEC_Agua_main = FEC_Agua(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#08-Índice de Atendimento Urbano de Água
df_IAA_main=IAA(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#09-Índice de Atendimento Urbano de Esgoto (coleta)
df_IEC_main=IEC(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#10-Índice de Atendimento Urbano de Esgoto (tratamento)
df_IET_main=IET(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#11-VPL dos TOP 25 Capex
df_VPL_main=VPL(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#12-CAPEX Total por Economia ativa adicionada (A + E)
df_Capex_TotalporEAT_Adicionada_main = Capex_TotalporEAT_Adicionada(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#13-IORC - Índice de Obstrução de Rede Coletora
df_IORC_main = IORC(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#14-Duração média dos extravasamentos (DEC esgoto)
df_DEC_Esgoto_main = DEC_Esgoto(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#15-FEC_Esgoto
df_FEC_Esgoto_main = FEC_Esgoto(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#16-ISC
df_ISC_main = ISC(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#17-Índice de Demandas Executadas no Prazo
df_IDP_main = IDP(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#18-Reclamações Totais por Economia Ativa
df_ReclamacoesporEA_T_main = ReclamacoesporEA_T(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#19-Taxa de Inadimplência
df_Taxa_Inad_main = Taxa_Inad(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#20-Tarifa Média
df_Tarifa_Media_main = Tarifa_Media(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#21-Volume Faturado por Economia Faturada
df_VolumeporEconomia_Faturada_T_main = VolumeporEconomia_Faturada_T(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#22-Qualidade Total - Água
df_QTA_main = QTA(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#23-Qualidade Total - Esgoto
df_QTE_main = QTE(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#24-HRI - Com e Sem Contato - Sem Público
df_HRI_main = HRI(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#25-Taxa de Frequência Total
df_TFT_main = TFT(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#26-TG
df_DiasPerd_main = TG(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#27-Índice de Regularização okr
df_LicenAmb_main = LicenAmb(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#28-EBTDA
df_EBITDA_main = EBITDA(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#29-EBTDA Margem
df_EBITDA_Margem_main = EBITDA_Margem(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#30-ROL
df_RLO_main = RLO(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#36-Fluxo Mútuos
#df_FCA_main = FCA(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#37	Vencimento Médio da Dívida
df_Divida_Duracao_main = Divida_Duracao(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#38	Custo Médio da Dívida
df_Divida_Custo_main = Divida_Custo(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#39	Saldo de Caixa Livre Consolidado
df_Unrestricted_Cash_main = Unrestricted_Cash(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#40	Caixa na Holding p/ Caixa Consolidado
df_Caixa_HoldingporCaixa_Total_main = Caixa_HoldingporCaixa_Total(pivotDF_reg,pivotDF_reg_acum)
#41	Alavancagem (Dívida Líquida / EBITDA)
df_Alavancagem_main = Alavancagem(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#31	Reajustes e Reequilíbrios
df_Reajustes_Reequilíbrios_T_main = Reajustes_Reequilíbrios_T(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#32	FFO
df_FFO_main = FFO(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#34	ROE
df_ROE_main = ROE(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#33	AFFO
df_AFFO_main = AFFO(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#35 Lucro Liquido
df_LucroLiquido_main = LucroLiquido(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#42	Market share
df_MarketShare_main = MarketShare(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#43	Turnover Rotal
df_TurnoverTotal_main = TurnoverTotal(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#44	Taxa Rotatividade
df_TaxaRotatividade_main = TaxaRotatividade(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#45	Key People
df_KeyPeople_main = KeyPeople(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#46
df_Mulheres_main = Mulheres(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#47
df_MulheresLideranca_main = MulheresLideranca(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#48
df_NegrosLideranca_main = NegrosLideranca(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#49
df_Aproveitamento_main = Aproveitamento(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#50
df_Clima_main = Clima(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)
#51
df_Treinamento_main = Treinamento(pivotDF_spe,pivotDF_acum_spe,pivotDF_reg,pivotDF_reg_acum)

# COMMAND ----------

df_ft = df_OpexGAporEco_Ativa_main.union(df_PessoalporHCdeOpexGA_main)\
                                  .union(df_EATporHCdeOpexGA_main)\
                                  .union(df_EnergiaporVol_Prod_Trat_main)\
                                  .union(df_IPD_main)\
                                  .union(df_FEC_Agua_main)\
                                  .union(df_IAA_main)\
          .union(df_IEC_main)\
                                  .union(df_IET_main)\
                                  .union(df_VPL_main)\
                                  .union(df_IORC_main)\
                                  .union(df_Capex_TotalporEAT_Adicionada_main)\
                                  .union(df_DEC_Esgoto_main)\
                                  .union(df_FEC_Esgoto_main)\
                                  .union(df_ISC_main)\
                                  .union(df_IDP_main)\
                                  .union(df_ReclamacoesporEA_T_main)\
                                  .union(df_Taxa_Inad_main)\
                                  .union(df_Tarifa_Media_main)\
                                  .union(df_VolumeporEconomia_Faturada_T_main)\
                                  .union(df_QTA_main)\
                                  .union(df_QTE_main)\
                                  .union(df_HRI_main)\
                                  .union(df_TFT_main)\
                                  .union(df_DiasPerd_main)\
                                  .union(df_LicenAmb_main)\
                                  .union(df_EBITDA_main)\
                                  .union(df_EBITDA_Margem_main)\
                                  .union(df_RLO_main)\
                                  .union(df_Divida_Duracao_main)\
                                  .union(df_Unrestricted_Cash_main)\
                                  .union(df_Divida_Duracao_main)\
                                  .union(df_Divida_Custo_main)\
                                  .union(df_Alavancagem_main)\
                                  .union(df_Reajustes_Reequilíbrios_T_main)\
                                  .union(df_FFO_main)\
                                  .union(df_LucroLiquido_main)\
                                  .union(df_AFFO_main)\
                                  .union(df_Caixa_HoldingporCaixa_Total_main)\
                                  .union(df_TurnoverTotal_main)\
                                  .union(df_TaxaRotatividade_main)\
                                  .union(df_KeyPeople_main)\
                                  .union(df_Mulheres_main)\
                                  .union(df_MulheresLideranca_main)\
                                  .union(df_Aproveitamento_main)\
                                  .union(df_NegrosLideranca_main)\
                                  .union(df_ROE_main)\
                                  .union(df_Treinamento_main)\
                                  .union(df_DEC_Agua_main)\
                                  .union(df_MarketShare_main)\
                                  .union(df_Clima_main)\
 
#.union(df_FCA_main)\
#
df_ft.createOrReplaceTempView ('df_main')

# COMMAND ----------

# DBTITLE 1,Look up
sql = """
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,b.id_cenario
                ,e.id_participacao
                ,c.id_periodicidade
                ,a.id_indicador
                ,d.id_spe
                ,g.id_inflacao
                ,case when b.id_cenario=1 then a.valor*f.fator_multiplic 
                      else a.valor*f.fator_multiplic_bgt
                 end valor
          from df_main a
          inner join dim_cenario b
          on a.cenario = b.nom_cenario
          inner join dim_periodicidade c
          on trim(a.periodicidade) = trim(c.nom_periodicidade)
          inner join dim_spe d
          on cast(a.id_spe as int) = d.id_spe 
          inner join dim_participacao e
          on a.participacao = e.participacao
          inner join dim_guia_indicadores f
          on a.id_indicador = f.id_indicador
          inner join dim_inflacao g
          on a.inflacao = g.nom_inflacao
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
