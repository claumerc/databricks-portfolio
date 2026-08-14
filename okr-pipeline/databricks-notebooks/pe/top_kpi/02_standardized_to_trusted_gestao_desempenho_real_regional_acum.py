# Databricks notebook source
# MAGIC %md # 
# MAGIC <h5> Script: Trusted Ingest </h5> <br>
# MAGIC <b>Autor:</b> Claudio Mercante <br>
# MAGIC <b>Descrição: </b> Criação da estrutura da "Gestao de Desempenho Realizado Regional, Acumulado na camada trusted <br>
# MAGIC <b>Histórico:</b> <br>
# MAGIC 22.07.2022 - Criação do Script <br>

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

# MAGIC %run ./utils/functions_real_hierarquia_acum_periodo

# COMMAND ----------

dbutils.widgets.text("ano", "")
param_ano = dbutils.widgets.get("ano")

# COMMAND ----------

# DBTITLE 1,Definição das variaveis
logger = spark._jvm.org.apache.log4j.LogManager.getLogger(('Ingest___TOP_KPI_TRUSTED_DATABASE___gestao_desempenho_previsto_regional_acum'.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
lake = spark.conf.get("spark.okr.datalake.default")

database = ('__TOP_KPI_TRUSTED_DATABASE__'.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
tabela = 'gestao_desempenho_real_regional_acum' 
path_trusted = "{lake}trusted/pe/{tabela}".format(lake=lake,tabela=tabela)

logger.info('Iniciando a ingestão de {0}.'.format(tabela))

# COMMAND ----------

# DBTITLE 1,Grava registros acumulados do Realizado da Pivot
main_schema = StructType([
                              StructField("periodo", StringType(), True),
                              StructField("id_periodo_ano_mes", IntegerType(), True),
                              StructField("id_periodo_ano", IntegerType(), True),
                              StructField("periodicidade", StringType(), False),
                              StructField("cenario", StringType(), True),
                              StructField("id_spe", StringType(), True),  
                              StructField("spe", StringType(), True),
                              StructField("tip_agg", StringType(), False),
                              StructField("businesskey_metric", StringType(), True),
                              StructField("cd_metrica", StringType(), True),
                              StructField("origem", StringType(), True),
                              StructField("inflacao", StringType(), True),
                              StructField("valor", DoubleType(), True),
                              StructField("valor_share", DoubleType(), True),
                              StructField("valor_cvm", DoubleType(), True)
                      ])  

emp_RDD = spark.sparkContext.emptyRDD()
df_main = spark.createDataFrame(data=emp_RDD,schema =main_schema)

# COMMAND ----------

sql = (("""
          select distinct
                a.cd_metrica
               ,a.id_periodo_ano
               ,b.flg_acum_per
               ,b.flg_acum_hierarquia
               ,case when flg_acumulado = '-'  then 'flg_all'
                     else b.flg_acumulado 
                end agg
               ,case when flg_acumulado = 'flg_all'            then 'id_hierarquia in (3,4) and ativo="Sim"' 
                     when flg_acumulado = 'flg_concessaoplena' then 'id_hierarquia in (3,4) and flg_concessaoplena = "sim"' 
                     when flg_acumulado = 'flg_agua'           then 'id_hierarquia in (3,4) and flg_agua = "sim"'
                     when flg_acumulado = 'flg_except_0'       then 'id_hierarquia in (3,4) and flg_except_0 = "sim"'
                     when flg_acumulado = 'flg_except_1'       then 'id_hierarquia in (3,4) and flg_except_1 = "sim"' 
                     when flg_acumulado = 'flg_except_2'       then 'id_hierarquia in (3,4) and flg_except_2 = "sim"' 
                     when flg_acumulado = 'flg_except_3'       then 'id_hierarquia in (3,4) and flg_except_3 = "sim"' 
                     when flg_acumulado = 'flg_except_4'       then 'id_hierarquia in (3,4) and flg_except_4 = "sim"' 
                     when flg_acumulado = 'flg_except_5'       then 'id_hierarquia in (3,4) and flg_except_5 = "sim"' 
                     else 'id_hierarquia in (3,4) and ativo="Sim"'
                end condicao
               ,'2' hierarquia 
               ,id_actual
               ,a.origem
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real a
          inner join (select distinct b.cd_metrica, a.flg_acum_per, a.flg_acum_hierarquia , c.flg_acumulado, lower(a.id_actual) id_actual
                      from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
                      inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
                      on a.id_metrica = b.id_metrica
                      inner join __TOP_KPI_TRUSTED_DATABASE__.guia_indicadores c
                      on a.id_indicador = c.id_indicador
                      where id_actual = 'pivot'  ) b
          on a.cd_metrica = b.cd_metrica
          inner join (select max(date_format( periodo , 'yyyy' )) id_periodo_ano
                      from __TOP_KPI_STD_DATABASE__.pivot
                      where flag = 'Historico.csv'
                       ) c
          on a.id_periodo_ano > c.id_periodo_ano 
          where a.id_periodo_ano = {p_ano}
          union all
          select distinct
                a.cd_metrica
               ,a.id_periodo_ano
               ,b.flg_acum_per
               ,b.flg_acum_hierarquia
               ,case when flg_acumulado = '-'  then 'flg_all'
                     else b.flg_acumulado 
                end agg
               ,case when flg_acumulado = 'flg_all'            then 'id_hierarquia in (3,4) and ativo="Sim"' 
                     when flg_acumulado = 'flg_concessaoplena' then 'id_hierarquia in (3,4) and flg_concessaoplena = "sim"' 
                     when flg_acumulado = 'flg_agua'           then 'id_hierarquia in (3,4) and flg_agua = "sim"'
                     when flg_acumulado = 'flg_except_0'       then 'id_hierarquia in (3,4) and flg_except_0 = "sim"'
                     when flg_acumulado = 'flg_except_1'       then 'id_hierarquia in (3,4) and flg_except_1 = "sim"' 
                     when flg_acumulado = 'flg_except_2'       then 'id_hierarquia in (3,4) and flg_except_2 = "sim"' 
                     when flg_acumulado = 'flg_except_3'       then 'id_hierarquia in (3,4) and flg_except_3 = "sim"' 
                     when flg_acumulado = 'flg_except_4'       then 'id_hierarquia in (3,4) and flg_except_4 = "sim"' 
                     when flg_acumulado = 'flg_except_5'       then 'id_hierarquia in (3,4) and flg_except_5 = "sim"' 
                     else 'id_hierarquia in (3,4) and ativo="Sim"'
                end condicao
               ,'2' hierarquia 
               ,id_actual
               ,a.origem
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real a
          inner join (select distinct b.cd_metrica, a.flg_acum_per, a.flg_acum_hierarquia , c.flg_acumulado, lower(a.id_actual) id_actual
                      from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
                      inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
                      on a.id_metrica = b.id_metrica
                      inner join __TOP_KPI_TRUSTED_DATABASE__.guia_indicadores c
                      on a.id_indicador = c.id_indicador 
                      where id_actual <> 'pivot' ) b
          on a.cd_metrica = b.cd_metrica
          where a.id_periodo_ano = {p_ano}
                  """.replace('__TOP_KPI_STD_DATABASE__', STD_DATABASE)).replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_ano = param_ano)
df_acum = spark.sql(sql)

# COMMAND ----------

# DBTITLE 1,Metricas com flg_acum_per= S , para a REGIONAL, ORIGEM PIVOT
df_acum_pivot_reg = df_acum.filter("id_actual = 'pivot' and flg_acum_hierarquia='S'")
for i in df_acum_pivot_reg.collect():
        df = acum_summarize_pivot_hierarquia(i["agg"], 
                                             i["condicao"] ,
                                             i["cd_metrica"], 
                                             i["id_periodo_ano"],
                                             i["hierarquia"])
        df_main = df_main.union(df)       

# COMMAND ----------

# DBTITLE 1,Metricas com flg_acum_per= M , para a REGIONAL, ORIGEM PIVOT
df_acum_pivot_reg = df_acum.filter("id_actual = 'pivot' and flg_acum_hierarquia='M'")
for i in df_acum_pivot_reg.collect():
        df = acum_average_pivot_hierarquia(i["agg"], 
                                          i["condicao"] ,
                                          i["cd_metrica"], 
                                          i["id_periodo_ano"],
                                          i["hierarquia"])
        df_main = df_main.union(df)

# COMMAND ----------

# DBTITLE 1,Metricas com flg_acum_per= S , para a REGIONAL
df_acum_sum_reg = df_acum.filter("id_actual <> 'pivot' and flg_acum_hierarquia='S'")
for i in df_acum_sum_reg.collect():
        df = acum_summarize_hierarquia(i["agg"], 
                                          i["condicao"] ,
                                          i["cd_metrica"], 
                                          i["id_periodo_ano"],
                                          i["hierarquia"])
        df_main = df_main.union(df)

# COMMAND ----------

# DBTITLE 1,Metricas com flg_acum_per= M , para a REGIONAL
df_acum_sum_reg = df_acum.filter("id_actual <> 'pivot' and flg_acum_hierarquia='M'")
for i in df_acum_sum_reg.collect():
        df = acum_average_hierarquia(i["agg"], 
                                          i["condicao"] ,
                                          i["cd_metrica"], 
                                          i["id_periodo_ano"],
                                          i["hierarquia"])
        df_main = df_main.union(df)

# COMMAND ----------

# DBTITLE 1,Metricas com flg_acum_per= P , para a REGIONAL
df_acum_sum_reg = df_acum.filter("id_actual <> 'pivot' and flg_acum_hierarquia='P'")
for i in df_acum_sum_reg.collect():
        df = acum_last_hierarquia(i["agg"], 
                                          i["condicao"] ,
                                          i["cd_metrica"], 
                                          i["id_periodo_ano"],
                                          i["hierarquia"])
        df_main = df_main.union(df)

# COMMAND ----------

# DBTITLE 1,Metricas com flg_acum_hierarquia= P , para a REGIONAL, ORIGEM PIVOT
sql = (("""
          select distinct
                a.cd_metrica
               ,a.id_periodo_ano
               ,b.flg_acum_per
               ,b.flg_acum_hierarquia
               ,case when flg_acumulado = '-'  then 'flg_all'
                     else b.flg_acumulado 
                end agg
               ,'id_hierarquia in (2)' condicao
               ,'2' hierarquia 
               ,id_actual
               ,a.origem
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real a
          inner join (select distinct b.cd_metrica, a.flg_acum_per, a.flg_acum_hierarquia , c.flg_acumulado, lower(a.id_actual) id_actual
                      from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
                      inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
                      on a.id_metrica = b.id_metrica
                      inner join __TOP_KPI_TRUSTED_DATABASE__.guia_indicadores c
                      on a.id_indicador = c.id_indicador  
                      where  flg_acum_hierarquia in ('P') and id_actual = 'pivot' ) b
          on a.cd_metrica = b.cd_metrica
          inner join (select max(date_format( periodo , 'yyyy' )) id_periodo_ano
                      from __TOP_KPI_STD_DATABASE__.pivot
                      where flag = 'Historico.csv'
                       ) c
          on a.id_periodo_ano > c.id_periodo_ano 
          where a.id_periodo_ano = {p_ano}
                  """.replace('__TOP_KPI_STD_DATABASE__', STD_DATABASE)).replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_ano = param_ano)
df_acum = spark.sql(sql)

# COMMAND ----------

# DBTITLE 1,Metricas com flg_acum_hierarquia= P , para a REGIONAL, ORIGEM PIVOT
df_acum_pivot_reg = df_acum.filter("id_actual = 'pivot' and flg_acum_hierarquia='P'")
for i in df_acum_pivot_reg.collect():
        df = acum_last_pivot_hierarquia(i["agg"], 
                                          i["condicao"] ,
                                          i["cd_metrica"], 
                                          i["id_periodo_ano"],
                                          i["hierarquia"])
        df_main = df_main.union(df)

# COMMAND ----------

# DBTITLE 1,Quando ano for historico, chama processo particular de carga para a pivot.
sql = (("""
          select  distinct  b.cd_metrica
                 ,date_format( a.periodo , 'yyyy' ) id_periodo_ano
                 ,b.flg_acum_per
                 ,b.flg_acum_hierarquia
                 ,case when flg_acumulado = '-'  then 'flg_all'
                       else b.flg_acumulado 
                  end agg 
                 ,'id_hierarquia in (2)' condicao
                 ,'2' hierarquia 
          from __TOP_KPI_STD_DATABASE__.pivot a
          inner join (select distinct  b.id_pivot as businesskey_metric, b.cd_metrica, a.flg_acum_per, a.flg_acum_hierarquia , c.flg_acumulado, lower(a.id_actual) id_actual 
                      from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
                      inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
                      on a.id_metrica = b.id_metrica
                      inner join __TOP_KPI_TRUSTED_DATABASE__.guia_indicadores c
                      on a.id_indicador = c.id_indicador
                      where id_actual = 'pivot' 
                      ) b
          on a.businesskey_metric = b.businesskey_metric and a.flag = 'Historico.csv'  
          where date_format( a.periodo , 'yyyy' ) =  {p_ano}
                  """.replace('__TOP_KPI_STD_DATABASE__', STD_DATABASE)).replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_ano = param_ano)
df_acum = spark.sql(sql)

# COMMAND ----------

df_acum_last = df_acum
for i in df_acum_last.collect():
    # display
    df = acum_pivot_historico(i["agg"], 
                                          i["condicao"] ,
                                          i["cd_metrica"], 
                                          i["id_periodo_ano"],
                                          i["hierarquia"])
    df_main = df_main.union(df)

# COMMAND ----------

df_main = cria_insert_date(df_main)
cria_tabela_delta_particionada(df_main,tabela,path_trusted,['id_periodo_ano'],'id_periodo_ano',param_ano)

# COMMAND ----------

createDatabase(database)
createDeltaTable(database, tabela, path_trusted)

# COMMAND ----------

logger.info('Ingestão de {0} finalizada com sucesso.'.format(tabela))
