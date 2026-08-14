# Databricks notebook source
# MAGIC %md # 
# MAGIC <h5> Script: Trusted Ingest </h5> <br>
# MAGIC <b>Autor:</b> Claudio Mercante <br>
# MAGIC <b>Descrição: </b> Criação da estrutura da "Gestao de Desempenho Realizado Acumulado SPE na camada trusted <br>
# MAGIC <b>Histórico:</b> <br>
# MAGIC 22.07.2022 - Criação do Script <br>
# MAGIC 05.06.2023 - Adicionando regras para calculo da inflacao <br>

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

# MAGIC %run ./utils/functions_real_acum_periodo

# COMMAND ----------

dbutils.widgets.text("ano", "")
param_ano = dbutils.widgets.get("ano")

# COMMAND ----------

# DBTITLE 1,Definição das variaveis
logger = spark._jvm.org.apache.log4j.LogManager.getLogger('Ingest_gestao_desempenho_real_acum')
lake = spark.conf.get("spark.okr.datalake.default")

database = ('__TOP_KPI_TRUSTED_DATABASE__'.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
tabela = 'gestao_desempenho_real_acum' 
path_trusted = "{lake}trusted/pe/{tabela}".format(lake=lake,tabela=tabela)

logger.info('Iniciando a ingestão de {0}.'.format(tabela))

# COMMAND ----------

# DBTITLE 1,Pega acumulado SPE da Pivot.
#df_main  = acum_pivot(param_ano)
main_schema = StructType([
                              StructField("periodo", DateType(), True),
                              StructField("id_periodo_ano_mes", IntegerType(), True),
                              StructField("id_periodo_ano", IntegerType(), True),
                              StructField("periodicidade", StringType(), False),
                              StructField("cenario", StringType(), True),
                              StructField("id_spe", StringType(), True),  
                              StructField("spe", StringType(), True),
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

# DBTITLE 1,Data Frame com Metrica, SPE e tipo acumulador
# Para historico existe outro processo de ingestao, por isso esse primeiro SELECT
sql = (("""
          select distinct
                b.cd_metrica
               ,date_format( a.periodo , 'yyyy' ) id_periodo_ano
               ,b.flg_acum_per
               ,'pivot' origem
          from __TOP_KPI_STD_DATABASE__.pivot a
          inner join (select distinct b.id_pivot as businesskey_metric, b.cd_metrica, a.flg_acum_per 
                      from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
                      inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
                      on a.id_metrica = b.id_metrica
                      where  flg_acum_per in ('S','M') and id_actual = 'pivot' 
                      ) b
          on a.businesskey_metric = b.businesskey_metric and a.flag <> 'Historico.csv'  
          where date_format( a.periodo , 'yyyy' ) =  {p_ano}
          union all
          select distinct
                a.cd_metrica
               ,a.id_periodo_ano
               ,b.flg_acum_per
               ,a.origem
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real a
          inner join (select distinct b.cd_metrica, a.flg_acum_per 
                      from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
                      inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
                      on a.id_metrica = b.id_metrica
                      where  flg_acum_per in ('S','M') and id_actual <> 'pivot'
                      ) b
          on a.cd_metrica = b.cd_metrica   
          where id_periodo_ano = {p_ano}
          union all
          select distinct
                a.cd_metrica
               ,a.id_periodo_ano
               ,b.flg_acum_per
               ,a.origem
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real a
          inner join (select distinct b.cd_metrica, a.flg_acum_per 
                      from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
                      inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
                      on a.id_metrica = b.id_metrica
                      where  flg_acum_per in ('P') and id_actual <> 'pivot' 
                      ) b
          on a.cd_metrica = b.cd_metrica   
          where id_periodo_ano = {p_ano}
                  """.replace('__TOP_KPI_STD_DATABASE__', STD_DATABASE)).replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_ano = param_ano)
df_acum = spark.sql(sql)

# COMMAND ----------

# DBTITLE 1,Metricas com flg_acum = S , Soma
#flg_all
df_acum_sum = df_acum.filter("flg_acum_per = 'S'")
for i in df_acum_sum.collect():
    # display
    df = acum_summarize( i["cd_metrica"], i["id_periodo_ano"] )
    df_main = df_main.union(df)

# COMMAND ----------

# DBTITLE 1,Metricas com flg_acum = M , Média
df_acum_avg = df_acum.filter("flg_acum_per = 'M'")
for i in df_acum_avg.collect():
    # display
    df = acum_average( i["cd_metrica"], i["id_periodo_ano"] )
    df_main = df_main.union(df)

# COMMAND ----------

df_acum_last = df_acum.filter("flg_acum_per = 'P'")
for i in df_acum_last.collect():
    # display
    df = acum_last( i["cd_metrica"], i["id_periodo_ano"] )
    df_main = df_main.union(df)

# COMMAND ----------

# DBTITLE 1,Data Frame com Metrica, SPE e tipo acumulador LTM
sql = ("""
          select distinct
                a.cd_metrica
               ,a.periodo 
               ,a.id_periodo_ano
               ,cast(date_format(add_months(to_date(concat(cast(a.id_periodo_ano_mes as string),"01"),"yyyyMMdd"), -11),'yyyyMM') as int) id_periodo_ano_mes_in
               ,a.id_periodo_ano_mes id_periodo_ano_mes_fn
               ,b.flg_acum_per
               ,a.origem
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real a
          inner join (select distinct b.cd_metrica, a.flg_acum_per 
                      from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
                      inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
                      on a.id_metrica = b.id_metrica
                      where flg_acum_per ='LTM' ) b
          on a.cd_metrica = b.cd_metrica   
          where id_periodo_ano = {p_ano}
          order by 1,2,4
                  """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_ano = param_ano)
df_acum = spark.sql(sql)

# COMMAND ----------

#flg_all
df_acum_sum = df_acum.filter("flg_acum_per = 'LTM'")
for i in df_acum_sum.collect():
    # display
    df = acum_summarize_ltm( i["cd_metrica"], i["id_periodo_ano"] , i["id_periodo_ano_mes_in"], i["id_periodo_ano_mes_fn"] )
    df_main = df_main.union(df)

# COMMAND ----------

# DBTITLE 1,Data Frame com Metrica, SPE e tipo acumulador MTM
sql = ("""
          select distinct
                a.cd_metrica
               ,a.periodo 
               ,a.id_periodo_ano
               ,cast(date_format(add_months(to_date(concat(cast(a.id_periodo_ano_mes as string),"01"),"yyyyMMdd"), -11),'yyyyMM') as int) id_periodo_ano_mes_in
               ,a.id_periodo_ano_mes id_periodo_ano_mes_fn
               ,b.flg_acum_per
               ,a.origem
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real a
          inner join (select distinct b.cd_metrica, a.flg_acum_per 
                      from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
                      inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
                      on a.id_metrica = b.id_metrica
                      where  flg_acum_per ='MTM' ) b
          on a.cd_metrica = b.cd_metrica   
          where id_periodo_ano = {p_ano}
          order by 1,2,4
                  """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_ano = param_ano)
df_acum = spark.sql(sql)

# COMMAND ----------

#flg_all
df_acum_sum = df_acum.filter("flg_acum_per = 'MTM'")
for i in df_acum_sum.collect():
    # display
    df = acum_summarize_mtm( i["cd_metrica"], i["id_periodo_ano"] , i["id_periodo_ano_mes_in"], i["id_periodo_ano_mes_fn"] )
    df_main = df_main.union(df)

# COMMAND ----------

# DBTITLE 1,Origem Pivot e tipo acumulador = P, eliminando desta rotina de carga dados historicos que serão ingeridos por outro processo
sql = (("""
          select distinct
                b.cd_metrica
               ,date_format( a.periodo , 'yyyy' ) id_periodo_ano
               ,b.flg_acum_per
               ,'pivot' origem
          from __TOP_KPI_STD_DATABASE__.pivot a
          inner join (select distinct b.id_pivot as businesskey_metric, b.cd_metrica, a.flg_acum_per 
                      from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
                      inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
                      on a.id_metrica = b.id_metrica
                      where  flg_acum_per in ('P') and id_actual = 'pivot' 
                      ) b
          on a.businesskey_metric = b.businesskey_metric and a.flag <> 'Historico.csv'  
          where date_format( a.periodo , 'yyyy' ) =  {p_ano}
                  """.replace('__TOP_KPI_STD_DATABASE__', STD_DATABASE)).replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_ano = param_ano)
df_acum = spark.sql(sql)

# COMMAND ----------

df_acum_last = df_acum.filter("flg_acum_per = 'P'")
for i in df_acum_last.collect():
    # display
    df = acum_pivot_last( i["cd_metrica"], i["id_periodo_ano"] )
    df_main = df_main.union(df)

# COMMAND ----------

# DBTITLE 1,Quando ano for historico, chama processo particular de carga para a pivot.
sql = (("""
          select distinct
                b.cd_metrica
               ,date_format( a.periodo , 'yyyy' ) id_periodo_ano
               ,b.flg_acum_per
               ,'pivot' origem
          from __TOP_KPI_STD_DATABASE__.pivot a
          inner join (select distinct b.id_pivot as businesskey_metric, b.cd_metrica, a.flg_acum_per 
                      from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
                      inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
                      on a.id_metrica = b.id_metrica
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
    df = acum_pivot_historico( i["cd_metrica"], i["id_periodo_ano"] )
    df_main = df_main.union(df)    

# COMMAND ----------

df_main = cria_insert_date(df_main)
df_main = df_main.withColumn( 'agregacao' , lit('spe'))
df_main = df_main.select(
                           'periodo'
                          ,'id_periodo_ano_mes'
                          ,'id_periodo_ano'
                          ,'periodicidade'
                          ,'cenario'
                          ,'id_spe'
                          ,'spe'
                          ,'businesskey_metric'
                          ,'cd_metrica'
                          ,'origem'
                          ,'agregacao'
                          ,'inflacao'
                          ,'valor'
                          ,'valor_share'
                          ,'valor_cvm'
                          ,'insert_date' )

# COMMAND ----------

cria_tabela_delta_particionada(df_main,tabela,path_trusted,['id_periodo_ano'],'id_periodo_ano',param_ano)
createDatabase(database)
createDeltaTable(database, tabela, path_trusted)

# COMMAND ----------

logger.info('Ingestão de {0} finalizada com sucesso.'.format(tabela))
