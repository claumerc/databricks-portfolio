# Databricks notebook source
import sys
import logging
from pyspark.sql.window import Window
from pyspark.sql.types import LongType
from pyspark.sql.functions import *
from datetime import date, datetime
import re
spark.catalog.clearCache()

# COMMAND ----------

def ingest_apex(ano):
  
  sql = ("""
            select distinct a.id_metrica, b.cd_metrica, a.id_apex as businesskey_metric, produto
            from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
            inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
            on a.id_metrica = b.id_metrica
            where id_apex is not null and id_previsto = 'apex'
          """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
  df_metricas_indicador = spark.sql(sql)
  df_metricas_indicador.createOrReplaceTempView ('df_kpi')  
  

  df_spe  = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))).select('id_spe','spe_apex','produto',col('nom_spe').alias('spe')).filter("id_hierarquia in (3,4) ")
  df_spe.createOrReplaceTempView ('df_spe')

  df_apex = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.apex_acompanhamento_status".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
                 .select( col('periodo')
                         ,col('id').alias('businesskey_metric')
                         ,col('cenario').alias('id_cenario')
                         ,col('unidade').alias('spe_apex')
                         ,col('valor')
                         ,col('data_execucao'))\
                .filter('id_cenario = 1')
  df_apex = df_apex.withColumn( 'id_periodo_ano_mes' , date_format( df_apex.periodo , 'yyyyMM' ).cast('int') )
  df_apex = df_apex.withColumn( 'id_periodo_ano' , date_format( df_apex.periodo , 'yyyy' ).cast('int') )
  df_apex = df_apex.withColumn( 'periodicidade' , lit('Mes') )
  df_apex.createOrReplaceTempView ('df_apex')
  
  df_kpi_exception = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.kpi_exception".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
  df_kpi_exception.createOrReplaceTempView ('df_kpi_exception') 
  
  sql_expect = """
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,'Mês' periodicidade
                ,c.id_spe
                ,c.spe
                ,a.businesskey_metric
                ,b.cd_metrica
                ,a.id_cenario
                ,case when a.id_cenario = 1 then 'Previsto'
                      when a.id_cenario = 2 then 'Realizado'
                 end cenario     
                ,'apex' origem
                ,case when c.produto = 'ÁGUA E ESGOTO' then SUM(a.valor)
                      when c.produto = b.produto then SUM(a.valor)
                      else 0
                 end valor
          from df_apex a
          inner join df_kpi b
          on a.businesskey_metric = b.businesskey_metric 
          inner join df_spe c
          on a.spe_apex = c.spe_apex 
          inner join df_kpi_exception d
          on b.cd_metrica =d.id_metrica and c.id_spe =d.id_spe 
          where id_periodo_ano = {p_ano} and a.id_periodo_ano_mes >= d.data_inicio
          group by 
                 a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,c.id_spe
                ,c.spe
                ,a.businesskey_metric
                ,b.cd_metrica
                ,a.id_cenario
                ,c.produto
                ,b.produto
        """.format(p_ano = ano)
  
  df_gd_expect = spark.sql(sql_expect)
  
  
  sql_others = """
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,'Mês' periodicidade
                ,c.id_spe
                ,c.spe
                ,a.businesskey_metric
                ,b.cd_metrica
                ,a.id_cenario
                ,case when a.id_cenario = 1 then 'Previsto'
                      when a.id_cenario = 2 then 'Realizado'
                 end cenario     
                ,'apex' origem
                ,case when c.produto = 'ÁGUA E ESGOTO' then SUM(a.valor)
                      when c.produto = b.produto then SUM(a.valor)
                      else 0
                 end valor
          from df_apex a
          inner join df_kpi b
          on a.businesskey_metric = b.businesskey_metric 
          inner join df_spe c
          on a.spe_apex = c.spe_apex 
          where id_periodo_ano = {p_ano} 
                and (c.id_spe, b.cd_metrica) not in (select id_spe, id_metrica from df_kpi_exception)
          group by 
                 a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,c.id_spe
                ,c.spe
                ,a.businesskey_metric
                ,b.cd_metrica
                ,a.id_cenario
                ,c.produto
                ,b.produto
        """.format(p_ano = ano)
  
  df_gd_others = spark.sql(sql_others)
  
  df_gd = df_gd_others.union(df_gd_expect)
  
  df_gd = df_gd.select( 'periodo'
                       ,'id_periodo_ano_mes'
                       ,'id_periodo_ano'
                       ,'periodicidade'
                       ,'cenario'
                       ,'id_spe'
                       ,'spe'
                       ,'businesskey_metric'
                       ,'cd_metrica'
                       ,'origem'
                       ,'valor' )  
  return df_gd  
  

# COMMAND ----------

def ingest_pivot(ano):
    df_pivot     = spark.read.table(("__TOP_KPI_STD_DATABASE__.pivot".replace('__TOP_KPI_STD_DATABASE__', STD_DATABASE)))\
                        .select( col('periodicidade')
                                ,col('cenario')
                                ,col('businesskey_metric')
                                ,col('spe')
                                ,col('periodo')
                                ,col('valor')
                               )
    df_pivot = df_pivot.filter("cenario = 'Budget' and trim(periodicidade) = 'Mês'")


    df_pivot = df_pivot.withColumn( 'id_periodo_ano_mes' , date_format( df_pivot.periodo , 'yyyyMM' ).cast('int') )
    df_pivot = df_pivot.withColumn( 'id_periodo_ano' , date_format( df_pivot.periodo , 'yyyy' ).cast('int') )

    sql = ("""
            select distinct a.id_metrica, b.cd_metrica, b.id_pivot as businesskey_metric
            from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
            inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
            on a.id_metrica = b.id_metrica
            where a.id_previsto = 'pivot'
          """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
    df_metricas_indicador = spark.sql(sql)
    
    df_spe =       spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))).select('id_spe',col('nom_spe').alias('spe')).filter("id_hierarquia in (3,4) and ativo='Sim'")
    df_spe.createOrReplaceTempView ('df_spe')

    df_pivot = df_pivot.join( df_metricas_indicador, df_pivot.businesskey_metric == df_metricas_indicador.businesskey_metric ,  
                              how='inner'
                            ).drop(df_metricas_indicador.businesskey_metric)
    df_pivot.createOrReplaceTempView ('df_pivot')

    sql = """
              select a.periodo
                    ,a.id_periodo_ano_mes
                    ,a.id_periodo_ano
                    ,a.periodicidade
                    ,c.id_spe
                    ,c.spe
                    ,a.businesskey_metric
                    ,a.cd_metrica
                    ,'Previsto' cenario
                    ,'pivot' origem
                    ,SUM(cast(replace(a.valor,',','.') as float)) valor
              from df_pivot a
              inner join df_spe c
              on a.spe = c.spe 
              where id_periodo_ano = {p_ano}
              group by 
                     a.periodo
                    ,a.id_periodo_ano_mes
                    ,a.id_periodo_ano
                    ,a.periodicidade
                    ,c.id_spe
                    ,c.spe
                    ,a.businesskey_metric
                    ,a.cd_metrica
            """.format(p_ano = ano)

    df_gd = spark.sql(sql)
    df_gd = df_gd.select( 'periodo'
                       ,'id_periodo_ano_mes'
                       ,'id_periodo_ano'
                       ,'periodicidade'
                       ,'cenario'
                       ,'id_spe'
                       ,'spe'
                       ,'businesskey_metric'
                       ,'cd_metrica'
                       ,'origem'
                       ,'valor'  ) 
    return df_gd
