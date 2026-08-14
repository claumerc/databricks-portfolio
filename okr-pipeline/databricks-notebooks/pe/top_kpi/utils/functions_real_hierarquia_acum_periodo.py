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

# MAGIC %run ./Utils

# COMMAND ----------

def acum_summarize_hierarquia(agg,condicao,metrica,ano,hierarquia): 
  
  df_spe = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
  df_spe_agg = df_spe.select('id_spe','nom_spe','regional').filter(condicao)
  df_spe_agg.createOrReplaceTempView ('df_spe_agg')
  
  if (hierarquia == '1'): 
      sql = ("""
              select  
                    a.periodo
                   ,a.cd_metrica
                   ,a.id_periodo_ano
                   ,a.id_periodo_ano_mes
                   ,'Acumulado' periodicidade
                   ,a.cenario
                   ,a.businesskey_metric
                   ,e.id_spe
                   ,{p_agg} as tip_agg               
                   ,a.origem
                   ,a.inflacao
                   ,e.nom_spe spe
                   ,sum(a.valor)  as valor_acum
                   ,sum(a.valor_share)  as valor_share_acum
                   ,sum(a.valor_cvm)  as valor_cvm_acum
              from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_acum a
              inner join df_spe_agg spe
              on a.id_spe = spe.id_spe
              inner join __TOP_KPI_TRUSTED_DATABASE__.spe d
              on trim(spe.regional) = trim(d.nom_spe) and d.id_hierarquia = 2 --'REGIONAL'
              inner join __TOP_KPI_TRUSTED_DATABASE__.spe e
              on e.id_spe  = {p_hierarquia}
              where 
                 a.id_periodo_ano = {p_id_periodo_ano} 
                 and a.cd_metrica = {p_cd_metrica}
              group by 
                    a.periodo
                   ,a.cd_metrica
                   ,a.id_periodo_ano
                   ,a.id_periodo_ano_mes
                   ,a.cenario
                   ,a.businesskey_metric
                   ,e.id_spe
                   ,spe.regional
                   ,e.nom_spe
                   ,a.origem
                   ,a.inflacao
                order by 1,2,5
                      """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_agg = "'" + agg + "'",p_cd_metrica= metrica, p_id_periodo_ano = ano, p_hierarquia="'" + hierarquia + "'")
  else:   
      sql = ("""
              select  
                    a.periodo
                   ,a.cd_metrica
                   ,a.id_periodo_ano
                   ,a.id_periodo_ano_mes
                   ,'Acumulado' periodicidade
                   ,a.cenario
                   ,a.businesskey_metric
                   ,d.id_spe
                   ,{p_agg} as tip_agg               
                   ,a.origem
                   ,a.inflacao
                   ,spe.regional spe
                   ,sum(a.valor)  as valor_acum
                   ,sum(a.valor_share)  as valor_share_acum
                   ,sum(a.valor_cvm)  as valor_cvm_acum
              from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_acum a
              inner join df_spe_agg spe
              on a.id_spe = spe.id_spe
              inner join __TOP_KPI_TRUSTED_DATABASE__.spe d
              on trim(spe.regional) = trim(d.nom_spe) and d.id_hierarquia = {p_hierarquia}
              where 
                 a.id_periodo_ano = {p_id_periodo_ano} 
                 and a.cd_metrica = {p_cd_metrica}
              group by 
                    a.periodo
                   ,a.cd_metrica
                   ,a.id_periodo_ano
                   ,a.id_periodo_ano_mes
                   ,a.cenario
                   ,a.businesskey_metric
                   ,d.id_spe
                   ,spe.regional
                   ,a.origem
                   ,a.inflacao
              order by 1,2,5
                      """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_agg = "'" + agg + "'",p_cd_metrica= metrica, p_id_periodo_ano = ano, p_hierarquia="'" + hierarquia + "'")
  
  df_gd = spark.sql(sql)
  df_gd = df_gd.select( 'periodo'
                       ,'id_periodo_ano_mes'
                       ,'id_periodo_ano'
                       ,'periodicidade'
                       ,'cenario'
                       ,'id_spe'
                       ,'spe'
                       ,'tip_agg'
                       ,'businesskey_metric'
                       ,'cd_metrica'
                       ,'origem'
                       ,'inflacao'
                       ,col('valor_acum').alias('valor')
                       ,col('valor_share_acum').alias('valor_share')
                       ,col('valor_cvm_acum').alias('valor_cvm')
                      )  
  return df_gd

# COMMAND ----------

def acum_average_hierarquia(agg, condicao, metrica,ano,hierarquia): 
  
  df_spe = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
  df_spe_agg = df_spe.select('id_spe','nom_spe','regional').filter(condicao)
  df_spe_agg.createOrReplaceTempView ('df_spe_agg')
  
  if (hierarquia == '1'): 
      sql = ("""
              select  
                    a.periodo
                   ,a.cd_metrica
                   ,a.id_periodo_ano
                   ,a.id_periodo_ano_mes
                   ,'Acumulado' periodicidade
                   ,a.cenario
                   ,a.businesskey_metric
                   ,e.id_spe
                   ,{p_agg} as tip_agg               
                   ,a.origem
                   ,a.inflacao
                   ,e.nom_spe spe
                   ,avg(a.valor)  as valor_acum
                   ,avg(a.valor_share)  as valor_share_acum
                   ,avg(a.valor_cvm)  as valor_cvm_acum
              from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_acum a
              inner join df_spe_agg spe
              on a.id_spe = spe.id_spe
              inner join __TOP_KPI_TRUSTED_DATABASE__.spe d
              on trim(spe.regional) = trim(d.nom_spe) and d.id_hierarquia = 2 --'REGIONAL'
              inner join __TOP_KPI_TRUSTED_DATABASE__.spe e
              on e.id_spe  = {p_hierarquia}
              where 
                 a.id_periodo_ano = {p_id_periodo_ano} 
                 and a.cd_metrica = {p_cd_metrica}
              group by 
                    a.periodo
                   ,a.cd_metrica
                   ,a.id_periodo_ano
                   ,a.id_periodo_ano_mes
                   ,a.cenario
                   ,a.businesskey_metric
                   ,e.id_spe
                   ,spe.regional
                   ,a.origem
                   ,a.inflacao
              order by 1,2,5
                      """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_agg = "'" + agg + "'",p_cd_metrica= metrica, p_id_periodo_ano = ano, p_hierarquia="'" + hierarquia + "'")
  else:
      sql = ("""
              select  
                    a.periodo
                   ,a.cd_metrica
                   ,a.id_periodo_ano
                   ,a.id_periodo_ano_mes
                   ,'Acumulado' periodicidade
                   ,a.cenario
                   ,a.businesskey_metric
                   ,d.id_spe
                   ,{p_agg} as tip_agg               
                   ,a.origem
                   ,a.inflacao
                   ,spe.regional spe
                   ,avg(a.valor)  as valor_acum
                   ,avg(a.valor_share)  as valor_share_acum
                   ,avg(a.valor_cvm)  as valor_cvm_acum
              from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_acum a
              inner join df_spe_agg spe
              on a.id_spe = spe.id_spe
              inner join __TOP_KPI_TRUSTED_DATABASE__.spe d
              on trim(spe.regional) = trim(d.nom_spe) and d.id_hierarquia = {p_hierarquia}
              where 
                 a.id_periodo_ano = {p_id_periodo_ano} 
                 and a.cd_metrica = {p_cd_metrica}
              group by 
                    a.periodo
                   ,a.cd_metrica
                   ,a.id_periodo_ano
                   ,a.id_periodo_ano_mes
                   ,a.cenario
                   ,a.businesskey_metric
                   ,d.id_spe
                   ,spe.regional
                   ,a.origem
                   ,a.inflacao
               order by 1,2,5
                      """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_agg = "'" + agg + "'",p_cd_metrica= metrica, p_id_periodo_ano = ano, p_hierarquia="'" + hierarquia + "'")

  
  df_gd = spark.sql(sql)
  df_gd = df_gd.select( 'periodo'
                       ,'id_periodo_ano_mes'
                       ,'id_periodo_ano'
                       ,'periodicidade'
                       ,'cenario'
                       ,'id_spe'
                       ,'spe'
                       ,'tip_agg'
                       ,'businesskey_metric'
                       ,'cd_metrica'
                       ,'origem'
                       ,'inflacao'
                       ,col('valor_acum').alias('valor')
                       ,col('valor_share_acum').alias('valor_share')
                       ,col('valor_cvm_acum').alias('valor_cvm')
                      )  
  return df_gd

# COMMAND ----------

def acum_last_hierarquia(agg,condicao,metrica,ano,hierarquia):
  
  df_spe = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
  df_spe_agg = df_spe.select('id_spe','nom_spe','regional').filter(condicao)
  df_spe_agg.createOrReplaceTempView ('df_spe_agg')
  
  if (hierarquia == '1'):
      sql = ("""
              select  
                    a.periodo
                   ,a.cd_metrica
                   ,a.id_periodo_ano
                   ,a.id_periodo_ano_mes
                   ,'Acumulado' periodicidade
                   ,a.cenario
                   ,a.businesskey_metric
                   ,e.id_spe
                   ,{p_agg} as tip_agg               
                   ,a.origem
                   ,a.inflacao
                   ,e.nom_spe spe
                   ,sum(a.valor) valor
                   ,sum(a.valor_share)  as valor_share
                   ,sum(a.valor_cvm)  as valor_cvm
              from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_acum a
              inner join df_spe_agg spe
              on a.id_spe = spe.id_spe
              inner join __TOP_KPI_TRUSTED_DATABASE__.spe d
              on trim(spe.regional) = trim(d.nom_spe) and d.id_hierarquia = 2 --'REGIONAL'
              inner join __TOP_KPI_TRUSTED_DATABASE__.spe e
              on e.id_spe  = {p_hierarquia}
              where 
                 a.id_periodo_ano = {p_id_periodo_ano} 
                 and a.cd_metrica = {p_cd_metrica}
              group by 
                    a.periodo
                   ,a.cd_metrica
                   ,a.id_periodo_ano
                   ,a.id_periodo_ano_mes
                   ,a.cenario
                   ,a.businesskey_metric
                   ,e.id_spe
                   ,spe.regional
                   ,a.origem
                   ,a.inflacao
                   ,e.nom_spe
              order by 1,2,5
                      """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_agg = "'" + agg + "'",p_cd_metrica= metrica, p_id_periodo_ano = ano, p_hierarquia="'" + hierarquia + "'")
  else:
      sql = ("""
              select  
                    a.periodo
                   ,a.cd_metrica
                   ,a.id_periodo_ano
                   ,a.id_periodo_ano_mes
                   ,'Acumulado' periodicidade
                   ,a.cenario
                   ,a.businesskey_metric
                   ,d.id_spe
                   ,{p_agg} as tip_agg               
                   ,a.origem
                   ,a.inflacao
                   ,spe.regional spe
                   ,sum(a.valor) valor
                   ,sum(a.valor_share)  as valor_share
                   ,sum(a.valor_cvm)  as valor_cvm
              from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_acum a
              inner join df_spe_agg spe
              on a.id_spe = spe.id_spe
              inner join __TOP_KPI_TRUSTED_DATABASE__.spe d
              on trim(spe.regional) = trim(d.nom_spe) and d.id_hierarquia = {p_hierarquia}
              where 
                 a.id_periodo_ano = {p_id_periodo_ano} 
                 and a.cd_metrica = {p_cd_metrica}
              group by 
                    a.periodo
                   ,a.cd_metrica
                   ,a.id_periodo_ano
                   ,a.id_periodo_ano_mes
                   ,a.cenario
                   ,a.businesskey_metric
                   ,d.id_spe
                   ,spe.regional
                   ,a.origem
                   ,a.inflacao
              order by 1,2,5
                      """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_agg = "'" + agg + "'",p_cd_metrica= metrica, p_id_periodo_ano = ano, p_hierarquia="'" + hierarquia + "'")

  
  df_gd = spark.sql(sql)
  df_gd = df_gd.select( 'periodo'
                       ,'id_periodo_ano_mes'
                       ,'id_periodo_ano'
                       ,'periodicidade'
                       ,'cenario'
                       ,'id_spe'
                       ,'spe'
                       ,'tip_agg'
                       ,'businesskey_metric'
                       ,'cd_metrica'
                       ,'origem'
                       ,'inflacao'
                       ,'valor'
                       ,'valor_share'
                       ,'valor_cvm'
                      )  
  return df_gd

# COMMAND ----------

def acum_summarize_pivot_hierarquia(agg,condicao,metrica,ano,hierarquia):
  
    df_spe = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
    df_spe_agg = df_spe.select('id_spe','nom_spe','regional').filter(condicao)
    df_spe_agg.createOrReplaceTempView ('df_spe_agg')
   
  
    df_pivot     = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_acum".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
                        .select( col('periodicidade')
                                ,col('cenario')
                                ,col('businesskey_metric')
                                ,col('cd_metrica')
                                ,col('id_spe')
                                ,col('periodo')
                                ,col('origem')
                                ,col('inflacao')
                                ,col('valor')
                                ,col('valor_share')
                                ,col('valor_cvm')
                               )
    
    df_pivot = df_pivot.withColumn( 'id_periodo_ano_mes' , date_format( df_pivot.periodo , 'yyyyMM' ).cast('int') )
    df_pivot = df_pivot.withColumn( 'id_periodo_ano' , date_format( df_pivot.periodo , 'yyyy' ).cast('int') )

    sql = ("""
            select distinct a.id_metrica, b.cd_metrica
            from __TOP_KPI_STD_DATABASE__.metricas_indicador a
            inner join __TOP_KPI_STD_DATABASE__.metricas b
            on a.id_metrica = b.id_metrica
            where a.id_actual = 'pivot'
          """.replace('__TOP_KPI_STD_DATABASE__', STD_DATABASE))
    df_metricas_indicador = spark.sql(sql)


    df_pivot = df_pivot.join( df_metricas_indicador, df_pivot.cd_metrica == df_metricas_indicador.cd_metrica ,  
                              how='inner'
                            ).drop(df_metricas_indicador.cd_metrica)
    df_pivot.createOrReplaceTempView ('df_pivot')
    
    if (hierarquia == '1'):
        sql = ("""
                  select  
                    a.periodo
                   ,a.cd_metrica
                   ,a.id_periodo_ano
                   ,a.id_periodo_ano_mes
                   ,'Acumulado' periodicidade
                   ,a.cenario
                   ,a.businesskey_metric
                   ,e.id_spe
                   ,{p_agg} as tip_agg               
                   ,a.origem
                   ,a.inflacao
                   ,e.nom_spe spe
                   ,sum(a.valor) as valor_acum
                   ,sum(a.valor_share)  as valor_share_acum
                   ,sum(a.valor_cvm)  as valor_cvm_acum
              from df_pivot a
              inner join df_spe_agg spe
              on a.id_spe = spe.id_spe
              inner join __TOP_KPI_TRUSTED_DATABASE__.spe d
              on trim(spe.regional) = trim(d.nom_spe) and d.id_hierarquia = 2 --'REGIONAL'
              inner join __TOP_KPI_TRUSTED_DATABASE__.spe e
              on e.id_spe  = {p_hierarquia}
              where 
                 a.id_periodo_ano = {p_id_periodo_ano} 
                 and a.cd_metrica = {p_cd_metrica}
              group by 
                    a.periodo
                   ,a.cd_metrica
                   ,a.id_periodo_ano
                   ,a.id_periodo_ano_mes
                   ,a.cenario
                   ,a.businesskey_metric
                   ,e.id_spe
                   ,e.nom_spe
                   ,a.origem
                   ,a.inflacao
               order by 1,2,5
                """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_agg =   "'" + agg + "'" , p_cd_metrica= metrica ,  p_id_periodo_ano = ano, p_hierarquia="'" + hierarquia + "'" )
    else:
    
        sql = ("""
                  select  
                    a.periodo
                   ,a.cd_metrica
                   ,a.id_periodo_ano
                   ,a.id_periodo_ano_mes
                   ,'Acumulado' periodicidade
                   ,a.cenario
                   ,a.businesskey_metric
                   ,d.id_spe
                   ,{p_agg} as tip_agg               
                   ,a.origem
                   ,a.inflacao
                   ,spe.regional spe
                   ,sum(a.valor) as valor_acum
                   ,sum(a.valor_share)  as valor_share_acum
                   ,sum(a.valor_cvm)  as valor_cvm_acum
              from df_pivot a
              inner join df_spe_agg spe
              on a.id_spe = spe.id_spe
              inner join __TOP_KPI_TRUSTED_DATABASE__.spe d
              on trim(spe.regional) = trim(d.nom_spe) and d.id_hierarquia = {p_hierarquia}
              where 
                 a.id_periodo_ano = {p_id_periodo_ano} 
                 and a.cd_metrica = {p_cd_metrica}
              group by 
                    a.periodo
                   ,a.cd_metrica
                   ,a.id_periodo_ano
                   ,a.id_periodo_ano_mes
                   ,a.cenario
                   ,a.businesskey_metric
                   ,d.id_spe
                   ,spe.regional
                   ,a.origem
                   ,a.inflacao
              order by 1,2,5
                """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_agg =   "'" + agg + "'" , p_cd_metrica= metrica ,  p_id_periodo_ano = ano, p_hierarquia="'" + hierarquia + "'" )

    df_gd = spark.sql(sql)
    
    df_gd = df_gd.select( 'periodo'
                         ,'id_periodo_ano_mes'
                         ,'id_periodo_ano'
                         ,'periodicidade'
                         ,'cenario'
                         ,'id_spe'
                         ,'spe'
                         ,'tip_agg'
                         ,'businesskey_metric'
                         ,'cd_metrica'
                         ,'origem'
                         ,'inflacao'
                         ,col('valor_acum').alias('valor')
                         ,col('valor_share_acum').alias('valor_share')
                         ,col('valor_cvm_acum').alias('valor_cvm')
                      )  
    return df_gd

# COMMAND ----------

def acum_average_pivot_hierarquia(agg,condicao,metrica,ano,hierarquia):
  
    df_spe = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
    df_spe_agg = df_spe.select('id_spe','nom_spe','regional').filter(condicao)
    df_spe_agg.createOrReplaceTempView ('df_spe_agg')
  
    df_pivot     = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real_acum".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
                        .select( col('periodicidade')
                                ,col('cenario')
                                ,col('businesskey_metric')
                                ,col('cd_metrica')
                                ,col('id_spe')
                                ,col('periodo')
                                ,col('origem')
                                ,col('inflacao')
                                ,col('valor')
                                ,col('valor_share')
                                ,col('valor_cvm')
                               )
    
    df_pivot = df_pivot.withColumn( 'id_periodo_ano_mes' , date_format( df_pivot.periodo , 'yyyyMM' ).cast('int') )
    df_pivot = df_pivot.withColumn( 'id_periodo_ano' , date_format( df_pivot.periodo , 'yyyy' ).cast('int') )
    

    sql = ("""
            select distinct a.id_metrica, b.cd_metrica
            from __TOP_KPI_STD_DATABASE__.metricas_indicador a
            inner join __TOP_KPI_STD_DATABASE__.metricas b
            on a.id_metrica = b.id_metrica
            where a.id_actual = 'pivot'
          """.replace('__TOP_KPI_STD_DATABASE__', STD_DATABASE))
    df_metricas_indicador = spark.sql(sql)

    df_pivot = df_pivot.join( df_metricas_indicador, df_pivot.cd_metrica == df_metricas_indicador.cd_metrica ,  
                              how='inner'
                            ).drop(df_metricas_indicador.cd_metrica)
    df_pivot.createOrReplaceTempView ('df_pivot')
    
    if (hierarquia == '1'):
       sql = ("""
              select  
                a.periodo
               ,a.cd_metrica
               ,a.id_periodo_ano
               ,a.id_periodo_ano_mes
               ,'Acumulado' periodicidade
               ,a.cenario
               ,a.businesskey_metric
               ,e.id_spe
               ,{p_agg} as tip_agg               
               ,a.origem
               ,a.inflacao
               ,e.nom_spe spe
               ,avg(a.valor) as valor_acum
               ,avg(a.valor_share)  as valor_share_acum
               ,avg(a.valor_cvm)  as valor_cvm_acum
          from df_pivot a
          inner join df_spe_agg spe
          on a.id_spe = spe.id_spe
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe d
          on trim(spe.regional) = trim(d.nom_spe) and d.id_hierarquia = 2 --'REGIONAL'
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe e
          on e.id_spe  = {p_hierarquia}
          where 
             a.id_periodo_ano = {p_id_periodo_ano} 
             and a.cd_metrica = {p_cd_metrica}
          group by 
                a.periodo
               ,a.cd_metrica
               ,a.id_periodo_ano
               ,a.id_periodo_ano_mes
               ,a.cenario
               ,a.businesskey_metric
               ,e.id_spe
               ,e.nom_spe
               ,a.origem
               ,a.inflacao
          order by 1,2,5
            """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_agg =   "'" + agg + "'" , p_cd_metrica= metrica ,  p_id_periodo_ano = ano,  p_hierarquia="'" + hierarquia + "'" )
    else:
       sql = ("""
                select  distinct
                  a.periodo
                 ,a.cd_metrica
                 ,a.id_periodo_ano
                 ,a.id_periodo_ano_mes
                 ,'Acumulado' periodicidade
                 ,a.cenario
                 ,a.businesskey_metric
                 ,d.id_spe
                 ,{p_agg} as tip_agg               
                 ,a.origem
                 ,a.inflacao
                 ,spe.regional spe
                 ,avg(a.valor) as valor_acum
                 ,avg(a.valor_share)  as valor_share_acum
                 ,avg(a.valor_cvm)  as valor_cvm_acum
            from df_pivot a
            inner join df_spe_agg spe
            on a.id_spe = spe.id_spe
            inner join __TOP_KPI_TRUSTED_DATABASE__.spe d
            on trim(spe.regional) = trim(d.nom_spe) and d.id_hierarquia = {p_hierarquia}
            where 
               a.id_periodo_ano = {p_id_periodo_ano} 
               and a.cd_metrica = {p_cd_metrica}
            group by 
                  a.periodo
                 ,a.cd_metrica
                 ,a.id_periodo_ano
                 ,a.id_periodo_ano_mes
                 ,a.cenario
                 ,a.businesskey_metric
                 ,d.id_spe
                 ,spe.regional
                 ,a.origem
                 ,a.inflacao
             order by 1,2,5
              """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_agg =   "'" + agg + "'" , p_cd_metrica= metrica ,  p_id_periodo_ano = ano, p_hierarquia="'" + hierarquia + "'" )

    df_gd = spark.sql(sql)
    
    df_gd = df_gd.select( 'periodo'
                         ,'id_periodo_ano_mes'
                         ,'id_periodo_ano'
                         ,'periodicidade'
                         ,'cenario'
                         ,'id_spe'
                         ,'spe'
                         ,'tip_agg'
                         ,'businesskey_metric'
                         ,'cd_metrica'
                         ,'origem'
                         ,'inflacao'
                         ,col('valor_acum').alias('valor')
                         ,col('valor_share_acum').alias('valor_share')
                         ,col('valor_cvm_acum').alias('valor_cvm')
                      )  
    return df_gd

# COMMAND ----------

def acum_last_pivot_hierarquia(agg,condicao,metrica,ano,hierarquia):
  
    df_pivot     = spark.read.table(("__TOP_KPI_STD_DATABASE__.pivot".replace('__TOP_KPI_STD_DATABASE__', STD_DATABASE)))\
                        .select( col('periodicidade')
                                ,col('cenario')
                                ,col('businesskey_metric')
                                ,col('spe')
                                ,col('periodo')
                                ,col('valor')
                               )
    df_pivot = df_pivot.filter("cenario = 'Actual' and periodicidade='Acumulado'")
    df_pivot = df_pivot.withColumn( 'id_periodo_ano_mes' , date_format( df_pivot.periodo , 'yyyyMM' ).cast('int') )
    df_pivot = df_pivot.withColumn( 'id_periodo_ano' , date_format( df_pivot.periodo , 'yyyy' ).cast('int') )
       
    df_spe =       spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
                        .select( 'id_spe'
                                ,col('nom_spe').alias('spe')
                                ,col('id_hierarquia')
                                ,regexp_replace('pct_100', ',', '.').cast('double').alias("pct_100")
                                ,regexp_replace('pct_share', ',', '.').cast('double').alias("pct_share")
                                ,regexp_replace('pct_cvm', ',', '.').cast('double').alias("pct_cvm")
                               )\
                        .filter(condicao)
    df_spe.createOrReplaceTempView ('df_spe')

    sql = ("""
            select distinct a.id_metrica, b.cd_metrica, b.id_pivot as businesskey_metric
            from __TOP_KPI_STD_DATABASE__.metricas_indicador a
            inner join __TOP_KPI_STD_DATABASE__.metricas b
            on a.id_metrica = b.id_metrica
            where a.id_actual = 'pivot' and flg_acum_hierarquia='P'
          """.replace('__TOP_KPI_STD_DATABASE__', STD_DATABASE))
    df_metricas_indicador = spark.sql(sql)

    df_inflacao = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.termosreais".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
    df_inflacao.createOrReplaceTempView ('df_termosreais')
    
    df_metricas = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.metricas".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
    df_metricas.createOrReplaceTempView ('df_metricas')

    df_pivot = df_pivot.join( df_metricas_indicador, df_pivot.businesskey_metric == df_metricas_indicador.businesskey_metric ,  
                              how='inner'
                            ).drop(df_metricas_indicador.businesskey_metric)
    df_pivot.createOrReplaceTempView ('df_pivot')
    
    if (hierarquia == '1'):
       sql = """
              select  
                a.periodo
               ,a.cd_metrica
               ,a.id_periodo_ano
               ,a.id_periodo_ano_mes
               ,'Acumulado' periodicidade
               ,'Realizado' cenario
               ,a.businesskey_metric
               ,c.id_spe
               ,{p_agg} as tip_agg               
               ,'pivot' origem
               ,'base nominal' inflacao
               ,c.spe
               ,(sum(a.valor)*max(c.pct_100))*max(d.fator_multiplic)   valor
               ,(sum(a.valor)*max(c.pct_share))*max(d.fator_multiplic) valor_share
               ,(sum(a.valor)*max(c.pct_cvm))*max(d.fator_multiplic)   valor_cvm
          from df_pivot a
          inner join df_spe c
          on a.spe = c.spe and c.id_hierarquia = {p_hierarquia}
          inner join df_metricas d 
          on a.cd_metrica = d.cd_metrica
          where 
             a.id_periodo_ano = {p_id_periodo_ano} 
             and a.cd_metrica = {p_cd_metrica}
          group by 
                a.periodo
               ,a.cd_metrica
               ,a.id_periodo_ano
               ,a.id_periodo_ano_mes
               ,a.cenario
               ,a.businesskey_metric
               ,c.id_spe
               ,c.spe
          union all
          select  
                a.periodo
               ,a.cd_metrica
               ,a.id_periodo_ano
               ,a.id_periodo_ano_mes
               ,'Acumulado' periodicidade
               ,'Realizado' cenario
               ,a.businesskey_metric
               ,c.id_spe
               ,{p_agg} as tip_agg               
               ,'pivot' origem
               ,'termos reais' inflacao
               ,c.spe
                ,case when e.inflacao = 'sim' then ((sum(a.valor)*max(c.pct_100))*max(d.vr_tr))*max(e.fator_multiplic)  
                            else ((sum(a.valor)*max(c.pct_100))*max(e.fator_multiplic)) 
                      end  valor
                      ,case when e.inflacao = 'sim' then ((sum(a.valor)*max(c.pct_share))*max(d.vr_tr))*max(e.fator_multiplic)
                            else ((sum(a.valor)*max(c.pct_share))*max(e.fator_multiplic))
                      end valor_share
                      ,case when e.inflacao = 'sim' then ((sum(a.valor)*max(c.pct_cvm))*max(d.vr_tr))*max(e.fator_multiplic) 
                            else ((sum(a.valor)*max(c.pct_cvm))*max(e.fator_multiplic))
                      end valor_cvm    
          from df_pivot a
          inner join df_spe c
          on a.spe = c.spe and c.id_hierarquia = {p_hierarquia}
          inner join df_termosreais d
          on d.ano = a.id_periodo_ano
          inner join df_metricas e 
          on a.cd_metrica = e.cd_metrica  
          where 
             a.id_periodo_ano = {p_id_periodo_ano} 
             and a.cd_metrica = {p_cd_metrica}
          group by 
                a.periodo
               ,a.cd_metrica
               ,a.id_periodo_ano
               ,a.id_periodo_ano_mes
               ,a.cenario
               ,a.businesskey_metric
               ,c.id_spe
               ,c.spe
               ,e.inflacao
            """.format(p_agg =   "'" + agg + "'" , p_cd_metrica= metrica ,  p_id_periodo_ano = ano,  p_hierarquia="'" + hierarquia + "'" )
    else:
        sql = """
           select  
                a.periodo
               ,a.cd_metrica
               ,a.id_periodo_ano
               ,a.id_periodo_ano_mes
               ,'Acumulado' periodicidade
               ,'Realizado' cenario
               ,a.businesskey_metric
               ,c.id_spe
               ,{p_agg} as tip_agg               
               ,'pivot' origem
               ,'base nominal' inflacao
               ,c.spe
               ,(sum(a.valor)*max(c.pct_100))*max(d.fator_multiplic)   valor
               ,(sum(a.valor)*max(c.pct_share))*max(d.fator_multiplic) valor_share
               ,(sum(a.valor)*max(c.pct_cvm))*max(d.fator_multiplic)   valor_cvm 
          from df_pivot a
          inner join df_spe c
          on a.spe = c.spe and c.id_hierarquia = {p_hierarquia}
          inner join df_metricas d 
          on a.cd_metrica = d.cd_metrica
          where 
             a.id_periodo_ano = {p_id_periodo_ano} 
             and a.cd_metrica = {p_cd_metrica}
          group by 
                a.periodo
               ,a.cd_metrica
               ,a.id_periodo_ano
               ,a.id_periodo_ano_mes
               ,a.cenario
               ,a.businesskey_metric
               ,c.id_spe
               ,c.spe
          union all
          select  
                a.periodo
               ,a.cd_metrica
               ,a.id_periodo_ano
               ,a.id_periodo_ano_mes
               ,'Acumulado' periodicidade
               ,'Realizado' cenario
               ,a.businesskey_metric
               ,c.id_spe
               ,{p_agg} as tip_agg               
               ,'pivot' origem
               ,'termos reais' inflacao
               ,c.spe
                ,case when e.inflacao = 'sim' then ((sum(a.valor)*max(c.pct_100))*max(d.vr_tr))*max(e.fator_multiplic)  
                            else ((sum(a.valor)*max(c.pct_100))*max(e.fator_multiplic)) 
                      end  valor
                      ,case when e.inflacao = 'sim' then ((sum(a.valor)*max(c.pct_share))*max(d.vr_tr))*max(e.fator_multiplic)
                            else ((sum(a.valor)*max(c.pct_share))*max(e.fator_multiplic))
                      end valor_share
                      ,case when e.inflacao = 'sim' then ((sum(a.valor)*max(c.pct_cvm))*max(d.vr_tr))*max(e.fator_multiplic) 
                            else ((sum(a.valor)*max(c.pct_cvm))*max(e.fator_multiplic))
                      end valor_cvm
          from df_pivot a
          inner join df_spe c
          on a.spe = c.spe and c.id_hierarquia = {p_hierarquia}
          inner join df_termosreais d
          on d.ano = a.id_periodo_ano
          inner join df_metricas e 
          on a.cd_metrica = e.cd_metrica 
          where 
             a.id_periodo_ano = {p_id_periodo_ano} 
             and a.cd_metrica = {p_cd_metrica}
          group by 
                a.periodo
               ,a.cd_metrica
               ,a.id_periodo_ano
               ,a.id_periodo_ano_mes
               ,a.cenario
               ,a.businesskey_metric
               ,c.id_spe
               ,c.spe
               ,e.inflacao
            """.format(p_agg =   "'" + agg + "'" , p_cd_metrica= metrica ,  p_id_periodo_ano = ano , p_hierarquia="'" + hierarquia + "'")

    df_gd = spark.sql(sql)
    
    df_gd = df_gd.select( 'periodo'
                         ,'id_periodo_ano_mes'
                         ,'id_periodo_ano'
                         ,'periodicidade'
                         ,'cenario'
                         ,'id_spe'
                         ,'spe'
                         ,'tip_agg'
                         ,'businesskey_metric'
                         ,'cd_metrica'
                         ,'origem'
                         ,'inflacao'
                         ,'valor'
                         ,'valor_share'
                         ,'valor_cvm'
                      )  
    return df_gd

# COMMAND ----------

def acum_pivot_historico(agg,condicao,metrica,ano,hierarquia):
    df_spe_share = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
                     .select( 'id_spe'
                             ,regexp_replace('pct_100', ',', '.').cast('double').alias("pct_100")  
                             ,regexp_replace('pct_share', ',', '.').cast('double').alias("pct_share")
                             ,regexp_replace('pct_cvm', ',', '.').cast('double').alias("pct_cvm") 
                            )
    df_spe_share.createOrReplaceTempView ('df_spe_share')
    
    sql = ("""
                select distinct a.id_metrica, b.cd_metrica, a.id_pivot as businesskey_metric, produto
                from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
                inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
                on a.id_metrica = b.id_metrica
                where id_actual = 'pivot'
              """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
    df_metricas_indicador = spark.sql(sql)
    df_metricas_indicador.createOrReplaceTempView ('df_kpi')  

    df_inflacao = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.termosreais".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
    df_inflacao.createOrReplaceTempView ('df_termosreais')
    
    df_pivot = spark.read.table(("__TOP_KPI_STD_DATABASE__.pivot".replace('__TOP_KPI_STD_DATABASE__', STD_DATABASE))).filter("flag = 'Historico.csv' and periodicidade = 'Acumulado'")
    df_pivot = df_pivot.join( df_metricas_indicador, df_pivot.businesskey_metric == df_metricas_indicador.businesskey_metric ,  
                                  how='inner'
                                ).drop(df_metricas_indicador.businesskey_metric)
    df_pivot = df_pivot.withColumn( 'id_periodo_ano_mes' , date_format( df_pivot.periodo , 'yyyyMM' ).cast('int') )
    df_pivot = df_pivot.withColumn( 'id_periodo_ano' , date_format( df_pivot.periodo , 'yyyy' ).cast('int') )
    df_pivot.createOrReplaceTempView ('df_pivot')

    df_metricas = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.metricas".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
    df_metricas.createOrReplaceTempView ('df_metricas')
  
    if (hierarquia == '1'):
        df_spe =       spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))).select('id_spe',col('nom_spe').alias('spe')).filter("id_hierarquia in (1)")
    else:  
        df_spe =       spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))).select('id_spe',col('nom_spe').alias('spe')).filter("id_hierarquia in (2)")
        
    df_spe.createOrReplaceTempView ('df_spe')

    sql = """
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.periodicidade
                ,b.id_spe
                ,b.spe
                ,a.businesskey_metric
                ,a.cd_metrica
                ,'Realizado' cenario
                ,'pivot' origem
                ,'base nominal' inflacao
                ,{p_agg} as tip_agg
                ,(sum(a.valor)*max(c.pct_100))*max(d.fator_multiplic) valor
                ,(sum(a.valor)*max(c.pct_share))*max(d.fator_multiplic) valor_share
                ,(sum(a.valor)*max(c.pct_cvm))*max(d.fator_multiplic) valor_cvm 
          from df_pivot a
          inner join df_spe b
          on a.spe = b.spe 
          inner join df_spe_share c
          on c.id_spe = b.id_spe 
          inner join df_metricas d 
          on a.cd_metrica = d.cd_metrica
          where a.cd_metrica = {p_cd_metrica} and a.id_periodo_ano = {p_id_periodo_ano}
          group by 
                 a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.periodicidade
                ,b.id_spe
                ,b.spe
                ,a.businesskey_metric
                ,a.cd_metrica
          union all
          select a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.periodicidade
                ,b.id_spe
                ,b.spe
                ,a.businesskey_metric
                ,a.cd_metrica
                ,'Realizado' cenario
                ,'pivot' origem
                ,'termos reais' inflacao
                ,{p_agg} as tip_agg
                ,case when e.inflacao = 'sim' then ((sum(a.valor)*max(c.pct_100))*max(d.vr_tr))*max(e.fator_multiplic)  
                      else ((sum(a.valor)*max(c.pct_100))*max(e.fator_multiplic)) 
                end  valor
                ,case when e.inflacao = 'sim' then ((sum(a.valor)*max(c.pct_share))*max(d.vr_tr))*max(e.fator_multiplic)
                      else ((sum(a.valor)*max(c.pct_share))*max(e.fator_multiplic))
                end valor_share
                ,case when e.inflacao = 'sim' then ((sum(a.valor)*max(c.pct_cvm))*max(d.vr_tr))*max(e.fator_multiplic) 
                      else ((sum(a.valor)*max(c.pct_cvm))*max(e.fator_multiplic))
                end valor_cvm
          from df_pivot a
          inner join df_spe b
          on a.spe = b.spe 
          inner join df_spe_share c
          on c.id_spe = b.id_spe 
          inner join df_termosreais d
          on d.ano = a.id_periodo_ano
          inner join df_metricas e 
          on a.cd_metrica = e.cd_metrica   
          where a.cd_metrica = {p_cd_metrica} and a.id_periodo_ano = {p_id_periodo_ano}
          group by 
                 a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,a.periodicidade
                ,b.id_spe
                ,b.spe
                ,a.businesskey_metric
                ,a.cd_metrica 
                ,e.inflacao     
        """.format(p_agg =   "'" + agg + "'" , p_cd_metrica= metrica, p_id_periodo_ano = ano)
    
    df_gd = spark.sql(sql)
    df_gd = df_gd.select( 'periodo'
                             ,'id_periodo_ano_mes'
                             ,'id_periodo_ano'
                             ,'periodicidade'
                             ,'cenario'
                             ,'id_spe'
                             ,'spe'
                             ,'tip_agg'
                             ,'businesskey_metric'
                             ,'cd_metrica'
                             ,'origem'
                             ,'inflacao'
                             ,'valor'
                             ,'valor_share'
                             ,'valor_cvm'
                            )
    return df_gd
          
