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

def acum_summarize(metrica,ano):
  
  sql = ("""
          select  
                a.periodo
               ,a.cd_metrica
               ,a.id_periodo_ano
               ,a.id_periodo_ano_mes
               ,'Acumulado' periodicidade
               ,a.cenario
               ,a.businesskey_metric
               ,a.id_spe
               ,a.origem
               ,a.inflacao
               ,a.spe
               ,valor
               ,valor_share
               ,valor_cvm
               ,sum(valor) over(partition by a.spe,a.inflacao order by a.id_periodo_ano_mes,spe) as valor_acum
               ,sum(valor_share) over(partition by a.spe,a.inflacao order by a.id_periodo_ano_mes,spe) as valor_share_acum
               ,sum(valor_cvm) over(partition by a.spe,a.inflacao order by a.id_periodo_ano_mes,spe) as valor_cvm_acum
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real a
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe b
          on a.id_spe = b.id_spe 
          where 
             a.cd_metrica = {p_cd_metrica} 
             and a.id_periodo_ano = {p_id_periodo_ano}
          group by 
                a.periodo
               ,a.cd_metrica
               ,a.id_periodo_ano
               ,a.id_periodo_ano_mes
               ,a.cenario
               ,a.businesskey_metric
               ,a.id_spe
               ,a.origem
               ,a.inflacao
               ,a.spe
               ,valor
               ,valor_share
               ,valor_cvm
          order by 1,2,5,3
                  """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_cd_metrica= metrica, p_id_periodo_ano = ano)
  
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
                       ,'inflacao'
                       ,col('valor_acum').alias('valor')
                       ,col('valor_share_acum').alias('valor_share')
                       ,col('valor_cvm_acum').alias('valor_cvm')
                      )  
  return df_gd

  

# COMMAND ----------

def acum_average(metrica,ano):
  
  sql = ("""
          select  
                a.periodo
               ,a.cd_metrica
               ,a.id_periodo_ano
               ,a.id_periodo_ano_mes
               ,'Acumulado' periodicidade
               ,a.cenario
               ,a.businesskey_metric
               ,a.id_spe
               ,a.origem
               ,a.inflacao
               ,a.spe
               ,valor
               ,valor_share
               ,valor_cvm
               ,avg(valor) over(partition by a.spe,a.inflacao order by a.id_periodo_ano_mes,spe) as valor_acum
               ,avg(valor_share) over(partition by a.spe,a.inflacao order by a.id_periodo_ano_mes,spe) as valor_share_acum
               ,avg(valor_cvm) over(partition by a.spe,a.inflacao order by a.id_periodo_ano_mes,spe) as valor_cvm_acum
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real a
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe b
          on a.id_spe = b.id_spe 
          where 
             a.cd_metrica = {p_cd_metrica} and a.id_periodo_ano = {p_id_periodo_ano} 
          group by 
                a.periodo
               ,a.cd_metrica
               ,a.id_periodo_ano
               ,a.id_periodo_ano_mes
               ,a.cenario
               ,a.businesskey_metric
               ,a.id_spe
               ,a.origem
               ,a.inflacao
               ,a.spe
               ,valor
               ,valor_share
               ,valor_cvm
          order by 1,2,5,3
                  """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_cd_metrica= metrica, p_id_periodo_ano = ano)
  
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
                       ,'inflacao'
                       ,col('valor_acum').alias('valor')
                       ,col('valor_share_acum').alias('valor_share')
                       ,col('valor_cvm_acum').alias('valor_cvm')
                      )  
  return df_gd  

# COMMAND ----------

def acum_last(metrica,ano):
  
  sql = ("""
          select  
                a.periodo
               ,a.cd_metrica
               ,a.id_periodo_ano
               ,a.id_periodo_ano_mes
               ,'Acumulado' periodicidade
               ,a.cenario
               ,a.businesskey_metric
               ,a.id_spe
               ,a.origem
               ,a.inflacao
               ,a.spe
               ,valor
               ,valor_share
               ,valor_cvm
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real a
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe b
          on a.id_spe = b.id_spe 
          where 
             a.cd_metrica = {p_cd_metrica} and a.id_periodo_ano = {p_id_periodo_ano}  
          group by 
                a.periodo
               ,a.cd_metrica
               ,a.id_periodo_ano
               ,a.id_periodo_ano_mes
               ,a.cenario
               ,a.businesskey_metric
               ,a.id_spe
               ,a.origem
               ,a.inflacao
               ,a.spe
               ,valor
               ,valor_share
               ,valor_cvm
          order by 1,2,5,3
                  """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_cd_metrica= metrica, p_id_periodo_ano = ano)
  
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
                       ,'inflacao'
                       ,'valor'
                       ,'valor_share'
                       ,'valor_cvm'
                      )  
  return df_gd  

# COMMAND ----------

def acum_pivot_last(metrica,ano):
  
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
    
    sql = ("""
            select distinct a.id_metrica, b.cd_metrica, b.id_pivot as businesskey_metric
            from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
            inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
            on a.id_metrica = b.id_metrica
            where a.id_actual = 'pivot'
          """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
    df_metricas_indicador = spark.sql(sql)

    df_spe =       spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
                        .select( 'id_spe'
                                ,col('nom_spe').alias('spe')
                                ,regexp_replace('pct_100', ',', '.').cast('double').alias("pct_100")
                                ,regexp_replace('pct_share', ',', '.').cast('double').alias("pct_share")
                                ,regexp_replace('pct_cvm', ',', '.').cast('double').alias("pct_cvm") )
    df_spe.createOrReplaceTempView ('df_spe')

    df_pivot = df_pivot.join( df_metricas_indicador, df_pivot.businesskey_metric == df_metricas_indicador.businesskey_metric ,  
                              how='inner'
                            ).drop(df_metricas_indicador.businesskey_metric)
    df_pivot.createOrReplaceTempView ('df_pivot')
    
    df_inflacao = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.termosreais".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
    df_inflacao.createOrReplaceTempView ('df_termosreais')

    df_metricas = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.metricas".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))
    df_metricas.createOrReplaceTempView ('df_metricas')

    sql = """
              select a.periodo
                    ,a.id_periodo_ano_mes
                    ,a.id_periodo_ano
                    ,a.periodicidade
                    ,c.id_spe
                    ,c.spe
                    ,a.businesskey_metric
                    ,a.cd_metrica
                    ,'Realizado' cenario
                    ,'pivot' origem
                    ,'base nominal' inflacao
                    ,(sum(a.valor)*max(c.pct_100))*max(d.fator_multiplic) valor
                    ,(sum(a.valor)*max(c.pct_share))*max(d.fator_multiplic) valor_share
                    ,(sum(a.valor)*max(c.pct_cvm))*max(d.fator_multiplic) valor_cvm 
              from df_pivot a
              inner join df_spe c
              on a.spe = c.spe 
              inner join df_metricas d 
              on a.cd_metrica = d.cd_metrica
              where a.cd_metrica = {p_cd_metrica} and a.id_periodo_ano = {p_id_periodo_ano}
              group by 
                     a.periodo
                    ,a.id_periodo_ano_mes
                    ,a.id_periodo_ano
                    ,a.periodicidade
                    ,c.id_spe
                    ,c.spe
                    ,a.businesskey_metric
                    ,a.cd_metrica
              union all
              select a.periodo
                    ,a.id_periodo_ano_mes
                    ,a.id_periodo_ano
                    ,a.periodicidade
                    ,c.id_spe
                    ,c.spe
                    ,a.businesskey_metric
                    ,a.cd_metrica
                    ,'Realizado' cenario
                    ,'pivot' origem
                    ,'termos reais' inflacao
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
              on a.spe = c.spe 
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
                    ,c.id_spe
                    ,c.spe
                    ,a.businesskey_metric
                    ,a.cd_metrica
                    ,e.inflacao
            """.format(p_cd_metrica= metrica, p_id_periodo_ano = ano)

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
                         ,'inflacao'
                         ,'valor'
                         ,'valor_share'
                         ,'valor_cvm')  
    return df_gd

# COMMAND ----------

def acum_summarize_ltm(metrica,ano, ano_mes_in, ano_mes_fn):
  
  sql = ("""
          select  
                to_date(concat({p_id_periodo_ano_mes_fn},"01"),'yyyyMMdd') periodo
               ,a.cd_metrica
               ,{p_ano} id_periodo_ano
               ,{p_id_periodo_ano_mes_fn} id_periodo_ano_mes
               ,'Acumulado' periodicidade
               ,a.cenario
               ,a.businesskey_metric
               ,a.id_spe
               ,a.origem
               ,a.inflacao
               ,a.spe
               ,sum(valor) valor
               ,sum(valor_share) valor_share
               ,sum(valor_cvm) valor_cvm
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real a
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe b
          on a.id_spe = b.id_spe 
          where 
             a.cd_metrica = {p_cd_metrica} 
             and a.id_periodo_ano_mes between {p_id_periodo_ano_mes_in} and {p_id_periodo_ano_mes_fn}
          group by 
                a.cd_metrica
               ,a.cenario
               ,a.businesskey_metric
               ,a.id_spe
               ,a.origem
               ,a.inflacao
               ,a.spe
          order by 1,2
                  """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_cd_metrica= metrica, p_ano = ano, p_id_periodo_ano_mes_in = ano_mes_in, p_id_periodo_ano_mes_fn = ano_mes_fn)
  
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
                       ,'inflacao'
                       ,'valor'
                       ,'valor_share'
                       ,'valor_cvm'
                      )
  return df_gd

  

# COMMAND ----------

def acum_summarize_mtm(metrica,ano, ano_mes_in, ano_mes_fn):
  
  sql = ("""
          select  
                to_date(concat({p_id_periodo_ano_mes_fn},"01"),'yyyyMMdd') periodo
               ,a.cd_metrica
               ,{p_ano} id_periodo_ano
               ,{p_id_periodo_ano_mes_fn} id_periodo_ano_mes
               ,'Acumulado' periodicidade
               ,a.cenario
               ,a.businesskey_metric
               ,a.id_spe
               ,a.origem
               ,a.inflacao
               ,a.spe
               ,avg(valor) valor
               ,avg(valor_share) valor_share
               ,avg(valor_cvm) valor_cvm
          from __TOP_KPI_TRUSTED_DATABASE__.gestao_desempenho_real a
          inner join __TOP_KPI_TRUSTED_DATABASE__.spe b
          on a.id_spe = b.id_spe 
          where 
             a.cd_metrica = {p_cd_metrica} 
             and a.id_periodo_ano_mes between {p_id_periodo_ano_mes_in} and {p_id_periodo_ano_mes_fn}
          group by 
                a.cd_metrica
               ,a.cenario
               ,a.businesskey_metric
               ,a.id_spe
               ,a.origem
               ,a.inflacao
               ,a.spe
          order by 1,2
                  """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_cd_metrica= metrica, p_ano = ano, p_id_periodo_ano_mes_in = ano_mes_in, p_id_periodo_ano_mes_fn = ano_mes_fn)
  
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
                       ,'inflacao'
                       ,'valor'
                       ,'valor_share'
                       ,'valor_cvm'
                      )
  return df_gd

  

# COMMAND ----------

def acum_pivot_historico(metrica,ano):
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

    df_spe =       spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))).select('id_spe',col('nom_spe').alias('spe')).filter("id_hierarquia in (3,4) and ativo='Sim'")
    df_spe.createOrReplaceTempView ('df_spe')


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
                ,(sum(a.valor)*max(c.pct_100))*max(d.fator_multiplic)   valor
                ,(sum(a.valor)*max(c.pct_share))*max(d.fator_multiplic) valor_share
                ,(sum(a.valor)*max(c.pct_cvm))*max(d.fator_multiplic)   valor_cvm 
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
        """.format(p_cd_metrica= metrica, p_id_periodo_ano = ano)
    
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
                             ,'inflacao'
                             ,'valor'
                             ,'valor_share'
                             ,'valor_cvm'
                            )
    return df_gd

