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
            where id_apex is not null and id_actual = 'apex'
          """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
  df_metricas_indicador = spark.sql(sql)
  df_metricas_indicador.createOrReplaceTempView ('df_kpi')  
  

  df_spe  = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))).select('id_spe','spe_apex','produto',col('nom_spe').alias('spe')).filter("id_hierarquia in (3,4) and ativo='Sim'")
  df_spe.createOrReplaceTempView ('df_spe')

  df_apex = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.apex_acompanhamento_status".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
                 .select( col('periodo')
                         ,col('id').alias('businesskey_metric')
                         ,col('cenario').alias('id_cenario')
                         ,col('unidade').alias('spe_apex')
                         ,col('valor')
                         ,col('data_execucao'))\
                .filter('id_cenario = 2')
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
    df_pivot = df_pivot.filter("cenario = 'Actual' and periodicidade = 'Mês'")

    df_pivot_hist = spark.read.table(("__TOP_KPI_STD_DATABASE__.pivot".replace('__TOP_KPI_STD_DATABASE__', STD_DATABASE))).select('cenario','businesskey_metric','spe','periodo','valor').filter("flag = 'Historico.csv'")
    df_pivot_hist = df_pivot_hist.withColumn( 'periodicidade' , lit('Mês') )
    df_pivot_hist = df_pivot_hist.select( col('periodicidade')
                                          ,col('cenario')
                                          ,col('businesskey_metric')
                                          ,col('spe')
                                          ,col('periodo')
                                          ,col('valor')
                                        )

    df_pivot = df_pivot.union(df_pivot_hist)

    df_pivot = df_pivot.withColumn( 'id_periodo_ano_mes' , date_format( df_pivot.periodo , 'yyyyMM' ).cast('int') )
    df_pivot = df_pivot.withColumn( 'id_periodo_ano' , date_format( df_pivot.periodo , 'yyyy' ).cast('int') )

    
    sql = ("""
            select distinct a.id_metrica, cast(b.cd_metrica AS int) cd_metrica, b.id_pivot as businesskey_metric
            from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
            inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
            on a.id_metrica = b.id_metrica
            where a.id_actual = 'pivot'
          """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
    df_metricas_indicador = spark.sql(sql)

    #\.alias('spe')).filter("id_hierarquia='SPE' ")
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
                    ,'Realizado' cenario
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

# COMMAND ----------

def ingest_qualidade_agua(ano):
    
    sql = ("""
            select distinct a.id_metrica, b.cd_metrica, a.id_apex as businesskey_metric, produto
            from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
            inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
            on a.id_metrica = b.id_metrica
            where id_actual = 'bi_qualidade'
          """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
    df_metricas_indicador = spark.sql(sql)
    df_metricas_indicador.createOrReplaceTempView ('df_kpi')  
  
    
    df_qualid = spark.read.table("ref_engenharia.qualidade_produto_resultado_mensal")

    df_qualid = spark.read.table("ref_engenharia.qualidade_produto_resultado_mensal")\
                     .select( col('data_referencia').alias('periodo')
                             ,col('id_unidade').alias('cod_spe_qa')
                             ,col('indice_conformidade_agua_quantidade').alias('qtd_agua_conf')
                             ,col('indice_conformidade_agua_quantidade_nao_conforme').alias('qtd_agua_nconf')
                             ,col('indice_monitoramento_agua_quantidade_realizado').alias('ind_mon_agua_real')
                             ,col('indice_monitoramento_agua_quantidade_previsto').alias('ind_mon_agua_prev')
                            )


    df_spe  = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))).select('id_spe',col('nom_spe').alias('spe'),'cod_spe_qa','spe_qa').filter("id_hierarquia in (3,4) and ativo='Sim'")
    df_spe.createOrReplaceTempView ('df_spe')

    df_qualid = df_qualid.withColumn( 'cd_metrica' , lit(27) )
    df_qualid = df_qualid.withColumn( 'id_periodo_ano_mes' , date_format( df_qualid.periodo , 'yyyyMM' ).cast('int') )
    df_qualid = df_qualid.withColumn( 'id_periodo_ano' , date_format( df_qualid.periodo , 'yyyy' ).cast('int') )
   
    
    df_qualid.createOrReplaceTempView ('df_qualid')
    
    

    sql = """
              select a.periodo
                    ,a.id_periodo_ano_mes
                    ,a.id_periodo_ano
                    ,c.id_spe
                    ,c.spe
                    ,a.cd_metrica businesskey_metric
                    ,a.cd_metrica
                    ,'Realizado' cenario     
                    ,'Mês' periodicidade
                    ,'qualidade' origem
                    ,(sum(
                        if(ind_mon_agua_real > ind_mon_agua_prev,ind_mon_agua_prev,ind_mon_agua_real)
                        ) / sum(ind_mon_agua_prev)) * ((sum(qtd_agua_conf)-sum(qtd_agua_nconf))/sum(qtd_agua_conf)) valor
              from df_qualid a
              inner join df_kpi b
              on a.cd_metrica = b.cd_metrica
              inner join df_spe c
              on a.cod_spe_qa = c.cod_spe_qa 
              where id_periodo_ano = {p_ano}
              group by 
                     a.periodo
                    ,a.id_periodo_ano_mes
                    ,a.id_periodo_ano
                    ,c.id_spe
                    ,c.spe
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

# COMMAND ----------

def ingest_qualidade_esgoto(ano):
  
    sql = ("""
            select distinct a.id_metrica, b.cd_metrica, a.id_apex as businesskey_metric, produto
            from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
            inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
            on a.id_metrica = b.id_metrica
            where id_actual = 'bi_qualidade'
          """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
    df_metricas_indicador = spark.sql(sql)
    df_metricas_indicador.createOrReplaceTempView ('df_kpi')
    
  
    df_qualid = spark.read.table("ref_engenharia.qualidade_produto_resultado_mensal")

    df_qualid = spark.read.table("ref_engenharia.qualidade_produto_resultado_mensal")\
                     .select( col('data_referencia').alias('periodo')
                             ,col('id_unidade').alias('cod_spe_qa')
                             ,col('indice_conformidade_esgoto_quantidade').alias('qtd_esgoto_conf')
                             ,col('indice_conformidade_esgoto_quantidade_nao_conforme').alias('qtd_esgoto_nconf')
                             ,col('indice_monitoramento_esgoto_quantidade_realizado').alias('ind_mon_esgoto_real')
                             ,col('indice_monitoramento_esgoto_quantidade_previsto').alias('ind_mon_esgoto_prev')
                            )

    df_spe  = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))).select('id_spe',col('nom_spe').alias('spe'),'cod_spe_qa','spe_qa').filter("id_hierarquia in (3,4) and ativo='Sim'")
    df_spe.createOrReplaceTempView ('df_spe')

    df_qualid = df_qualid.withColumn( 'cd_metrica' , lit(28) )
    df_qualid = df_qualid.withColumn( 'id_periodo_ano_mes' , date_format( df_qualid.periodo , 'yyyyMM' ).cast('int') )
    df_qualid = df_qualid.withColumn( 'id_periodo_ano' , date_format( df_qualid.periodo , 'yyyy' ).cast('int') )
    df_qualid.createOrReplaceTempView ('df_qualid')

    sql = """
              select a.periodo
                    ,a.id_periodo_ano_mes
                    ,a.id_periodo_ano
                    ,c.id_spe
                    ,c.spe
                    ,a.cd_metrica businesskey_metric
                    ,a.cd_metrica
                    ,1 id_cenario
                    ,'Realizado' cenario     
                    ,'Mês' periodicidade
                    ,'qualidade' origem
                    ,(sum(
                        if(ind_mon_esgoto_real > ind_mon_esgoto_prev,ind_mon_esgoto_prev,ind_mon_esgoto_real)
                        ) / sum(ind_mon_esgoto_prev)) * ((sum(qtd_esgoto_conf)-sum(qtd_esgoto_nconf))/sum(qtd_esgoto_conf)) valor
              from df_qualid a
              inner join df_kpi b
              on a.cd_metrica = b.cd_metrica
              inner join df_spe c
              on a.cod_spe_qa = c.cod_spe_qa 
              where id_periodo_ano = {p_ano}
              group by 
                     a.periodo
                    ,a.id_periodo_ano_mes
                    ,a.id_periodo_ano
                    ,c.id_spe
                    ,c.spe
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
                       ,'valor' )  
    return df_gd

# COMMAND ----------

def ingest_rh(ano):

    sql = ("""
            select distinct a.id_metrica, b.cd_metrica, a.id_apex as businesskey_metric, produto
            from __TOP_KPI_TRUSTED_DATABASE__.metricas_indicador a
            inner join __TOP_KPI_TRUSTED_DATABASE__.metricas b
            on a.id_metrica = b.id_metrica
            where id_actual = 'rh'
          """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))
    df_metricas_indicador = spark.sql(sql)
    df_metricas_indicador.createOrReplaceTempView ('df_kpi') 

    sql = ("""
            select 
                 to_date(a.chavedata,'yyyyMMdd') as periodo
                ,a.ano || a.mes as id_periodo_ano_mes
                ,a.ano as id_periodo_ano
                ,b.id_spe
                ,b.nom_spe as spe
                ,103 businesskey_metric
                ,103 cd_metrica
                ,1 id_cenario
                ,'Realizado' cenario     
                ,'Mês' periodicidade
                ,'rh' origem
                ,a.qt_func as valor  
            from ref_rh.headcount a
            left join __TOP_KPI_TRUSTED_DATABASE__.spe b
            on a.descricao_ue = b.spe_adp
            where a.ano = {p_ano} and a.considerar = "sim"
            union all
            select 
                 to_date(a.chavedata,'yyyyMMdd') as periodo
                ,a.ano || a.mes as id_periodo_ano_mes
                ,a.ano as id_periodo_ano
                ,b.id_spe
                ,b.nom_spe as spe
                ,101 businesskey_metric
                ,101 cd_metrica
                ,1 id_cenario
                ,'Realizado' cenario     
                ,'Mês' periodicidade
                ,'rh' origem
                ,a.qt_admitidos as valor
            from ref_rh.headcount a
            left join __TOP_KPI_TRUSTED_DATABASE__.spe b
            on a.descricao_ue = b.spe_adp
            where a.ano = {p_ano} and a.considerar = "sim"
            union all 
            select 
                 to_date(a.chavedata,'yyyyMMdd') as periodo
                ,a.ano || a.mes as id_periodo_ano_mes
                ,a.ano as id_periodo_ano
                ,b.id_spe
                ,b.nom_spe as spe
                ,102 businesskey_metric
                ,102 cd_metrica
                ,1 id_cenario
                ,'Realizado' cenario     
                ,'Mês' periodicidade
                ,'rh' origem
                ,a.qt_desligados as valor
            from ref_rh.headcount a
            left join __TOP_KPI_TRUSTED_DATABASE__.spe b
            on a.descricao_ue = b.spe_adp
            where a.ano = {p_ano} and a.considerar = "sim"
            union all
            select 
                 to_date(a.chavedata,'yyyyMMdd') as periodo
                ,a.ano || a.mes as id_periodo_ano_mes
                ,a.ano as id_periodo_ano
                ,b.id_spe
                ,b.nom_spe as spe
                ,104 businesskey_metric
                ,104 cd_metrica
                ,1 id_cenario
                ,'Realizado' cenario     
                ,'Mês' periodicidade
                ,'rh' origem
                ,a.qt_func as valor
            from ref_rh.headcount a
            left join __TOP_KPI_TRUSTED_DATABASE__.spe b
            on a.descricao_ue = b.spe_adp
            where a.ano = {p_ano} and a.considerar = "sim" and a.sexo = 'Feminino'
            union all
            select 
                 to_date(a.chavedata,'yyyyMMdd') as periodo
                ,a.ano || a.mes as id_periodo_ano_mes
                ,a.ano as id_periodo_ano
                ,b.id_spe
                ,b.nom_spe as spe
                ,105 businesskey_metric
                ,105 cd_metrica
                ,1 id_cenario
                ,'Realizado' cenario     
                ,'Mês' periodicidade
                ,'rh' origem
                ,a.qt_func as valor
            from ref_rh.headcount a
            left join __TOP_KPI_TRUSTED_DATABASE__.spe b
            on a.descricao_ue = b.spe_adp
            where a.ano = {p_ano} and a.considerar = "sim" and a.sexo = 'Feminino' and a.lideranca_genero = 'Sim'
            union all
            select 
                 to_date(a.chavedata,'yyyyMMdd') as periodo
                ,a.ano || a.mes as id_periodo_ano_mes
                ,a.ano as id_periodo_ano
                ,b.id_spe
                ,b.nom_spe as spe
                ,106 businesskey_metric
                ,106 cd_metrica
                ,1 id_cenario
                ,'Realizado' cenario     
                ,'Mês' periodicidade
                ,'rh' origem
                ,a.qt_func as valor
            from ref_rh.headcount a
            left join __TOP_KPI_TRUSTED_DATABASE__.spe b
            on a.descricao_ue = b.spe_adp
            where a.ano = {p_ano} and a.considerar = "sim" and a.raca = 'Pretos e Pardos and a.lideranca = 'Sim'
          """.replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)).format(p_ano = ano)
    df_main = spark.sql(sql)
    df_main.createOrReplaceTempView ('df_main')       

    sql = """
          select 
               periodo
              ,id_periodo_ano_mes
              ,id_periodo_ano
              ,periodicidade
              ,cenario
              ,id_spe
              ,spe
              ,businesskey_metric
              ,cd_metrica
              ,origem
              ,valor
          from df_main a
          inner join df_kpi b
          on a.cd_metrica = b.cd_metrica    
          """
    df_gd = spark.sql(df_gd)
    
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

def ingest_calculated_horas(ano):
    df_spe =       spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.spe".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE))).select('id_spe',col('nom_spe').alias('spe')).filter("id_hierarquia in (3,4) and ativo='Sim'")
    df_spe.createOrReplaceTempView ('df_spe')
    
    # Filtra como base Economia_Ativa_A, para ter a mesma relação de periodo.
    df_apex = spark.read.table(("__TOP_KPI_TRUSTED_DATABASE__.apex_acompanhamento_status".replace('__TOP_KPI_TRUSTED_DATABASE__', TRUSTED_DATABASE)))\
                 .select( col('periodo')
                         ,col('id').alias('businesskey_metric')
                         ,col('cenario').alias('id_cenario')
                         ,col('data_execucao'))\
                .filter('id_cenario = 2 and id = 488')
    df_apex = df_apex.withColumn( 'id_periodo_ano_mes' , date_format( df_apex.periodo , 'yyyyMM' ).cast('int') )
    df_apex = df_apex.withColumn( 'id_periodo_ano' , date_format( df_apex.periodo , 'yyyy' ).cast('int') )
    df_apex = df_apex.withColumn( 'periodicidade' , lit('Mes') )
    df_apex.createOrReplaceTempView ('df_apex')
    
    sql = """
           select 
                 a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,'Mês' periodicidade
                ,c.id_spe
                ,c.spe
                ,'Horas Trabalhadas' businesskey_metric
                ,'73' cd_metrica
                ,a.id_cenario
                ,'Realizado' cenario     
                ,'calculado' origem
                ,date_format(last_day(a.periodo),'dd')*24  valor
          from df_apex a
          inner join df_spe c
          where id_periodo_ano = {p_ano}
          group by 
                 a.periodo
                ,a.id_periodo_ano_mes
                ,a.id_periodo_ano
                ,c.id_spe
                ,c.spe
                ,a.id_cenario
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
                       ,'valor' )  
    return df_gd

