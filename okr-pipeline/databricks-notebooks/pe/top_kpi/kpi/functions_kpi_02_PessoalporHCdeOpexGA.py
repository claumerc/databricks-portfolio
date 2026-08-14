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

def PessoalporHCdeOpexGA(df_spe, df_spe_acum, df_hier, df_hier_acum):

      #SPE Mes
      df_PessoalporHCdeOpexGA = df_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')         
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('14').alias('cust_pess')
                                                ,col('15').alias('hc_opex') 
                                                ,col('16').alias('hc_ga') 
                                                )
      #SPE Acumulado
      df_PessoalporHCdeOpexGA_acum_spe = df_spe_acum.na.fill(0).select(col('periodo')
                                                              ,col('id_periodo_ano_mes')
                                                              ,col('id_periodo_ano')
                                                              ,col('periodicidade')
                                                              ,col('cenario')
                                                              ,col('participacao')         
                                                              ,col('id_spe')
                                                              ,col('inflacao')
                                                              ,col('14').alias('cust_pess')
                                                              ,col('15').alias('hc_opex') 
                                                              ,col('16').alias('hc_ga') 
                                                              )
      #Regional Mes
      df_PessoalporHCdeOpexGA_reg =  df_hier.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')         
                                                      ,col('id_spe')
                                                      ,col('tip_agg')     
                                                      ,col('inflacao')    
                                                      ,col('14').alias('cust_pess')
                                                      ,col('15').alias('hc_opex') 
                                                      ,col('16').alias('hc_ga') 
                                                      )

      #Regional Acumulado
      df_PessoalporHCdeOpexGA_reg_acum =  df_hier_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')         
                                                                ,col('id_spe')
                                                                ,col('tip_agg')   
                                                                ,col('inflacao')      
                                                                ,col('14').alias('cust_pess')
                                                                ,col('15').alias('hc_opex') 
                                                                ,col('16').alias('hc_ga') 
                                                                )
      
      # Pegando a flag acumulado da guia de forma dinamica
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=2")
      df_PessoalporHCdeOpexGA_reg = df_PessoalporHCdeOpexGA_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_PessoalporHCdeOpexGA_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_PessoalporHCdeOpexGA_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=2")
      df_PessoalporHCdeOpexGA_reg_acum = df_PessoalporHCdeOpexGA_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_PessoalporHCdeOpexGA_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_PessoalporHCdeOpexGA_reg_acum.tip_agg)


      df_PessoalporHCdeOpexGA_main = df_PessoalporHCdeOpexGA.union(df_PessoalporHCdeOpexGA_acum_spe)\
                                                        .union(df_PessoalporHCdeOpexGA_reg)\
                                                        .union(df_PessoalporHCdeOpexGA_reg_acum)
      df_PessoalporHCdeOpexGA_main = df_PessoalporHCdeOpexGA_main.withColumn( 'id_indicador' , lit(2) )

      df_PessoalporHCdeOpexGA_main = df_PessoalporHCdeOpexGA_main.select ( col('periodo')
                                                                      ,col('id_periodo_ano_mes')
                                                                      ,col('id_periodo_ano')
                                                                      ,col('periodicidade')
                                                                      ,col('cenario')
                                                                      ,col('participacao')    
                                                                      ,col('id_spe')
                                                                      ,col('id_indicador')
                                                                      ,col('inflacao')
                                                                      ,col('cust_pess')
                                                                      ,col('hc_opex') 
                                                                      ,col('hc_ga')  )\
                                                             .groupBy( col('periodo')
                                                                      ,col('id_periodo_ano_mes')
                                                                      ,col('id_periodo_ano')
                                                                      ,col('periodicidade')
                                                                      ,col('cenario')
                                                                      ,col('participacao')
                                                                      ,col('id_spe')
                                                                      ,col('id_indicador')
                                                                      ,col('inflacao')                                                                                                          
                                                                      )\
                                                              .agg( sum('cust_pess').alias('cust_pess')
                                                                   ,sum('hc_opex').alias('hc_opex')
                                                                   ,sum('hc_ga').alias('hc_ga')
                                                                   ,( (sum('cust_pess')) / 
                                                                      (sum('hc_opex')+sum('hc_ga'))
                                                                    ).alias('valor')
                                                                 )

      df_PessoalporHCdeOpexGA_main = df_PessoalporHCdeOpexGA_main.select(col('periodo')
                                                                    ,col('id_periodo_ano_mes')
                                                                    ,col('id_periodo_ano')
                                                                    ,col('periodicidade')
                                                                    ,col('cenario')
                                                                    ,col('participacao')     
                                                                    ,col('id_spe')
                                                                    ,col('id_indicador')
                                                                    ,col('inflacao')
                                                                    ,col('valor'))#.filter('valor is not null')
      return df_PessoalporHCdeOpexGA_main
