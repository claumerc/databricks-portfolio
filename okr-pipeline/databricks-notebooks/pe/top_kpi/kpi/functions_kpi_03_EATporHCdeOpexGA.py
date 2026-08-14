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

def EATporHCdeOpexGA(df_spe, df_spe_acum, df_hier, df_hier_acum):

      #SPE Mes
      df_EATporHCdeOpexGA = df_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')     
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('113').alias('vr_eaa') 
                                                ,col('114').alias('vr_eae') 
                                                ,col('15').alias('vr_hc_o') 
                                                ,col('16').alias('vr_hc_g')
                                                )
      #SPE Acumulado
      df_EATporHCdeOpexGA_acum_spe = df_spe_acum.na.fill(0).select(col('periodo')
                                                              ,col('id_periodo_ano_mes')
                                                              ,col('id_periodo_ano')
                                                              ,col('periodicidade')
                                                              ,col('cenario')
                                                              ,col('participacao')    
                                                              ,col('id_spe')
                                                              ,col('inflacao')
                                                              ,col('113').alias('vr_eaa') 
                                                              ,col('114').alias('vr_eae') 
                                                              ,col('15').alias('vr_hc_o') 
                                                              ,col('16').alias('vr_hc_g')
                                                              )
      #Regional Mes
      df_EATporHCdeOpexGA_reg =  df_hier.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')     
                                                      ,col('id_spe')
                                                      ,col('tip_agg') 
                                                      ,col('inflacao')    
                                                      ,col('113').alias('vr_eaa') 
                                                      ,col('114').alias('vr_eae') 
                                                      ,col('15').alias('vr_hc_o') 
                                                      ,col('16').alias('vr_hc_g')
                                                      )

      #Regional Acumulado
      df_EATporHCdeOpexGA_reg_acum =  df_hier_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')     
                                                                ,col('id_spe')
                                                                ,col('tip_agg')     
                                                                ,col('inflacao')
                                                                ,col('113').alias('vr_eaa') 
                                                                ,col('114').alias('vr_eae') 
                                                                ,col('15').alias('vr_hc_o') 
                                                                ,col('16').alias('vr_hc_g')
                                                                )

      
      # Pegando a flag acumulado da guia de forma dinamica
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=3")
      df_EATporHCdeOpexGA_reg = df_EATporHCdeOpexGA_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_EATporHCdeOpexGA_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_EATporHCdeOpexGA_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=3")
      df_EATporHCdeOpexGA_reg_acum = df_EATporHCdeOpexGA_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_EATporHCdeOpexGA_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_EATporHCdeOpexGA_reg_acum.tip_agg)
      

      df_EATporHCdeOpexGA_main = df_EATporHCdeOpexGA.union(df_EATporHCdeOpexGA_acum_spe)\
                                                        .union(df_EATporHCdeOpexGA_reg)\
                                                        .union(df_EATporHCdeOpexGA_reg_acum)
      df_EATporHCdeOpexGA_main = df_EATporHCdeOpexGA_main.withColumn( 'id_indicador' , lit(3) )

      df_EATporHCdeOpexGA_main = df_EATporHCdeOpexGA_main.select ( col('periodo')
                                                                      ,col('id_periodo_ano_mes')
                                                                      ,col('id_periodo_ano')
                                                                      ,col('periodicidade')
                                                                      ,col('cenario')
                                                                      ,col('participacao')
                                                                      ,col('id_spe')
                                                                      ,col('id_indicador')
                                                                      ,col('inflacao')
                                                                      ,col('vr_eaa') 
                                                                      ,col('vr_eae') 
                                                                      ,col('vr_hc_o') 
                                                                      ,col('vr_hc_g') )\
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
                                                              .agg( sum('vr_eaa').alias('vr_eaa')
                                                                   ,sum('vr_eae').alias('vr_eae')
                                                                   ,sum('vr_hc_o').alias('vr_hc_o')
                                                                   ,sum('vr_hc_g').alias('vr_eae')
                                                                   ,( (sum('vr_eaa')+sum('vr_eae')) / 
                                                                      (sum('vr_hc_o')+sum('vr_hc_g'))
                                                                     ).alias('valor')
                                                                 )

      df_EATporHCdeOpexGA_main = df_EATporHCdeOpexGA_main.select(col('periodo')
                                                                    ,col('id_periodo_ano_mes')
                                                                    ,col('id_periodo_ano')
                                                                    ,col('periodicidade')
                                                                    ,col('cenario')
                                                                    ,col('participacao')
                                                                    ,col('id_spe')
                                                                    ,col('id_indicador')
                                                                    ,col('inflacao')
                                                                    ,col('valor')).filter('valor is not null')
      return df_EATporHCdeOpexGA_main
