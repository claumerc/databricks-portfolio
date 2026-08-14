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

def Tarifa_Media(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      #SPE Mes
      df_Tarifa_Media = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')       
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('6').alias('vr_RMF') 
                                                ,col('7').alias('vr_Volume_Faturado_A') 
                                                ,col('8').alias('vr_Volume_Faturado_E')
                                                )

      #SPE Acumulado
      df_Tarifa_Media_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                              ,col('id_periodo_ano_mes')
                                                              ,col('id_periodo_ano')
                                                              ,col('periodicidade')
                                                              ,col('cenario')
                                                              ,col('participacao')       
                                                              ,col('id_spe')
                                                              ,col('inflacao')
                                                              ,col('6').alias('vr_RMF') 
                                                              ,col('7').alias('vr_Volume_Faturado_A') 
                                                              ,col('8').alias('vr_Volume_Faturado_E')
                                                              )
      #Regional Mes
      df_Tarifa_Media_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')      
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')     
                                                      ,col('6').alias('vr_RMF') 
                                                      ,col('7').alias('vr_Volume_Faturado_A') 
                                                      ,col('8').alias('vr_Volume_Faturado_E')
                                                      )

      #Regional Acumulado
      df_Tarifa_Media_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')      
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao')     
                                                                ,col('6').alias('vr_RMF') 
                                                                ,col('7').alias('vr_Volume_Faturado_A') 
                                                                ,col('8').alias('vr_Volume_Faturado_E')
                                                                )

      # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=20")
      df_Tarifa_Media_reg               = df_Tarifa_Media_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_Tarifa_Media_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_Tarifa_Media_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=20")
      df_Tarifa_Media_reg_acum          = df_Tarifa_Media_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_Tarifa_Media_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_Tarifa_Media_reg_acum.tip_agg)
      
      df_Tarifa_Media_main = df_Tarifa_Media.union(df_Tarifa_Media_acum_spe)\
                                                        .union(df_Tarifa_Media_reg)\
                                                        .union(df_Tarifa_Media_reg_acum)
      df_Tarifa_Media_main = df_Tarifa_Media_main.withColumn( 'id_indicador' , lit(20) )

      df_Tarifa_Media_main = df_Tarifa_Media_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')         
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_RMF') 
                                                  ,col('vr_Volume_Faturado_A') 
                                                  ,col('vr_Volume_Faturado_E')  )\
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
                                          .agg( sum('vr_RMF').alias('vr_RMF')
                                               ,sum('vr_Volume_Faturado_A').alias('vr_Volume_Faturado_A')
                                               ,sum('vr_Volume_Faturado_E').alias('vr_Volume_Faturado_E')
                                               , (sum('vr_RMF') / 
                                                 (sum('vr_Volume_Faturado_A') + sum('vr_Volume_Faturado_E'))
                                                 ).alias('valor')
                                              )


      df_Tarifa_Media_main = df_Tarifa_Media_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')          
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')
      return df_Tarifa_Media_main
