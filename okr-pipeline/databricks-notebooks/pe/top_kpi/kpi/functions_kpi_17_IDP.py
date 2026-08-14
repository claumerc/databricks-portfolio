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

def IDP(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      # #SPE Mes
      df_IDP = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao') 
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('44').alias('vr_QDP') 
                                                ,col('52').alias('vr_QDT') 
                                 )
      # # #SPE Acumulado
      df_IDP_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')            
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('44').alias('vr_QDP') 
                                                ,col('52').alias('vr_QDT') 
                                                              )
      # # #Regional Mes
      df_IDP_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao') 
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')
                                                      ,col('44').alias('vr_QDP') 
                                                      ,col('52').alias('vr_QDT') 
                                                      )

      # # #Regional Acumulado
      df_IDP_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')  
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao')
                                                                ,col('44').alias('vr_QDP') 
                                                                ,col('52').alias('vr_QDT') 
                                                                ) 


       # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=17")
      df_IDP_reg               = df_IDP_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_IDP_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_IDP_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=17")
      df_IDP_reg_acum          = df_IDP_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_IDP_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_IDP_reg_acum.tip_agg)
      
      df_IDP_main = df_IDP.union(df_IDP_acum_spe)\
                          .union(df_IDP_reg)\
                          .union(df_IDP_reg_acum)
      df_IDP_main = df_IDP_main.withColumn( 'id_indicador' , lit(17) )

      df_IDP_main = df_IDP_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')  
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_QDP') 
                                                  ,col('vr_QDT')  )\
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
                                          .agg( sum('vr_QDP').alias('vr_QDP')
                                               ,sum('vr_QDT').alias('vr_QDT')
                                               ,(sum('vr_QDP')/ sum('vr_QDT') 
                                                ).alias('valor')
                                              )


      df_IDP_main = df_IDP_main.select(col('periodo')
                                                 ,col('id_periodo_ano_mes')
                                                 ,col('id_periodo_ano')
                                                 ,col('periodicidade')
                                                 ,col('cenario')
                                                 ,col('participacao') 
                                                 ,col('id_spe')
                                                 ,col('id_indicador')
                                                 ,col('inflacao')
                                                 ,col('valor')).filter('valor is not null')
      return df_IDP_main
