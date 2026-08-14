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

def ROE(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      # #SPE Mes
      df_ROE = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao') 
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('66').alias('vr_Net_Income')
                                                ,col('67').alias('vr_Equity') 
                                 )
      

      # #SPE Acumulado
      df_ROE_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao') 
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('66').alias('vr_Net_Income')
                                                ,col('67').alias('vr_Equity')  
                                                              )
      # #Regional Mes
      df_ROE_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao') 
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao') 
                                                      ,col('66').alias('vr_Net_Income')
                                                      ,col('67').alias('vr_Equity') 
                                                      )

      # #Regional Acumulado
      df_ROE_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao') 
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao') 
                                                                ,col('66').alias('vr_Net_Income')
                                                                ,col('67').alias('vr_Equity') 
                                                                )

      
      # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=34")
      df_ROE_reg               = df_ROE_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_ROE_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_ROE_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=34")
      df_ROE_reg_acum          = df_ROE_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_ROE_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_ROE_reg_acum.tip_agg)
      

      df_ROE_main = df_ROE.union(df_ROE_acum_spe)\
                          .union(df_ROE_reg)\
                          .union(df_ROE_reg_acum)
      df_ROE_main = df_ROE_main.withColumn( 'id_indicador' , lit(34) )

      df_ROE_main = df_ROE_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao') 
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_Net_Income')
                                                  ,col('vr_Equity')      )\
                                         .groupBy( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao') 
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao') )\
                                          .agg(  sum('vr_Equity')
                                                ,sum('vr_Net_Income')
                                                ,(sum('vr_Net_Income')/sum('vr_Equity')).alias('valor')
                                              )


      df_ROE_main = df_ROE_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao') 
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')

      return df_ROE_main
