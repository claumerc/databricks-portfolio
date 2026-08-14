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

def QTA(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      # #SPE Mes
      df_QTA = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao') 
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('27').alias('vr_QTA') 
                                 )
      # #SPE Acumulado
      df_QTA_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')            
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('27').alias('vr_QTA')
                                                              )
      # #Regional Mes
      df_QTA_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao') 
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')
                                                      ,col('27').alias('vr_QTA')
                                                      )

      # #Regional Acumulado
      df_QTA_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao') 
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao')
                                                                ,col('27').alias('vr_QTA')
                                                                )

      
      # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=22")
      df_QTA_reg               = df_QTA_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_QTA_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_QTA_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=22")
      df_QTA_reg_acum          = df_QTA_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_QTA_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_QTA_reg_acum.tip_agg)

      df_QTA_main = df_QTA.union(df_QTA_acum_spe)\
                          .union(df_QTA_reg)\
                          .union(df_QTA_reg_acum)
      df_QTA_main = df_QTA_main.withColumn( 'id_indicador' , lit(22) )

      df_QTA_main = df_QTA_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao') 
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_QTA')  )\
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
                                          .agg( sum('vr_QTA').alias('valor')
                                              )


      df_QTA_main = df_QTA_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao') 
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')

      return df_QTA_main
