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

def Mulheres(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      # #SPE Mes
      df_Mulheres = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('104').alias('vr_Mulheres')      
                                 )
      # #SPE Acumulado
      df_Mulheres_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')              
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('104').alias('vr_Mulheres')
                                                              )
      # #Regional Mes
      df_Mulheres_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')    
                                                      ,col('104').alias('vr_Mulheres')
                                                      )
      # #Regional Acumulado
      df_Mulheres_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao')   
                                                                ,col('104').alias('vr_Mulheres')
                                                                )
      
      
      # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=46")
      df_Mulheres_reg               = df_Mulheres_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_Mulheres_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_Mulheres_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=46")
      df_Mulheres_reg_acum          = df_Mulheres_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_Mulheres_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_Mulheres_reg_acum.tip_agg)


      df_Mulheres_main = df_Mulheres.union(df_Mulheres_acum_spe)\
                          .union(df_Mulheres_reg)\
                          .union(df_Mulheres_reg_acum)
      df_Mulheres_main = df_Mulheres_main.withColumn( 'id_indicador' , lit(46) )

      df_Mulheres_main = df_Mulheres_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_Mulheres')        )\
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
                                          .agg(  sum('vr_Mulheres').alias('vr_Mulheres')
                                                ,sum('vr_Mulheres').alias('valor')
                                              )


      df_Mulheres_main = df_Mulheres_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')

      return df_Mulheres_main
