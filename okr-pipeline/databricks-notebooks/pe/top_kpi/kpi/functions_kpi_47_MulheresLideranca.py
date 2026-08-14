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

def MulheresLideranca(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      # #SPE Mes
      df_MulheresLideranca = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('105').alias('vr_MulheresLideranca')      
                                 )
      # #SPE Acumulado
      df_MulheresLideranca_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')              
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('105').alias('vr_MulheresLideranca')
                                                              )
      # #Regional Mes
      df_MulheresLideranca_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')    
                                                      ,col('105').alias('vr_MulheresLideranca')
                                                      )
      # #Regional Acumulado
      df_MulheresLideranca_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao')   
                                                                ,col('105').alias('vr_MulheresLideranca')
                                                                )
      
      
      # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=47")
      df_MulheresLideranca_reg               = df_MulheresLideranca_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_MulheresLideranca_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_MulheresLideranca_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=47")
      df_MulheresLideranca_reg_acum          = df_MulheresLideranca_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_MulheresLideranca_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_MulheresLideranca_reg_acum.tip_agg)


      df_MulheresLideranca_main = df_MulheresLideranca.union(df_MulheresLideranca_acum_spe)\
                          .union(df_MulheresLideranca_reg)\
                          .union(df_MulheresLideranca_reg_acum)
      df_MulheresLideranca_main = df_MulheresLideranca_main.withColumn( 'id_indicador' , lit(47) )

      df_MulheresLideranca_main = df_MulheresLideranca_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_MulheresLideranca')        )\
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
                                          .agg(  sum('vr_MulheresLideranca').alias('vr_MulheresLideranca')
                                                ,sum('vr_MulheresLideranca').alias('valor')
                                              )


      df_MulheresLideranca_main = df_MulheresLideranca_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')

      return df_MulheresLideranca_main
