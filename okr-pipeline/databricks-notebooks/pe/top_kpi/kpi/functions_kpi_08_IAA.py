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

def IAA(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):

      #SPE Mes
      df_IAA = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('45').alias('vr_PAA') 
                                                ,col('46').alias('vr_PCA') 
                                                )
      #SPE Acumulado
      df_IAA_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')           
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('45').alias('vr_PAA') 
                                                ,col('46').alias('vr_PCA') 
                                                              )
      #Regional Mes
      df_IAA_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')
                                                      ,col('45').alias('vr_PAA') 
                                                      ,col('46').alias('vr_PCA') 
                                                      )

      #Regional Acumulado
      df_IAA_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao')
                                                                ,col('45').alias('vr_PAA') 
                                                                ,col('46').alias('vr_PCA') 
                                                                )
      
      # Pegando a flag acumulado da guia de forma dinamica
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=8")
      df_IAA_reg               = df_IAA_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_IAA_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_IAA_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=8")
      df_IAA_reg_acum          = df_IAA_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_IAA_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_IAA_reg_acum.tip_agg)


      df_IAA_main = df_IAA.union(df_IAA_acum_spe)\
                          .union(df_IAA_reg)\
                          .union(df_IAA_reg_acum)
      df_IAA_main = df_IAA_main.withColumn( 'id_indicador' , lit(8) )

      df_IAA_main = df_IAA_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_PAA') 
                                                  ,col('vr_PCA')  )\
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
                                          .agg( sum('vr_PAA').alias('vr_PAA')
                                               ,sum('vr_PCA').alias('vr_PCA')
                                               ,when(sum('vr_PAA') / sum('vr_PCA')>1,1.0).otherwise(sum('vr_PAA') / sum('vr_PCA')).alias('valor')
                                              )
  
      df_IAA_main = df_IAA_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')
      return df_IAA_main

# COMMAND ----------


