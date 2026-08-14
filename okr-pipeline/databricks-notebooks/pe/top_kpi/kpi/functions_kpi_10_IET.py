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

def IET(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      #SPE Mes
      df_IET = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('47').alias('vr_PCE') 
                                                ,col('49').alias('vr_PET') 
                                 )
      #SPE Acumulado
      df_IET_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')           
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('47').alias('vr_PCE') 
                                                ,col('49').alias('vr_PET') 
                                                              )
      #Regional Mes
      df_IET_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')
                                                      ,col('47').alias('vr_PCE') 
                                                      ,col('49').alias('vr_PET') 
                                                      )
      #Regional Acumulado
      df_IET_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao') 
                                                                ,col('id_spe')
                                                                ,col('tip_agg') 
                                                                ,col('inflacao')
                                                                ,col('47').alias('vr_PCE') 
                                                                ,col('49').alias('vr_PET') 
                                                                )
  
  
       # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=10")
      df_IET_reg               = df_IET_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_IET_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_IET_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=10")
      df_IET_reg_acum          = df_IET_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_IET_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_IET_reg_acum.tip_agg)

      df_IET_main = df_IET.union(df_IET_acum_spe)\
                          .union(df_IET_reg)\
                          .union(df_IET_reg_acum)
      df_IET_main = df_IET_main.withColumn( 'id_indicador' , lit(10) )

      df_IET_main = df_IET_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')  
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_PCE') 
                                                  ,col('vr_PET')  )\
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
                                          .agg( sum('vr_PCE').alias('vr_PCE')
                                               ,sum('vr_PET').alias('vr_PET')
                                               ,when(sum('vr_PET') / sum('vr_PCE')>1,1.0).otherwise(sum('vr_PET') / sum('vr_PCE')).alias('valor')
                                              )


      df_IET_main = df_IET_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')

      return df_IET_main
