# Databricks notebook source
import sys
import logging
from pyspark.sql.window import Window
from pyspark.sql.types import LongType
from pyspark.sql.functions import *
from datetime import date, datetime
import re
spark.catalog.clearCache()
import pandas as pd

# COMMAND ----------

def TG(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      #SPE Mes
      df_DiasPerd = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')   
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('23').alias('vr_DiasPerdidos') 
                                                ,col('22').alias('vr_HR_Trab')  
                                 )
      #SPE Acumulado
      df_DiasPerd_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')                 
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('23').alias('vr_DiasPerdidos')
                                                ,col('22').alias('vr_HR_Trab')      
                                                              )
      #Regional Mes
      df_DiasPerd_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')  
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')  
                                                      ,col('23').alias('vr_DiasPerdidos')
                                                      ,col('22').alias('vr_HR_Trab') 
                                                      )

      #Regional Acumulado
      df_DiasPerd_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')  
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao')  
                                                                ,col('23').alias('vr_DiasPerdidos')
                                                                ,col('22').alias('vr_HR_Trab') 
                                                                )
      
       # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=26")
      df_DiasPerd_reg               = df_DiasPerd_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_DiasPerd_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_DiasPerd_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=26")
      df_DiasPerd_reg_acum          = df_DiasPerd_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_DiasPerd_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_DiasPerd_reg_acum.tip_agg)



      df_DiasPerd_main = df_DiasPerd.union(df_DiasPerd_acum_spe)\
                          .union(df_DiasPerd_reg)\
                          .union(df_DiasPerd_reg_acum)
      df_DiasPerd_main = df_DiasPerd_main.withColumn( 'id_indicador' , lit(26) )

      df_DiasPerd_main = df_DiasPerd_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao') 
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_DiasPerdidos')
                                                  ,col('vr_HR_Trab'))\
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
                                          .agg( sum('vr_DiasPerdidos')
                                               ,sum('vr_HR_Trab')
                                               ,((sum('vr_DiasPerdidos')/sum('vr_HR_Trab') )*1000000).alias('valor_sem_round')
                                               ,round(((sum('vr_DiasPerdidos')/sum('vr_HR_Trab') )*1000000),0).alias('valor')
                                              )

      df_DiasPerd_main = df_DiasPerd_main.select(col('periodo')
                                                 ,col('id_periodo_ano_mes')
                                                 ,col('id_periodo_ano')
                                                 ,col('periodicidade')
                                                 ,col('cenario')
                                                 ,col('participacao') 
                                                 ,col('id_spe')
                                                 ,col('id_indicador')
                                                 ,col('inflacao')
                                                 ,col('valor')).filter('valor is not null')
      return df_DiasPerd_main
