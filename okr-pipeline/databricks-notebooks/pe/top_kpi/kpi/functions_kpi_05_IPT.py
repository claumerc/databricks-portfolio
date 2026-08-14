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

def IPD(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):

      #SPE Mes
      #Volume Total das Perdas de Água [ID 176] / Volume de Entrada no Sistema [ID 162] * 100
      df_IPD = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('122').alias('vr_TPA') 
                                                ,col('123').alias('vr_VES')                                                 
                                                )
      #SPE Acumulado
      df_IPD_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                              ,col('id_periodo_ano_mes')
                                                              ,col('id_periodo_ano')
                                                              ,col('periodicidade')
                                                              ,col('cenario')
                                                              ,col('participacao')
                                                              ,col('id_spe')
                                                              ,col('inflacao')
                                                              ,col('122').alias('vr_TPA') 
                                                              ,col('123').alias('vr_VES')
                                                              )
      #Regional Mes
      df_IPD_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')
                                                      ,col('id_spe')
                                                      ,col('tip_agg') 
                                                      ,col('inflacao')
                                                      ,col('122').alias('vr_TPA') 
                                                      ,col('123').alias('vr_VES')
                                                      )

      #Regional Acumulado
      df_IPD_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao')
                                                                ,col('122').alias('vr_TPA') 
                                                                ,col('123').alias('vr_VES')
                                                                )
      
       # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg') 
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=5")
      df_IPD_reg               = df_IPD_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_IPD_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_IPD_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=5")
      df_IPD_reg_acum          = df_IPD_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_IPD_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_IPD_reg_acum.tip_agg)


      df_IPD_main = df_IPD.union(df_IPD_acum_spe)\
                                                        .union(df_IPD_reg)\
                                                        .union(df_IPD_reg_acum)
      df_IPD_main = df_IPD_main.withColumn( 'id_indicador' , lit(5) )
    #Volume Total das Perdas de Água [ID 176] / Volume de Entrada no Sistema [ID 162] * 100
      df_IPD_main = df_IPD_main.select ( col('periodo')
                                                                      ,col('id_periodo_ano_mes')
                                                                      ,col('id_periodo_ano')
                                                                      ,col('periodicidade')
                                                                      ,col('cenario')
                                                                      ,col('participacao')
                                                                      ,col('id_spe')
                                                                      ,col('id_indicador')
                                                                      ,col('inflacao')
                                                                      ,col('vr_TPA') 
                                                                      ,col('vr_VES') 
                                                                        )\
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
                                                              .agg( sum('vr_TPA').alias('vr_TPA')
                                                                   ,sum('vr_VES').alias('vr_VES')
                                                                   ,(sum('vr_TPA')  
                                                                     / (sum('vr_VES')*100 )).alias('valor')
                                                                   )



      df_IPD_main = df_IPD_main.select(col('periodo')
                                                                    ,col('id_periodo_ano_mes')
                                                                    ,col('id_periodo_ano')
                                                                    ,col('periodicidade')
                                                                    ,col('cenario')
                                                                    ,col('participacao')  
                                                                    ,col('id_spe')
                                                                    ,col('id_indicador')
                                                                    ,col('inflacao')
                                                                    ,col('valor')).filter('valor is not null')
      return df_IPD_main

# COMMAND ----------


