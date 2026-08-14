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

def FEC_Agua(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):

      #SPE Mes
      df_FEC_Agua = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')  
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('4').alias('vr_EA') 
                                                ,col('37').alias('vr_QPA') 
                                                ,col('38').alias('vr_QIN')
                                                )

      #SPE Acumulado
      df_FEC_Agua_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                              ,col('id_periodo_ano_mes')
                                                              ,col('id_periodo_ano')
                                                              ,col('periodicidade')
                                                              ,col('cenario')
                                                              ,col('participacao')  
                                                              ,col('id_spe')
                                                              ,col('inflacao')
                                                              ,col('4').alias('vr_EA') 
                                                              ,col('37').alias('vr_QPA') 
                                                              ,col('38').alias('vr_QIN')
                                                              )
      #Regional Mes
      df_FEC_Agua_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao') 
                                                      ,col('id_spe')
                                                      ,col('tip_agg')  
                                                      ,col('inflacao')
                                                      ,col('4').alias('vr_EA') 
                                                      ,col('37').alias('vr_QPA') 
                                                      ,col('38').alias('vr_QIN')
                                                      )  

      #Regional Acumulado
      df_FEC_Agua_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao') 
                                                                ,col('id_spe')
                                                                ,col('tip_agg') 
                                                                ,col('inflacao') 
                                                                ,col('4').alias('vr_EA') 
                                                                ,col('37').alias('vr_QPA') 
                                                                ,col('38').alias('vr_QIN')
                                                                )


      # Pegando a flag acumulado da guia de forma dinamica
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=7")
      df_FEC_Agua_reg               = df_FEC_Agua_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_FEC_Agua_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_FEC_Agua_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=7")
      df_FEC_Agua_reg_acum          = df_FEC_Agua_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_FEC_Agua_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_FEC_Agua_reg_acum.tip_agg)
      
      df_FEC_Agua_main = df_FEC_Agua.union(df_FEC_Agua_acum_spe)\
                                                        .union(df_FEC_Agua_reg)\
                                                        .union(df_FEC_Agua_reg_acum)
      df_FEC_Agua_main = df_FEC_Agua_main.withColumn( 'id_indicador' , lit(7) )

      df_FEC_Agua_main = df_FEC_Agua_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_EA') 
                                                  ,col('vr_QPA') 
                                                  ,col('vr_QIN')  )\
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
                                          .agg( sum('vr_EA').alias('vr_EA')
                                               ,sum('vr_QPA').alias('vr_QPA')
                                               ,sum('vr_QIN').alias('vr_QIN')
                                               ,( (sum('vr_QPA') + sum('vr_QIN'))
                                                 / (sum('vr_EA')*100 )
                                                ).alias('valor')
                                              )


      df_FEC_Agua_main = df_FEC_Agua_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao') 
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')
      return df_FEC_Agua_main

# COMMAND ----------


