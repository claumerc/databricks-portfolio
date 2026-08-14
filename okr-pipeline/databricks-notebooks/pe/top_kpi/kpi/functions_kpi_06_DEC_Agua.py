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

def DEC_Agua(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):

      # #SPE Mes
      df_DEC_Agua = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')  
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('4').alias('vr_EA') 
                                                ,col('35').alias('vr_EPA') 
                                                ,col('36').alias('vr_EIN')
                                                ,col('37').alias('vr_QPA')
                                                ,col('38').alias('vr_QIN')
                                                ,col('39').alias('vr_DPA')
                                                ,col('40').alias('vr_DIN')
                                                ,col('73').alias('vr_NR_HRA_ANO')                                 
                                                )

      # #SPE Acumulado
      df_DEC_Agua_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                              ,col('id_periodo_ano_mes')
                                                              ,col('id_periodo_ano')
                                                              ,col('periodicidade')
                                                              ,col('cenario')
                                                              ,col('participacao')  
                                                              ,col('id_spe')
                                                              ,col('inflacao')
                                                              ,col('4').alias('vr_EA') 
                                                              ,col('35').alias('vr_EPA') 
                                                              ,col('36').alias('vr_EIN')
                                                              ,col('37').alias('vr_QPA')
                                                              ,col('38').alias('vr_QIN')
                                                              ,col('39').alias('vr_DPA')
                                                              ,col('40').alias('vr_DIN')
                                                              ,col('73').alias('vr_NR_HRA_ANO')    
                                                              )
      # #Regional Mes
      df_DEC_Agua_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao') 
                                                      ,col('id_spe')
                                                      ,col('tip_agg')  
                                                      ,col('inflacao')
                                                      ,col('4').alias('vr_EA') 
                                                      ,col('35').alias('vr_EPA') 
                                                      ,col('36').alias('vr_EIN')
                                                      ,col('37').alias('vr_QPA')
                                                      ,col('38').alias('vr_QIN')
                                                      ,col('39').alias('vr_DPA')
                                                      ,col('40').alias('vr_DIN')
                                                      ,col('73').alias('vr_NR_HRA_ANO')    
                                                      )  

      
      # #Regional Acumulado
      df_DEC_Agua_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao') 
                                                                ,col('id_spe')
                                                                ,col('tip_agg')  
                                                                ,col('inflacao')
                                                                ,col('4').alias('vr_EA') 
                                                                ,col('35').alias('vr_EPA') 
                                                                ,col('36').alias('vr_EIN')
                                                                ,col('37').alias('vr_QPA')
                                                                ,col('38').alias('vr_QIN')
                                                                ,col('39').alias('vr_DPA')
                                                                ,col('40').alias('vr_DIN')
                                                                ,col('73').alias('vr_NR_HRA_ANO')    
                                                                )


      # Pegando a flag acumulado da guia de forma dinamica
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=6")
      df_DEC_Agua_reg = df_DEC_Agua_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_DEC_Agua_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_DEC_Agua_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=6")
      df_DEC_Agua_reg_acum = df_DEC_Agua_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_DEC_Agua_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_DEC_Agua_reg_acum.tip_agg)
      
      df_DEC_Agua_main = df_DEC_Agua.union(df_DEC_Agua_acum_spe)\
                                                        .union(df_DEC_Agua_reg)\
                                                        .union(df_DEC_Agua_reg_acum)
      df_DEC_Agua_main = df_DEC_Agua_main.withColumn( 'id_indicador' , lit(6) )

      df_DEC_Agua_main = df_DEC_Agua_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_EA') 
                                                  ,col('vr_EPA') 
                                                  ,col('vr_EIN')
                                                  ,col('vr_QPA')
                                                  ,col('vr_QIN')
                                                  ,col('vr_DPA')
                                                  ,col('vr_DIN')
                                                  ,col('vr_NR_HRA_ANO')   )\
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
                                               ,sum('vr_EPA').alias('vr_EPA')
                                               ,sum('vr_EIN').alias('vr_EIN')
                                               ,sum('vr_QPA').alias('vr_QPA')
                                               ,sum('vr_QIN').alias('vr_QIN')
                                               ,sum('vr_DPA').alias('vr_DPA')
                                               ,sum('vr_DIN').alias('vr_DIN')
                                               ,sum('vr_NR_HRA_ANO').alias('vr_NR_HRA_ANO')
                                               ,(1 - ((sum('vr_EPA')+sum('vr_EIN')/(sum('vr_QPA')+sum('vr_QIN'))*(sum('vr_DPA')*sum('vr_DIN')))) / 
                                                     (sum('vr_EA')*sum('vr_NR_HRA_ANO'))
                                                ).alias('valor')
                                              )

      df_DEC_Agua_main = df_DEC_Agua_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao') 
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')
      return df_DEC_Agua_main

# COMMAND ----------


