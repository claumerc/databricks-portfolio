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

def IORC(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):

            #SPE Mes
      df_IORC = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('24').alias('vr_OS_D') 
                                                ,col('118').alias('vr_Rede_E') 
                                 )
      #SPE Acumulado
      df_IORC_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')            
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('24').alias('vr_OS_D') 
                                                ,col('118').alias('vr_Rede_E')  
                                                              )
      #Regional Mes
      df_IORC_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')
                                                      ,col('24').alias('vr_OS_D') 
                                                      ,col('118').alias('vr_Rede_E')  
                                                      )

      #Regional Acumulado
      df_IORC_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao')
                                                                ,col('24').alias('vr_OS_D') 
                                                                ,col('118').alias('vr_Rede_E')  
                                                                )


      # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=13")
      df_IORC_reg               = df_IORC_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_IORC_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_IORC_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=13")
      df_IORC_reg_acum          = df_IORC_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_IORC_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_IORC_reg_acum.tip_agg)
      
      
      df_IORC_main = df_IORC.union(df_IORC_acum_spe)\
                                 .union(df_IORC_reg)\
                                 .union(df_IORC_reg_acum)
   
      df_IORC_main = df_IORC_main.withColumn( 'id_indicador' , lit(13) )

      df_IORC_main = df_IORC_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_OS_D') 
                                                  ,col('vr_Rede_E')  )\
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
                                          .agg( sum('vr_OS_D').alias('vr_OS_D')
                                               ,sum('vr_Rede_E').alias('vr_Rede_E')
                                               ,(sum('vr_OS_D')/ sum('vr_Rede_E') 
                                                ).alias('valor')
                                              )


      df_IORC_main = df_IORC_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')

      return df_IORC_main
