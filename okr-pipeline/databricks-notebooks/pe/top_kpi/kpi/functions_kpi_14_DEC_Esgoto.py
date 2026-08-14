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

def DEC_Esgoto(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      #SPE Mes
      df_DEC_Esgoto = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')    
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('42').alias('vr_DEX') 
                                                ,col('43').alias('vr_QEX') 
                                 )
      #SPE Acumulado
      df_DEC_Esgoto_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')                  
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('42').alias('vr_DEX') 
                                                ,col('43').alias('vr_QEX')  
                                                              )
      #Regional Mes
      df_DEC_Esgoto_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')   
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')
                                                      ,col('42').alias('vr_DEX') 
                                                      ,col('43').alias('vr_QEX') 
                                                      )

      #Regional Acumulado
      df_DEC_Esgoto_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')   
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao')   
                                                                ,col('42').alias('vr_DEX') 
                                                                ,col('43').alias('vr_QEX') 
                                                                )


      # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=14")
      df_DEC_Esgoto_reg               = df_DEC_Esgoto_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_DEC_Esgoto_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_DEC_Esgoto_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=14")
      df_DEC_Esgoto_reg_acum          = df_DEC_Esgoto_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_DEC_Esgoto_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_DEC_Esgoto_reg_acum.tip_agg)
      
      df_DEC_Esgoto_main = df_DEC_Esgoto.union(df_DEC_Esgoto_acum_spe)\
                          .union(df_DEC_Esgoto_reg)\
                          .union(df_DEC_Esgoto_reg_acum)
      df_DEC_Esgoto_main = df_DEC_Esgoto_main.withColumn( 'id_indicador' , lit(14) )

      df_DEC_Esgoto_main = df_DEC_Esgoto_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')   
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_DEX') 
                                                  ,col('vr_QEX')  )\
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
                                          .agg( sum('vr_DEX').alias('vr_DEX')
                                               ,sum('vr_QEX').alias('vr_QEX')
                                               ,(sum('vr_DEX')/ sum('vr_QEX') 
                                                ).alias('valor')
                                              )


      df_DEC_Esgoto_main = df_DEC_Esgoto_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')     
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')

      return df_DEC_Esgoto_main
