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

def TurnoverTotal(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      # #SPE Mes
      df_TurnoverTotal = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('101').alias('vr_FuncAdm') 
                                                ,col('102').alias('vr_FuncDem') 
                                                ,col('103').alias('vr_FuncTotal')      
                                 )
      # #SPE Acumulado
      df_TurnoverTotal_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')              
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('101').alias('vr_FuncAdm') 
                                                ,col('102').alias('vr_FuncDem') 
                                                ,col('103').alias('vr_FuncTotal') 
                                                              )
      # #Regional Mes
      df_TurnoverTotal_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')
                                                      ,col('id_spe')
                                                      ,col('tip_agg') 
                                                      ,col('inflacao')   
                                                      ,col('101').alias('vr_FuncAdm') 
                                                      ,col('102').alias('vr_FuncDem') 
                                                      ,col('103').alias('vr_FuncTotal')
                                                      )
      # #Regional Acumulado
      df_TurnoverTotal_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')
                                                                ,col('id_spe')
                                                                ,col('tip_agg') 
                                                                ,col('inflacao')  
                                                                ,col('101').alias('vr_FuncAdm') 
                                                                ,col('102').alias('vr_FuncDem') 
                                                                ,col('103').alias('vr_FuncTotal')
                                                                )
      
      
      # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=43")
      df_TurnoverTotal_reg               = df_TurnoverTotal_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_TurnoverTotal_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_TurnoverTotal_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=43")
      df_TurnoverTotal_reg_acum          = df_TurnoverTotal_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_TurnoverTotal_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_TurnoverTotal_reg_acum.tip_agg)


      df_TurnoverTotal_main = df_TurnoverTotal.union(df_TurnoverTotal_acum_spe)\
                          .union(df_TurnoverTotal_reg)\
                          .union(df_TurnoverTotal_reg_acum)
      df_TurnoverTotal_main = df_TurnoverTotal_main.withColumn( 'id_indicador' , lit(43) )

      df_TurnoverTotal_main = df_TurnoverTotal_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_FuncAdm') 
                                                  ,col('vr_FuncDem') 
                                                  ,col('vr_FuncTotal')          )\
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
                                          .agg( sum('vr_FuncAdm').alias('vr_FuncAdm')
                                                ,sum('vr_FuncDem').alias('vr_FuncDem')
                                                ,sum('vr_FuncTotal').alias('vr_FuncTotal')
                                                ,( ((sum('vr_FuncAdm') +sum('vr_FuncDem')) / 2 ) / ( sum('vr_FuncTotal') )).alias('valor')
                                              )


      df_TurnoverTotal_main = df_TurnoverTotal_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')

      return df_TurnoverTotal_main
