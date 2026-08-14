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

def TaxaRotatividade(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      # #SPE Mes
      df_TaxaRotatividade = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('102').alias('vr_FuncDem') 
                                                ,col('103').alias('vr_FuncTotal')      
                                 )
      # #SPE Acumulado
      df_TaxaRotatividade_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')              
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('102').alias('vr_FuncDem') 
                                                ,col('103').alias('vr_FuncTotal') 
                                                              )
      # #Regional Mes
      df_TaxaRotatividade_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')
                                                      ,col('id_spe')
                                                      ,col('tip_agg') 
                                                      ,col('inflacao')   
                                                      ,col('102').alias('vr_FuncDem') 
                                                      ,col('103').alias('vr_FuncTotal')
                                                      )
      # #Regional Acumulado
      df_TaxaRotatividade_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao')   
                                                                ,col('102').alias('vr_FuncDem') 
                                                                ,col('103').alias('vr_FuncTotal')
                                                                )
      
      
      # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=44")
      df_TaxaRotatividade_reg               = df_TaxaRotatividade_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_TaxaRotatividade_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_TaxaRotatividade_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=44")
      df_TaxaRotatividade_reg_acum          = df_TaxaRotatividade_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_TaxaRotatividade_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_TaxaRotatividade_reg_acum.tip_agg)


      df_TaxaRotatividade_main = df_TaxaRotatividade.union(df_TaxaRotatividade_acum_spe)\
                          .union(df_TaxaRotatividade_reg)\
                          .union(df_TaxaRotatividade_reg_acum)
      df_TaxaRotatividade_main = df_TaxaRotatividade_main.withColumn( 'id_indicador' , lit(44) )

      df_TaxaRotatividade_main = df_TaxaRotatividade_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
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
                                          .agg(  sum('vr_FuncDem').alias('vr_FuncDem')
                                                ,sum('vr_FuncTotal').alias('vr_FuncTotal')
                                                ,( (sum('vr_FuncDem'))  / ( sum('vr_FuncTotal') )).alias('valor')
                                              )


      df_TaxaRotatividade_main = df_TaxaRotatividade_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')

      return df_TaxaRotatividade_main
