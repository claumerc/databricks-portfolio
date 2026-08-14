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

def KeyPeople(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      # #SPE Mes
      df_KeyPeople = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('109').alias('vr_KeyPeople')      
                                 )
      # #SPE Acumulado
      df_KeyPeople_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')              
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('109').alias('vr_KeyPeople')
                                                              )
      # #Regional Mes
      df_KeyPeople_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')    
                                                      ,col('109').alias('vr_KeyPeople')
                                                      )
      # #Regional Acumulado
      df_KeyPeople_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao')   
                                                                ,col('109').alias('vr_KeyPeople')
                                                                )
      
      
      # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=45")
      df_KeyPeople_reg               = df_KeyPeople_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_KeyPeople_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_KeyPeople_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=45")
      df_KeyPeople_reg_acum          = df_KeyPeople_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_KeyPeople_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_KeyPeople_reg_acum.tip_agg)


      df_KeyPeople_main = df_KeyPeople.union(df_KeyPeople_acum_spe)\
                          .union(df_KeyPeople_reg)\
                          .union(df_KeyPeople_reg_acum)
      df_KeyPeople_main = df_KeyPeople_main.withColumn( 'id_indicador' , lit(45) )

      df_KeyPeople_main = df_KeyPeople_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_KeyPeople')        )\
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
                                          .agg(  sum('vr_KeyPeople').alias('vr_KeyPeople')
                                                ,sum('vr_KeyPeople').alias('valor')
                                              )


      df_KeyPeople_main = df_KeyPeople_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')

      return df_KeyPeople_main
