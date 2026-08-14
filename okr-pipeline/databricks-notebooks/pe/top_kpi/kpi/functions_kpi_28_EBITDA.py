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



# COMMAND ----------

def EBITDA(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      # #SPE Mes
      df_EBITDA = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao') 
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('54').alias('vr_EBITDA') 
                                 )
      # #SPE Acumulado
      df_EBITDA_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao') 
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('54').alias('vr_EBITDA') 
                                                              )
      # #Regional Mes
      df_EBITDA_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao') 
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')
                                                      ,col('54').alias('vr_EBITDA') 
                                                      )

      # #Regional Acumulado
      df_EBITDA_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao') 
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao') 
                                                                ,col('54').alias('vr_EBITDA') 
                                                                )
      
      # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=28")
      df_EBITDA_reg               = df_EBITDA_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_EBITDA_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_EBITDA_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=28")
      df_EBITDA_reg_acum          = df_EBITDA_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_EBITDA_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_EBITDA_reg_acum.tip_agg)

      
      df_EBITDA_main = df_EBITDA.union(df_EBITDA_acum_spe)\
                          .union(df_EBITDA_reg)\
                          .union(df_EBITDA_reg_acum)
      df_EBITDA_main = df_EBITDA_main.withColumn( 'id_indicador' , lit(28) )

      df_EBITDA_main = df_EBITDA_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao') 
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_EBITDA')  )\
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
                                          .agg( sum('vr_EBITDA').alias('valor')
                                              )


      df_EBITDA_main = df_EBITDA_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao') 
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')

      return df_EBITDA_main
