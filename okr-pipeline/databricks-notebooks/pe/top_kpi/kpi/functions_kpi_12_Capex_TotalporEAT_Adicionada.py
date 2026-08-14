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

def Capex_TotalporEAT_Adicionada(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      #SPE Mes
      df_Capex_TotalporEAT_Adicionada = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')                        
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('72').alias('vr_EAT_Adicionada') 
                                                ,col('34').alias('vr_CT')
                                                )

      #SPE Acumulado
      df_Capex_TotalporEAT_Adicionada_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                              ,col('id_periodo_ano_mes')
                                                              ,col('id_periodo_ano')
                                                              ,col('periodicidade')
                                                              ,col('cenario')
                                                              ,col('participacao')                      
                                                              ,col('id_spe')
                                                              ,col('inflacao')
                                                              ,col('72').alias('vr_EAT_Adicionada') 
                                                              ,col('34').alias('vr_CT')
                                                              )
      #Regional Mes
      df_Capex_TotalporEAT_Adicionada_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')                     
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')                        
                                                      ,col('72').alias('vr_EAT_Adicionada')
                                                      ,col('34').alias('vr_CT')
                                                      )

      #Regional Acumulado
      df_Capex_TotalporEAT_Adicionada_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao')                                                                                      
                                                                ,col('72').alias('vr_EAT_Adicionada')
                                                                ,col('34').alias('vr_CT')
                                                                )
      
      # Pegando a flag acumulado da guia de forma dinamica
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=12")
      df_Capex_TotalporEAT_Adicionada_reg               = df_Capex_TotalporEAT_Adicionada_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_Capex_TotalporEAT_Adicionada_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_Capex_TotalporEAT_Adicionada_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=12")
      df_Capex_TotalporEAT_Adicionada_reg_acum          = df_Capex_TotalporEAT_Adicionada_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_Capex_TotalporEAT_Adicionada_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_Capex_TotalporEAT_Adicionada_reg_acum.tip_agg)


      df_Capex_TotalporEAT_Adicionada_main = df_Capex_TotalporEAT_Adicionada.union(df_Capex_TotalporEAT_Adicionada_acum_spe)\
                                                        .union(df_Capex_TotalporEAT_Adicionada_reg)\
                                                        .union(df_Capex_TotalporEAT_Adicionada_reg_acum)
      df_Capex_TotalporEAT_Adicionada_main = df_Capex_TotalporEAT_Adicionada_main.withColumn( 'id_indicador' , lit(12) )

      df_Capex_TotalporEAT_Adicionada_main = df_Capex_TotalporEAT_Adicionada_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')                                        
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_EAT_Adicionada') 
                                                  ,col('vr_CT')  )\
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
                                          .agg( sum('vr_EAT_Adicionada').alias('vr_EAT_Adicionada')
                                               ,sum('vr_CT').alias('vr_CT')
                                               ,(sum('vr_CT')  / sum('vr_EAT_Adicionada')
                                                 ).alias('valor')
                                              )


      df_Capex_TotalporEAT_Adicionada_main = df_Capex_TotalporEAT_Adicionada_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')                                         
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')

      return df_Capex_TotalporEAT_Adicionada_main
