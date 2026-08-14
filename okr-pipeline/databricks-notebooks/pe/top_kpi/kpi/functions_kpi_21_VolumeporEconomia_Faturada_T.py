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

def VolumeporEconomia_Faturada_T(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      #SPE Mes
      df_VolumeporEconomia_Faturada_T = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')                       
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('7').alias('vr_Vol_Fat_A') 
                                                ,col('8').alias('vr_Vol_Fat_E')
                                                ,col('9').alias('vr_Econ_Fat_A') 
                                                ,col('10').alias('vr_Econ_Fat_E') 
                                                )

      #SPE Acumulado
      df_VolumeporEconomia_Faturada_T_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                              ,col('id_periodo_ano_mes')
                                                              ,col('id_periodo_ano')
                                                              ,col('periodicidade')
                                                              ,col('cenario')
                                                              ,col('participacao')                       
                                                              ,col('id_spe')
                                                              ,col('inflacao')
                                                              ,col('7').alias('vr_Vol_Fat_A') 
                                                              ,col('8').alias('vr_Vol_Fat_E')
                                                              ,col('9').alias('vr_Econ_Fat_A') 
                                                              ,col('10').alias('vr_Econ_Fat_E') 
                                                              )
      #Regional Mes
      df_VolumeporEconomia_Faturada_T_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')                      
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')                     
                                                      ,col('7').alias('vr_Vol_Fat_A') 
                                                      ,col('8').alias('vr_Vol_Fat_E')
                                                      ,col('9').alias('vr_Econ_Fat_A') 
                                                      ,col('10').alias('vr_Econ_Fat_E') 
                                                      )

      #Regional Acumulado
      df_VolumeporEconomia_Faturada_T_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')                     
                                                                ,col('id_spe')
                                                                ,col('tip_agg') 
                                                                ,col('inflacao')                    
                                                                ,col('7').alias('vr_Vol_Fat_A') 
                                                                ,col('8').alias('vr_Vol_Fat_E')
                                                                ,col('9').alias('vr_Econ_Fat_A') 
                                                                ,col('10').alias('vr_Econ_Fat_E') 
                                                                )


      # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=21")
      df_VolumeporEconomia_Faturada_T_reg               = df_VolumeporEconomia_Faturada_T_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_VolumeporEconomia_Faturada_T_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_VolumeporEconomia_Faturada_T_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=21")
      df_VolumeporEconomia_Faturada_T_reg_acum          = df_VolumeporEconomia_Faturada_T_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_VolumeporEconomia_Faturada_T_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_VolumeporEconomia_Faturada_T_reg_acum.tip_agg)
      
      df_VolumeporEconomia_Faturada_T_main = df_VolumeporEconomia_Faturada_T.union(df_VolumeporEconomia_Faturada_T_acum_spe)\
                                                        .union(df_VolumeporEconomia_Faturada_T_reg)\
                                                        .union(df_VolumeporEconomia_Faturada_T_reg_acum)
      df_VolumeporEconomia_Faturada_T_main = df_VolumeporEconomia_Faturada_T_main.withColumn( 'id_indicador' , lit(21) )

      df_VolumeporEconomia_Faturada_T_main = df_VolumeporEconomia_Faturada_T_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')                                         
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_Vol_Fat_A') 
                                                  ,col('vr_Vol_Fat_E')
                                                  ,col('vr_Econ_Fat_A') 
                                                  ,col('vr_Econ_Fat_E')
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
                                          .agg( sum('vr_Vol_Fat_A').alias('vr_Vol_Fat_A')
                                               ,sum('vr_Vol_Fat_E').alias('vr_Vol_Fat_E')
                                               ,sum('vr_Econ_Fat_A').alias('vr_Econ_Fat_A')
                                               ,sum('vr_Econ_Fat_E').alias('vr_Econ_Fat_E')
                                               , ((sum('vr_Vol_Fat_A')+sum('vr_Vol_Fat_E')) / 
                                                 (sum('vr_Econ_Fat_A')+sum('vr_Econ_Fat_E'))
                                                 ).alias('valor')
                                              )


      df_VolumeporEconomia_Faturada_T_main = df_VolumeporEconomia_Faturada_T_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')                                          
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')
      return df_VolumeporEconomia_Faturada_T_main
