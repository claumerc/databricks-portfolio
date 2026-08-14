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

def Reajustes_Reequilíbrios_T(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      # #SPE Mes
      df_Reajustes_Reequilíbrios_T = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')                    
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('63').alias('vr_Reajustes_Receita')
                                                ,col('64').alias('vr_Reequilibrios_Receita') 
                                 )
      

      # #SPE Acumulado
      df_Reajustes_Reequilíbrios_T_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')                                  
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('63').alias('vr_Reajustes_Receita')
                                                ,col('64').alias('vr_Reequilibrios_Receita')  
                                                              )
      # #Regional Mes
      df_Reajustes_Reequilíbrios_T_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')                   
                                                      ,col('id_spe')
                                                      ,col('tip_agg') 
                                                      ,col('inflacao')                 
                                                      ,col('63').alias('vr_Reajustes_Receita')
                                                      ,col('64').alias('vr_Reequilibrios_Receita') 
                                                      )

      # #Regional Acumulado
      df_Reajustes_Reequilíbrios_T_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')                   
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao')                  
                                                                ,col('63').alias('vr_Reajustes_Receita')
                                                                ,col('64').alias('vr_Reequilibrios_Receita') 
                                                                )
      
      # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=31")
      df_Reajustes_Reequilíbrios_T_reg               = df_Reajustes_Reequilíbrios_T_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_Reajustes_Reequilíbrios_T_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_Reajustes_Reequilíbrios_T_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=31")
      df_Reajustes_Reequilíbrios_T_reg_acum          = df_Reajustes_Reequilíbrios_T_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_Reajustes_Reequilíbrios_T_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_Reajustes_Reequilíbrios_T_reg_acum.tip_agg)


      df_Reajustes_Reequilíbrios_T_main = df_Reajustes_Reequilíbrios_T.union(df_Reajustes_Reequilíbrios_T_acum_spe)\
                          .union(df_Reajustes_Reequilíbrios_T_reg)\
                          .union(df_Reajustes_Reequilíbrios_T_reg_acum)
      df_Reajustes_Reequilíbrios_T_main = df_Reajustes_Reequilíbrios_T_main.withColumn( 'id_indicador' , lit(31) )

      df_Reajustes_Reequilíbrios_T_main = df_Reajustes_Reequilíbrios_T_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')                                   
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_Reajustes_Receita')
                                                  ,col('vr_Reequilibrios_Receita')      )\
                                         .groupBy( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao') 
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao') )\
                                          .agg(  sum('vr_Reajustes_Receita')
                                                ,sum('vr_Reequilibrios_Receita')
                                                ,(sum('vr_Reajustes_Receita')+sum('vr_Reequilibrios_Receita')).alias('valor')
                                              )


      df_Reajustes_Reequilíbrios_T_main = df_Reajustes_Reequilíbrios_T_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')                                    
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')

      return df_Reajustes_Reequilíbrios_T_main
