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

def Caixa_HoldingporCaixa_Total(pivotDF_reg, pivotDF_reg_acum):
      # #SPE Mes
#       df_Caixa_HoldingporCaixa_Total = pivotDF_spe.select(col('periodo')
#                                                 ,col('id_periodo_ano_mes')
#                                                 ,col('id_periodo_ano')
#                                                 ,col('periodicidade')
#                                                 ,col('cenario')
#                                                 ,col('id_spe')
#                                                 ,col('60').alias('vr_Caixa_HoldingporCaixa_Total') 
#                                  )
#       # #SPE Acumulado
#       df_Caixa_HoldingporCaixa_Total_acum_spe = pivotDF_acum_spe.select(col('periodo')
#                                                 ,col('id_periodo_ano_mes')
#                                                 ,col('id_periodo_ano')
#                                                 ,col('periodicidade')
#                                                 ,col('cenario')
#                                                 ,col('id_spe')
#                                                 ,col('60').alias('vr_Caixa_HoldingporCaixa_Total') 
#                                                               )
#       # #Regional Mes
      df_Caixa_HoldingporCaixa_Total_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')                    
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')                    
                                                      ,col('60').alias('vr_Caixa_HoldingporCaixa_Total')
                                                      ) 

      # #Regional Acumulado
      df_Caixa_HoldingporCaixa_Total_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')                 
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao')                    
                                                                ,col('60').alias('vr_Caixa_HoldingporCaixa_Total')
                                                                )


      
      # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=40")
      df_Caixa_HoldingporCaixa_Total_reg               = df_Caixa_HoldingporCaixa_Total_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_Caixa_HoldingporCaixa_Total_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_Caixa_HoldingporCaixa_Total_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=40")
      df_Caixa_HoldingporCaixa_Total_reg_acum          = df_Caixa_HoldingporCaixa_Total_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_Caixa_HoldingporCaixa_Total_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_Caixa_HoldingporCaixa_Total_reg_acum.tip_agg)
      
      df_Caixa_HoldingporCaixa_Total_main = df_Caixa_HoldingporCaixa_Total_reg.union(df_Caixa_HoldingporCaixa_Total_reg_acum)
      df_Caixa_HoldingporCaixa_Total_main = df_Caixa_HoldingporCaixa_Total_main.withColumn( 'id_indicador' , lit(40) )

      df_Caixa_HoldingporCaixa_Total_main = df_Caixa_HoldingporCaixa_Total_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')                                      
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_Caixa_HoldingporCaixa_Total')  )\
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
                                          .agg( sum('vr_Caixa_HoldingporCaixa_Total').alias('valor')
                                              )


      df_Caixa_HoldingporCaixa_Total_main = df_Caixa_HoldingporCaixa_Total_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')                                     
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')

      return df_Caixa_HoldingporCaixa_Total_main
