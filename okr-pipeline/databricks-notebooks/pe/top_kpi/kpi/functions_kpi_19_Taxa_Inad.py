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

def Taxa_Inad(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      #SPE Mes
      df_Taxa_Inad = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')    
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('11').alias('vr_Arrec_exHold') 
                                                ,col('12').alias('vr_RBO_ExHold') 
                                                ,col('13').alias('vr_Canc_ExHold')
                                                ,col('115').alias('vr_Arrec_Ajuste')   
                                                )

      #SPE Acumulado
      df_Taxa_Inad_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                              ,col('id_periodo_ano_mes')
                                                              ,col('id_periodo_ano')
                                                              ,col('periodicidade')
                                                              ,col('cenario')
                                                              ,col('participacao')    
                                                              ,col('id_spe')
                                                              ,col('inflacao')
                                                              ,col('11').alias('vr_Arrec_exHold') 
                                                              ,col('12').alias('vr_RBO_ExHold') 
                                                              ,col('13').alias('vr_Canc_ExHold')
                                                               ,col('115').alias('vr_Arrec_Ajuste')   
                                                              )
      #Regional Mes
      df_Taxa_Inad_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')   
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')  
                                                      ,col('11').alias('vr_Arrec_exHold') 
                                                      ,col('12').alias('vr_RBO_ExHold') 
                                                      ,col('13').alias('vr_Canc_ExHold')
                                                        ,col('115').alias('vr_Arrec_Ajuste') 
                                                      )

      #Regional Acumulado
      df_Taxa_Inad_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')   
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao')  
                                                                ,col('11').alias('vr_Arrec_exHold') 
                                                                ,col('12').alias('vr_RBO_ExHold') 
                                                                ,col('13').alias('vr_Canc_ExHold')
                                                                  ,col('115').alias('vr_Arrec_Ajuste') 
                                                                ) 


      # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=19")
      df_Taxa_Inad_reg               = df_Taxa_Inad_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_Taxa_Inad_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_Taxa_Inad_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=19")
      df_Taxa_Inad_reg_acum          = df_Taxa_Inad_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_Taxa_Inad_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_Taxa_Inad_reg_acum.tip_agg)
      
      df_Taxa_Inad_main = df_Taxa_Inad.union(df_Taxa_Inad_acum_spe)\
                                                        .union(df_Taxa_Inad_reg)\
                                                        .union(df_Taxa_Inad_reg_acum)
      
      df_Taxa_Inad_main = df_Taxa_Inad_main.withColumn( 'id_indicador' , lit(19) )

      df_Taxa_Inad_main = df_Taxa_Inad_main.select ( col('periodo')
                                                  ,col('id_periodo_ano_mes')
                                                  ,col('id_periodo_ano')
                                                  ,col('periodicidade')
                                                  ,col('cenario')
                                                  ,col('participacao')   
                                                  ,col('id_spe')
                                                  ,col('id_indicador')
                                                  ,col('inflacao')
                                                  ,col('vr_Arrec_exHold').alias('vr_Arrec_exHold') 
                                                  ,col('vr_RBO_ExHold').alias('vr_RBO_ExHold') 
                                                  ,col('vr_Canc_ExHold').alias('vr_Canc_ExHold')
                                                  ,col('vr_Arrec_Ajuste').alias('vr_Arrec_Ajuste')  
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
                                          .agg( sum('vr_Arrec_exHold').alias('vr_Arrec_exHold')
                                               , sum('vr_RBO_ExHold').alias('vr_RBO_ExHold')
                                               , sum('vr_Canc_ExHold').alias('vr_Canc_ExHold')
                                               ,(sum('vr_RBO_ExHold') - sum('vr_Canc_ExHold')).alias('denom')
                                               ,(sum('vr_Arrec_exHold') / (sum('vr_RBO_ExHold') - sum('vr_Canc_ExHold')) ).alias('num')
                                               , (1-( (sum('vr_Arrec_exHold')+sum('vr_Arrec_Ajuste')) / (sum('vr_RBO_ExHold') - sum('vr_Canc_ExHold')))
                                                 ).alias('valor') )


      df_Taxa_Inad_main = df_Taxa_Inad_main.select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                               ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')    
                                                ,col('id_spe')
                                                ,col('id_indicador')
                                                ,col('inflacao')
                                                ,col('valor')).filter('valor is not null')
      return df_Taxa_Inad_main
