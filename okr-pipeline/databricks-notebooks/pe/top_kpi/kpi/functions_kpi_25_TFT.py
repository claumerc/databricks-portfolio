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

def TFT(pivotDF_spe, pivotDF_acum_spe, pivotDF_reg, pivotDF_reg_acum):
      #SPE Mes
      df_TFT = pivotDF_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao') 
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('21').alias('vr_Acid_CA') 
                                                ,col('51').alias('vr_Acid_SA') 
                                                ,col('22').alias('vr_HR_Trab') 
                                 )
      #SPE Acumulado
      df_TFT_acum_spe = pivotDF_acum_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')            
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('21').alias('vr_Acid_CA') 
                                                ,col('51').alias('vr_Acid_SA') 
                                                ,col('22').alias('vr_HR_Trab') 
                                                              )
      #Regional Mes
      df_TFT_reg =  pivotDF_reg.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao') 
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')
                                                      ,col('21').alias('vr_Acid_CA') 
                                                      ,col('51').alias('vr_Acid_SA') 
                                                      ,col('22').alias('vr_HR_Trab')  
                                                      )

      #Regional Acumulado
      df_TFT_reg_acum =  pivotDF_reg_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao') 
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao') 
                                                                ,col('21').alias('vr_Acid_CA') 
                                                                ,col('51').alias('vr_Acid_SA') 
                                                                ,col('22').alias('vr_HR_Trab') 
                                                                )
      
      # Pegando a flag acumulado da guia de forma dinamica
       #,col('tip_agg')
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=25")
      df_TFT_reg               = df_TFT_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_TFT_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_TFT_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=25")
      df_TFT_reg_acum          = df_TFT_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_TFT_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_TFT_reg_acum.tip_agg)



      df_TFT_main = df_TFT.union(df_TFT_acum_spe)\
                          .union(df_TFT_reg)\
                          .union(df_TFT_reg_acum)
      df_TFT_main = df_TFT_main.withColumn( 'id_indicador' , lit(25) )

      df_TFT_main = df_TFT_main.select(  col('periodo')
                                        ,col('id_periodo_ano_mes')
                                        ,col('id_periodo_ano')
                                        ,col('periodicidade')
                                        ,col('cenario')
                                        ,col('participacao') 
                                        ,col('id_spe')
                                        ,col('id_indicador')
                                        ,col('inflacao')
                                        ,col('vr_Acid_CA')
                                        ,col('vr_Acid_SA')
                                        ,col('vr_HR_Trab')).groupBy(  col('periodo')
                                          ,col('id_periodo_ano_mes')
                                          ,col('id_periodo_ano')
                                          ,col('periodicidade')
                                          ,col('cenario')
                                          ,col('participacao')                           
                                          ,col('id_spe')
                                          ,col('id_indicador')
                                          ,col('inflacao')
                                        )\
                                 .agg( sum('vr_Acid_CA').alias('vr_Acid_CA')
                                       ,sum('vr_Acid_SA').alias('vr_Acid_SA')
                                       ,sum('vr_HR_Trab').alias('vr_HR_Trab')
                                       ,round((((sum('vr_Acid_CA')+sum('vr_Acid_SA'))/sum('vr_HR_Trab'))*1000000),1).alias('valor')
                                   )

      df_TFT_main = df_TFT_main.select(col('periodo')
                                                 ,col('id_periodo_ano_mes')
                                                 ,col('id_periodo_ano')
                                                 ,col('periodicidade')
                                                 ,col('cenario')
                                                 ,col('participacao') 
                                                 ,col('id_spe')
                                                 ,col('id_indicador')
                                                 ,col('inflacao')
                                                 ,col('valor')).filter('valor is not null')
      return df_TFT_main
