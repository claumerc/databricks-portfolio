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

def OpexGAporEco_Ativa(df_spe, df_spe_acum, df_hier, df_hier_acum):

      
        
      #SPE Mes
      df_OpexGAporEco_Ativa = df_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')       
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('1').alias('opex')
                                                ,col('2').alias('ga')
                                                ,col('113').alias('eaa') 
                                                ,col('114').alias('eae') 
                                                )
      #SPE Acumulado
      df_OpexGAporEco_Ativa_acum_spe = df_spe_acum.na.fill(0).select(col('periodo')
                                                              ,col('id_periodo_ano_mes')
                                                              ,col('id_periodo_ano')
                                                              ,col('periodicidade')
                                                              ,col('cenario')
                                                              ,col('participacao')        
                                                              ,col('id_spe')
                                                              ,col('inflacao')
                                                              ,col('1').alias('opex')
                                                              ,col('2').alias('ga')
                                                              ,col('113').alias('eaa') 
                                                              ,col('114').alias('eae') 
                                                              )
      #Regional Mes
      df_OpexGAporEco_Ativa_reg =  df_hier.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')        
                                                      ,col('id_spe')
                                                      ,col('tip_agg')
                                                      ,col('inflacao')
                                                      ,col('1').alias('opex')
                                                      ,col('2').alias('ga')
                                                      ,col('113').alias('eaa') 
                                                      ,col('114').alias('eae') 
                                                      )
                                                  

      #Regional Acumulado
      df_OpexGAporEco_Ativa_reg_acum =  df_hier_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')        
                                                                ,col('id_spe')
                                                                ,col('tip_agg')
                                                                ,col('inflacao')
                                                                ,col('1').alias('opex')
                                                                ,col('2').alias('ga')
                                                                ,col('113').alias('eaa') 
                                                                ,col('114').alias('eae') 
                                                                )
      
      # Pegando a flag acumulado da guia de forma dinamica
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=1")
      df_OpexGAporEco_Ativa_reg = df_OpexGAporEco_Ativa_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_OpexGAporEco_Ativa_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_OpexGAporEco_Ativa_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=1")
      df_OpexGAporEco_Ativa_reg_acum = df_OpexGAporEco_Ativa_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_OpexGAporEco_Ativa_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_OpexGAporEco_Ativa_reg_acum.tip_agg)


      df_OpexGAporEco_Ativa_main = df_OpexGAporEco_Ativa.union(df_OpexGAporEco_Ativa_acum_spe)\
                                                        .union(df_OpexGAporEco_Ativa_reg)\
                                                        .union(df_OpexGAporEco_Ativa_reg_acum)
      df_OpexGAporEco_Ativa_main = df_OpexGAporEco_Ativa_main.withColumn( 'id_indicador' , lit(1) )

      df_OpexGAporEco_Ativa_main = df_OpexGAporEco_Ativa_main.select ( col('periodo')
                                                                      ,col('id_periodo_ano_mes')
                                                                      ,col('id_periodo_ano')
                                                                      ,col('periodicidade')
                                                                      ,col('cenario')
                                                                      ,col('participacao') 
                                                                      ,col('id_spe')
                                                                      ,col('id_indicador')
                                                                      ,col('inflacao')
                                                                      ,col('opex')
                                                                      ,col('ga')
                                                                      ,col('eaa') 
                                                                      ,col('eae') )\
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
                                                              .agg( sum('opex').alias('vr_opex')
                                                                   ,sum('ga').alias('vr_ga')
                                                                   ,sum('eaa').alias('vr_eaa')
                                                                   ,sum('eae').alias('vr_eae')
                                                                   ,(  (sum('opex') +sum('ga'))  / 
                                                                       (sum('eaa') + sum('eae') )).alias('valor') 
                                                                  )  

      df_OpexGAporEco_Ativa_main = df_OpexGAporEco_Ativa_main.select(col('periodo')
                                                                    ,col('id_periodo_ano_mes')
                                                                    ,col('id_periodo_ano')
                                                                    ,col('periodicidade')
                                                                    ,col('cenario')
                                                                    ,col('participacao')  
                                                                    ,col('id_spe')
                                                                    ,col('id_indicador')
                                                                    ,col('inflacao')
                                                                    ,col('valor')).filter('valor is not null')

      return df_OpexGAporEco_Ativa_main
