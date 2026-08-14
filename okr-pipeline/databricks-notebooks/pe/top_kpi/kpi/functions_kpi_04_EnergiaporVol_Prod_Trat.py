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

def EnergiaporVol_Prod_Trat(df_spe, df_spe_acum, df_hier, df_hier_acum):

      #SPE Mes
      df_EnergiaporVol_Prod_Trat = df_spe.na.fill(0).select(col('periodo')
                                                ,col('id_periodo_ano_mes')
                                                ,col('id_periodo_ano')
                                                ,col('periodicidade')
                                                ,col('cenario')
                                                ,col('participacao')            
                                                ,col('id_spe')
                                                ,col('inflacao')
                                                ,col('17').alias('vr_ce') 
                                                ,col('18').alias('vr_vp') 
                                                ,col('19').alias('vr_vet') 
                                                )
      #SPE Acumulado
      df_EnergiaporVol_Prod_Trat_acum_spe = df_spe_acum.na.fill(0).select(col('periodo')
                                                              ,col('id_periodo_ano_mes')
                                                              ,col('id_periodo_ano')
                                                              ,col('periodicidade')
                                                              ,col('cenario')
                                                              ,col('participacao')            
                                                              ,col('id_spe')
                                                              ,col('inflacao')
                                                              ,col('17').alias('vr_ce') 
                                                              ,col('18').alias('vr_vp') 
                                                              ,col('19').alias('vr_vet') 
                                                              )
      #Regional Mes
      df_EnergiaporVol_Prod_Trat_reg =  df_hier.na.fill(0).select( col('periodo')
                                                      ,col('id_periodo_ano_mes')
                                                      ,col('id_periodo_ano')
                                                      ,col('periodicidade')
                                                      ,col('cenario')
                                                      ,col('participacao')            
                                                      ,col('id_spe')
                                                      ,col('tip_agg')  
                                                      ,col('inflacao')          
                                                      ,col('17').alias('vr_ce') 
                                                      ,col('18').alias('vr_vp') 
                                                      ,col('19').alias('vr_vet') 
                                                      )

      #Regional Acumulado
      df_EnergiaporVol_Prod_Trat_reg_acum =  df_hier_acum.na.fill(0).select(col('periodo')
                                                                ,col('id_periodo_ano_mes')
                                                                ,col('id_periodo_ano')
                                                                ,col('periodicidade')
                                                                ,col('cenario')
                                                                ,col('participacao')            
                                                                ,col('id_spe')
                                                                ,col('tip_agg')   
                                                                ,col('inflacao')         
                                                                ,col('17').alias('vr_ce') 
                                                                ,col('18').alias('vr_vp') 
                                                                ,col('19').alias('vr_vet') 
                                                                )
      
      # Pegando a flag acumulado da guia de forma dinamica
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=4")
      df_EnergiaporVol_Prod_Trat_reg = df_EnergiaporVol_Prod_Trat_reg.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_EnergiaporVol_Prod_Trat_reg.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_EnergiaporVol_Prod_Trat_reg.tip_agg)
      
      dim_guia_indicadores     = spark.read.table(("__TOP_KPI_REFINED_DATABASE__.dim_guia_indicadores".replace('__TOP_KPI_REFINED_DATABASE__', REFINED_DATABASE))).select("flg_acumulado").filter("id_indicador=4")
      df_EnergiaporVol_Prod_Trat_reg_acum = df_EnergiaporVol_Prod_Trat_reg_acum.join(dim_guia_indicadores,dim_guia_indicadores.flg_acumulado == df_EnergiaporVol_Prod_Trat_reg_acum.tip_agg,how="inner")\
                                                           .drop(dim_guia_indicadores.flg_acumulado)\
                                                           .drop(df_EnergiaporVol_Prod_Trat_reg_acum.tip_agg)


      df_EnergiaporVol_Prod_Trat_main = df_EnergiaporVol_Prod_Trat.union(df_EnergiaporVol_Prod_Trat_acum_spe)\
                                                        .union(df_EnergiaporVol_Prod_Trat_reg)\
                                                        .union(df_EnergiaporVol_Prod_Trat_reg_acum)
      df_EnergiaporVol_Prod_Trat_main = df_EnergiaporVol_Prod_Trat_main.withColumn( 'id_indicador' , lit(4) )

      df_EnergiaporVol_Prod_Trat_main = df_EnergiaporVol_Prod_Trat_main.select ( col('periodo')
                                                                      ,col('id_periodo_ano_mes')
                                                                      ,col('id_periodo_ano')
                                                                      ,col('periodicidade')
                                                                      ,col('cenario')
                                                                      ,col('participacao')          
                                                                      ,col('id_spe')
                                                                      ,col('id_indicador')
                                                                      ,col('inflacao')
                                                                      ,col('vr_ce') 
                                                                      ,col('vr_vp') 
                                                                      ,col('vr_vet')  )\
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
                                                              .agg( sum('vr_ce').alias('vr_ce')
                                                                   ,sum('vr_vp').alias('vr_vp')
                                                                   ,sum('vr_vet').alias('vr_vet')
                                                                   ,( (sum('vr_ce')) / 
                                                                      (sum('vr_vp')+sum('vr_vet'))
                                                                    ).alias('valor')
                                                                 )

      df_EnergiaporVol_Prod_Trat_main = df_EnergiaporVol_Prod_Trat_main.select(col('periodo')
                                                                    ,col('id_periodo_ano_mes')
                                                                    ,col('id_periodo_ano')
                                                                    ,col('periodicidade')
                                                                    ,col('cenario')
                                                                    ,col('participacao')           
                                                                    ,col('id_spe')
                                                                    ,col('id_indicador')
                                                                    ,col('inflacao')
                                                                    ,col('valor')).filter('valor is not null')
      return df_EnergiaporVol_Prod_Trat_main
