# Databricks notebook source
# MAGIC %md # 
# MAGIC <h5> Script: Copy User File to Raw </h5> <br>
# MAGIC <b>Autor:</b> Claudio Mercante <br>
# MAGIC <b>Descrição: </b> Copy DataSet para user File <br>
# MAGIC <b>Histórico:</b> <br>
# MAGIC 07.2023 - Criação do Script <br>

# COMMAND ----------

import sys
import logging
spark.catalog.clearCache()

# COMMAND ----------

dbutils.widgets.text("tabela", "")
tabela = dbutils.widgets.get("tabela")

# COMMAND ----------

# DBTITLE 1,Definição das variaveis
# Monta o diretorio HDFS
p_userpath = f'pe/top_kpi/{tabela}'.format(tabela=tabela)

# COMMAND ----------

p_userpath

# COMMAND ----------

# DBTITLE 1,Verifica se tem o arquivo e copia
try:
  i=0
  for planilhas in dbutils.fs.ls(f"dbfs:/mnt/datalake-user-files/{p_userpath}"):
      if (planilhas[i].find('.xlsx') > 0 or planilhas[i].find('.csv') > 0):
        #le o nome do arquivo.
        userFile = dbutils.fs.ls(f"dbfs:/mnt/datalake-user-files/{p_userpath}/")[i][1]
        dbutils.fs.ls(f"dbfs:/mnt/datalake-user-files/{p_userpath}/")[i][1]
        source_file = f"dbfs:/mnt/datalake-user-files/{p_userpath}/{userFile}"
        
        #define o path do destino
        target_file = source_file.replace(f'datalake-user-files/pe/top_kpi/{tabela}'.format(tabela=tabela), f'datalake/raw/analytics/top_kpi/{tabela}'.format(tabela=tabela))
        
        dbutils.fs.cp(source_file, target_file, True)
        print(f"Arquivo {userFile} copiado para a camada RAW")
      else:
        print("Não possui arquivo para processar!!!")  
      i=i+1  
except Exception as err:
  print(f"Problemas na copia do arquivo da user-files, path: {p_userpath}")           
