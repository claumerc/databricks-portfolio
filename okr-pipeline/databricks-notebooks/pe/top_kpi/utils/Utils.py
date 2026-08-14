# Databricks notebook source
# DBTITLE 1,Imports
from datetime import *
import pyspark.sql.functions as f
from pyspark.sql.window import Window
import os

# Nomes de bancos definidos por ambiente no Spark/cluster configuration.
# Não use valores padrão aqui: a ausência de configuração deve interromper o job.
STD_DATABASE = spark.conf.get("spark.top_kpi.database.standardized")
TRUSTED_DATABASE = spark.conf.get("spark.top_kpi.database.trusted")
REFINED_DATABASE = spark.conf.get("spark.top_kpi.database.refined")

# COMMAND ----------

# DBTITLE 1,Tabelas Delta
# Função para executar tabelas Deltas (interna)
def executa_tabela_delta ( tabela , caminho ) :
    
    #Textos de drop e create em seguida
    query_drop = """DROP TABLE IF EXISTS """ + tabela
    query_create = """CREATE TABLE """ + tabela + """ USING DELTA LOCATION '""" + caminho + """'"""
    
    try:
        spark.sql(query_drop)
        spark.sql(query_create)
        print('Tabela Delta executada com sucesso: ' + tabela )
    except Exception as e:
        print('Erro na execução da tabela Delta: ' + str(e) )

#Função para criar tabela Delta
def cria_tabela_delta ( df , tabela , caminho ):
    #Cria dataframe em arquivos físicos parquet (formato delta)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(caminho)
   
        
        
#Função para criar tabela Delta
def cria_tabela_delta_particionada ( df , tabela , caminho , particao, particao_over , ano ):
      
    #Cria dataframe em arquivos físicos parquet (formato delta)
    try:
        
        df.write.format("delta")\
                .option("overwriteSchema", "true")\
                .partitionBy(particao)\
                .save(caminho)
    except:    
        df.write.format("delta")\
          .option("overwriteSchema", "true")\
          .option("mergeSchema", "true")\
          .option("replaceWhere", "{p_particao} = {p_ano}".format(p_particao=particao_over,p_ano=ano))\
          .mode("overwrite")\
          .save(caminho)
   
    
    
#Função para criar tabela Delta
def append_tabela_delta_particionada ( df , tabela , caminho , particao ):
      
    #Cria dataframe em arquivos físicos parquet (formato delta)
    df.write.format("delta").mode("append").partitionBy(particao).option("overwriteSchema", "true").save(caminho)

    # Executa a gravação
    executa_tabela_delta( tabela , caminho )

def writeParquet(df ,path):
    df.write.mode("overwrite").parquet(path)    
    
def df_write_parquet_part(df, column_to_part, v_PathDestino_storaged):
    df.write.mode("overwrite").partitionBy(column_to_part).parquet(v_PathDestino_storaged)

# COMMAND ----------

# DBTITLE 1,Insert Date
def cria_insert_date( df ) :
    dataframe = df.withColumn('insert_date', f.lit(str((datetime.now()+timedelta(hours=-3)).strftime("%Y-%m-%d %H:%M:%S"))))
    return dataframe

# COMMAND ----------

# DBTITLE 1,Leitura Parquet
def leitura_parquet ( caminho ) :
    df = spark.read.format('parquet').option('basePath', caminho).load(caminho)
    return df

# COMMAND ----------

# DBTITLE 1,Retorna última sub partição
# Função para listar última sub-partição de cada partição (último folder_date por ano)
def retorna_ultima_sub_particao ( caminho ):
    
    path_original = '/dbfs' + caminho
    particoes = os.listdir(path_original)
    lista_particoes = []
    
    for particao in particoes:
        if particao[0] != '_' : #Diferente de _SUCESS por exemplo
    
            path_particao = caminho + '/' + particao
            ultima_sub_particao = max(dbutils.fs.ls(path_particao)).path
            lista_particoes.append(ultima_sub_particao)
    
    return lista_particoes

def leitura_parquet_ultima_sub_particao ( caminho ) :
    df = spark.read.format('parquet').option('basePath', caminho).load(retorna_ultima_sub_particao(caminho))
    return df

# COMMAND ----------

# DBTITLE 1,Retorna última partição
def leitura_parquet_ultima_particao ( caminho ) :
    path = max(dbutils.fs.ls(caminho)).path
    df = spark.read.format('parquet').option('basePath', path).load(path)
    return df

# COMMAND ----------

# DBTITLE 1,Exporta para o SQL
def exporta_para_sql ( formato , caminho , tabela ) :
    
    # Lê como Delta
    df = spark.read.format(formato).load(caminho)
    
    # O scope e os nomes das chaves também são definidos por ambiente.
    secret_scope = spark.conf.get("spark.top_kpi.secrets.scope")
    host = dbutils.secrets.get(
        scope=secret_scope,
        key=spark.conf.get("spark.top_kpi.secrets.azure_sql.host_key"),
    )
    pwd = dbutils.secrets.get(
        scope=secret_scope,
        key=spark.conf.get("spark.top_kpi.secrets.azure_sql.password_key"),
    )
    user = dbutils.secrets.get(
        scope=secret_scope,
        key=spark.conf.get("spark.top_kpi.secrets.azure_sql.user_key"),
    )
    db = dbutils.secrets.get(
        scope=secret_scope,
        key=spark.conf.get("spark.top_kpi.secrets.azure_sql.database_key"),
    )

    server_name = "jdbc:sqlserver://" + host
    url = server_name + ";" + "databaseName=" + db + ";"

    try:
        df.write \
        .format("com.microsoft.sqlserver.jdbc.spark") \
        .mode("overwrite") \
        .option("url", url) \
        .option("dbtable", tabela) \
        .option("user", user) \
        .option("password", pwd) \
        .save()
        msg = print('Tabela exportada com sucesso: ' + tabela )
        
    except ValueError:
        # Evita registrar URL JDBC, usuário ou detalhes do driver.
        msg = print("Falha ao exportar a tabela para o Azure SQL.")

    return msg

# COMMAND ----------

# DBTITLE 1,Removendo acentos
def remove_caracter_especial ( palavra ) :
    
    import unicodedata
    import re
    
    # Unicode normalize transforma um caracter em seu equivalente em latin.
    nfkd = unicodedata.normalize('NFKD', palavra )
    palavraSemAcento = u"".join([c for c in nfkd if not unicodedata.combining(c)])

    # Usa expressão regular para retornar a palavra apenas com números, letras e espaço
    return re.sub('[^a-zA-Z0-9 \\\]', '', palavraSemAcento)
#spark.udf.register("remove_caracter_especial", remove_caracter_especial)

# COMMAND ----------

# DBTITLE 1,Mapeamento dos campos de um dataframe
def mapFields(df):
  campos = ""
  i = 0
  for line in df.dtypes:
    if i == 0:
      campos = line[0] + " " + line[1]
    else:
      campos = campos + ", " + line[0] + " " + line[1]
    i += 1
  return campos

# COMMAND ----------

def createDatabase(database):
  spark.sql("CREATE DATABASE IF NOT EXISTS " + database)

# COMMAND ----------

def createTable(database, table, campos, pathDestino):
  spark.sql("""CREATE EXTERNAL TABLE IF NOT EXISTS {p_dbName}.{p_tbName} ( {p_Campos} ) 
               PARTITIONED BY (DAT_LOAD_DATE string) 
               stored as parquet location '{p_pathDestino}'""".format(p_dbName= database, p_tbName = table, p_Campos = campos, p_pathDestino = pathDestino))

# COMMAND ----------

def createDeltaTable(database, table, path):
  spark.sql(
  "CREATE TABLE IF NOT EXISTS {0}.{1}\
   USING DELTA location '{2}'".format(database, table, path))

# COMMAND ----------

def repairTable(dbName, tbName):
  spark.sql("""msck repair table {p_dbNameRaw}.{p_tbName}""".format(p_dbNameRaw=dbName, p_tbName = tbName))
