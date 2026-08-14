# -*- coding: utf-8 -*-
from airflow.hooks.base_hook import BaseHook
from airflow import DAG
from airflow.operators.dummy_operator import DummyOperator
from airflow.models import Variable
from airflow.contrib.operators.databricks_operator import DatabricksSubmitRunOperator
from datetime import datetime, timedelta
from okr.airflow_utils import db_utils, databricks_utils
from okr.airflow.dags import defaults

default_args = {
    'owner': 'analytics',
    'depends_on_past': True,
    'start_date': datetime(2022, 10, 13),
    'email': [Variable.get('top_kpi_alert_email')],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=10)
}

#data execucao do airflow
p_ano = "{{ execution_date.strftime('%Y') }}"

### TESTE COMMIT

dag = DAG('fluxo_dados_top_kpi' 
          ,schedule_interval='0 3 * * *'
          ,catchup=False
          ,default_args=default_args
          ,tags=['TOP KPI','Planejamento Estrategico', 'Mensal']
        )

dag.doc_md = 'Pipeline de engenharia de dados carga Top KPI.'

## VARIAVEIS GIT
cluster_id = "{{ var.value.databricks_east_us2_data_engineering_cluster_id }}"

#################################################
# Inicio do fluxo de dados
#################################################

inicio_userfiles = DummyOperator(
    task_id='inicio_userfiles',
    dag=dag)

# tabela DataSet
p_tabela = "dataset"
task_userfiles_to_raw_dataset = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="user_files_to_raw_dataset",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/00_copy_user_file",
            'base_parameters': {"tabela": p_tabela }                    
        },
        **defaults.databricks_extra_configs
    }
)

# tabela Pivot
p_tabela = "pivot"
task_userfiles_to_raw_pivot = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="user_files_to_raw_pivot",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/00_copy_user_file" ,
            'base_parameters': {"tabela": p_tabela }                    
        },
        **defaults.databricks_extra_configs
    }
)

#################################################
# INICIO - RAW TO STANDARDIZED
#################################################    


inicio_standardized = DummyOperator(
    task_id='inicio_standardized',
    dag=dag)

task_raw_to_standardized_cargo = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="raw_to_standardized_cargo",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/01_raw_to_standardized_cargo"        
        },
        **defaults.databricks_extra_configs
    }
)

task_raw_to_standardized_cenario = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="raw_to_standardized_cenario",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/01_raw_to_standardized_cenario"        
        },
        **defaults.databricks_extra_configs
    }
)

task_raw_to_standardized_categoria = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="raw_to_standardized_categoria",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/01_raw_to_standardized_categoria"        
        },
        **defaults.databricks_extra_configs
    }
)


task_raw_to_standardized_consolidacao = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="raw_to_standardized_consolidacao",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/01_raw_to_standardized_consolidacao"        
        },
        **defaults.databricks_extra_configs
    }
)

task_raw_to_standardized_guia_indicadores = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="raw_to_standardized_guia_indicadores",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/01_raw_to_standardized_guia_indicadores"        
        },
        **defaults.databricks_extra_configs
    }
)

task_raw_to_standardized_hierarquia = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="raw_to_standardized_hierarquia",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/01_raw_to_standardized_hierarquia"        
        },
        **defaults.databricks_extra_configs
    }
)

task_raw_to_standardized_kpi_exception = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="raw_to_standardized_kpi_exception",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/01_raw_to_standardized_kpi_exception"        
        },
        **defaults.databricks_extra_configs
    }
)

task_raw_to_standardized_metricas = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="raw_to_standardized_metricas",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/01_raw_to_standardized_metricas"        
        },
        **defaults.databricks_extra_configs
    }
)

task_raw_to_standardized_metricas_indicador = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="raw_to_standardized_metricas_indicador",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/01_raw_to_standardized_metricas_indicador"        
        },
        **defaults.databricks_extra_configs
    }
)

task_raw_to_standardized_participacao = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="raw_to_standardized_participacao",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/01_raw_to_standardized_participacao"        
        },
        **defaults.databricks_extra_configs
    }
)

task_raw_to_standardized_periodicidade = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="raw_to_standardized_periodicidade",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/01_raw_to_standardized_periodicidade"        
        },
        **defaults.databricks_extra_configs
    }
)

task_raw_to_standardized_spe = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="raw_to_standardized_spe",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/01_raw_to_standardized_spe"        
        },
        **defaults.databricks_extra_configs
    }
)

task_raw_to_standardized_pivot = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="raw_to_standardized_pivot",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/01_raw_to_standardized_pivot"        
        },
        **defaults.databricks_extra_configs
    }
)

task_raw_to_standardized_termosreais = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="raw_to_standardized_termosreais",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/01_raw_to_standardized_termosreais"        
        },
        **defaults.databricks_extra_configs
    }
)

task_raw_to_standardized_inflacao = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="raw_to_standardized_inflacao",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/01_raw_to_standardized_inflacao"        
        },
        **defaults.databricks_extra_configs
    }
)

#################################################
# FIM - RAW TO STANDARDIZED
#################################################    

#################################################
# INICIO - STANDARDIZED TO TRUSTED
#################################################    

inicio_trusted = DummyOperator(
    task_id='inicio_trusted',
    dag=dag)

task_standardized_to_trusted_apex_acompanhamento_status = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_apex_acompanhamento_status",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_apex_acompanhamento_status"        
        },
        **defaults.databricks_extra_configs
    }
)


task_standardized_to_trusted_cargo = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_cargo",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_cargo"        
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_cenario = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_cenario",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_cenario"        
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_categoria = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_categoria",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_categoria"        
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_consolidacao = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_consolidacao",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_consolidacao"        
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_guia_indicadores = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_guia_indicadores",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_guia_indicadores"        
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_hierarquia = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_hierarquia",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_hierarquia"        
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_kpi_exception = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_kpi_exception",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_kpi_exception"        
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_metricas = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_metricas",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_metricas"        
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_metricas_indicador = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_metricas_indicador",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_metricas_indicador"        
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_periodicidade = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_periodicidade",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_periodicidade"        
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_participacao = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_participacao",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_participacao"        
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_spe = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_spe",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_spe"        
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_termosreais = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_termosreais",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_termosreais"        
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_inflacao = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_inflacao",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_inflacao"        
        },
        **defaults.databricks_extra_configs
    }
)
7
#################################################
# FIM - STANDARDIZED TO TRUSTED
#################################################    

#################################################
# INICIO - STANDARDIZED TO TRUSTED - METRICAS REAL
#################################################    

inicio_trusted_metricas_real = DummyOperator(
    task_id='inicio_trusted_metricas_real',
    dag=dag)

task_standardized_to_trusted_gestao_desempenho_real = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_gestao_desempenho_real",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_gestao_desempenho_real",
        'base_parameters': {"ano": p_ano }            
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_gestao_desempenho_real_acum_periodo = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_gestao_desempenho_real_acum_periodo",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_gestao_desempenho_real_acum_periodo",
        'base_parameters': {"ano": p_ano }            
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_gestao_desempenho_real_regional = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_gestao_desempenho_real_regional",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_gestao_desempenho_real_regional",
        'base_parameters': {"ano": p_ano }            
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_gestao_desempenho_real_regional_acum = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_gestao_desempenho_real_regional_acum",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_gestao_desempenho_real_regional_acum",
        'base_parameters': {"ano": p_ano }            
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_gestao_desempenho_real_okr = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_gestao_desempenho_real_okr",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_gestao_desempenho_real_okr",
        'base_parameters': {"ano": p_ano }            
        },
        **defaults.databricks_extra_configs
    }
)


task_standardized_to_trusted_gestao_desempenho_real_okr_acum = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_gestao_desempenho_real_okr_acum",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_gestao_desempenho_real_okr_acum",
        'base_parameters': {"ano": p_ano }            
        },
        **defaults.databricks_extra_configs
    }
)

#################################################
# FIM - STANDARDIZED TO TRUSTED - METRICAS REAL
#################################################    



#################################################
# INICIO - STANDARDIZED TO TRUSTED - METRICAS PREVISTO
#################################################    

inicio_trusted_metricas_previsto = DummyOperator(
    task_id='inicio_trusted_metricas_previsto',
    dag=dag)


task_standardized_to_trusted_gestao_desempenho_previsto = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_gestao_desempenho_previsto",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_gestao_desempenho_previsto",
        'base_parameters': {"ano": p_ano }            
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_gestao_desempenho_previsto_acum_periodo = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_gestao_desempenho_previsto_acum_periodo",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_gestao_desempenho_previsto_acum_periodo",
        'base_parameters': {"ano": p_ano }            
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_gestao_desempenho_previsto_regional = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_gestao_desempenho_previsto_regional",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_gestao_desempenho_previsto_regional",
        'base_parameters': {"ano": p_ano }            
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_gestao_desempenho_previsto_regional_acum = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_gestao_desempenho_previsto_regional_acum",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_gestao_desempenho_previsto_regional_acum",
        'base_parameters': {"ano": p_ano }            
        },
        **defaults.databricks_extra_configs
    }
)

task_standardized_to_trusted_gestao_desempenho_previsto_okr = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_gestao_desempenho_previsto_okr",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_gestao_desempenho_previsto_okr",
        'base_parameters': {"ano": p_ano }            
        },
        **defaults.databricks_extra_configs
    }
)


task_standardized_to_trusted_gestao_desempenho_previsto_okr_acum = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="standardized_to_trusted_gestao_desempenho_previsto_okr_acum",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/02_standardized_to_trusted_gestao_desempenho_previsto_okr_acum",
        'base_parameters': {"ano": p_ano }            
        },
        **defaults.databricks_extra_configs
    }
)


#################################################
# FIM - STANDARDIZED TO TRUSTED - METRICAS PREVISTO
#################################################  

#################################################
# INICIO - REFINED
#################################################  

inicio_refined = DummyOperator(
    task_id='inicio_refined',
    dag=dag)

task_trusted_to_refined_dim_categoria = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="trusted_to_refined_dim_categoria",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/03_trusted_to_refined_dim_categoria"        
        },
        **defaults.databricks_extra_configs
    }
)

task_trusted_to_refined_dim_cenario = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="trusted_to_refined_dim_cenario",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/03_trusted_to_refined_dim_cenario"        
        },
        **defaults.databricks_extra_configs
    }
)

task_trusted_to_refined_dim_consolidacao = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="trusted_to_refined_dim_consolidacao",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/03_trusted_to_refined_dim_consolidacao"        
        },
        **defaults.databricks_extra_configs
    }
)

task_trusted_to_refined_dim_guia_indicadores = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="trusted_to_refined_dim_guia_indicadores",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/03_trusted_to_refined_dim_guia_indicadores"        
        },
        **defaults.databricks_extra_configs
    }
)

task_trusted_to_refined_dim_hierarquia = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="trusted_to_refined_dim_hierarquia",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/03_trusted_to_refined_dim_hierarquia"        
        },
        **defaults.databricks_extra_configs
    }
)

task_trusted_to_refined_dim_indicadores = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="trusted_to_refined_dim_indicadores",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/03_trusted_to_refined_dim_indicadores"        
        },
        **defaults.databricks_extra_configs
    }
)

task_trusted_to_refined_dim_inflacao = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="trusted_to_refined_dim_inflacao",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/03_trusted_to_refined_dim_inflacao"        
        },
        **defaults.databricks_extra_configs
    }
)

task_trusted_to_refined_dim_metrica_indicador = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="trusted_to_refined_dim_metrica_indicador",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/03_trusted_to_refined_dim_metrica_indicador"        
        },
        **defaults.databricks_extra_configs
    }
)

task_trusted_to_refined_dim_metricas = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="trusted_to_refined_dim_metricas",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/03_trusted_to_refined_dim_metricas"        
        },
        **defaults.databricks_extra_configs
    }
)

task_trusted_to_refined_dim_origem = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="trusted_to_refined_dim_origem",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/03_trusted_to_refined_dim_origem"        
        },
        **defaults.databricks_extra_configs
    }
)

task_trusted_to_refined_dim_participacao = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="trusted_to_refined_dim_participacao",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/03_trusted_to_refined_dim_participacao"        
        },
        **defaults.databricks_extra_configs
    }
)

task_trusted_to_refined_dim_periodicidade = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="trusted_to_refined_dim_periodicidade",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/03_trusted_to_refined_dim_periodicidade"        
        },
        **defaults.databricks_extra_configs
    }
)

task_trusted_to_refined_dim_spe = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="trusted_to_refined_dim_spe",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/03_trusted_to_refined_dim_spe"        
        },
        **defaults.databricks_extra_configs
    }
)

task_trusted_to_refined_fto_gestao_desempenho = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="trusted_to_refined_fto_gestao_desempenho",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/03_trusted_to_refined_fto_gestao_desempenho"        
        },
        **defaults.databricks_extra_configs
    }
)

task_trusted_to_refined_fto_gestao_metricas = DatabricksSubmitRunOperator(
    databricks_conn_id="databricks_east_us2",
    task_id="trusted_to_refined_fto_gestao_metricas",
    dag=dag,
    json={
        "existing_cluster_id": cluster_id,
        "notebook_task": {
            "notebook_path": "databricks-notebooks/pe/top_kpi/03_trusted_to_refined_fto_gestao_metricas"        
        }
    }
)


#################################################
# FIM - REFINED
#################################################  

fim = DummyOperator(
    task_id='fim',
    dag=dag)

inicio_userfiles >> [task_userfiles_to_raw_dataset,task_userfiles_to_raw_pivot] >> inicio_standardized

inicio_standardized >> [
 task_raw_to_standardized_cargo,
 task_raw_to_standardized_cenario ,
 task_raw_to_standardized_categoria,
 task_raw_to_standardized_consolidacao,
 task_raw_to_standardized_guia_indicadores,
 task_raw_to_standardized_hierarquia,
 task_raw_to_standardized_kpi_exception,
 task_raw_to_standardized_metricas,
 task_raw_to_standardized_metricas_indicador,
 task_raw_to_standardized_participacao,
 task_raw_to_standardized_periodicidade,
 task_raw_to_standardized_spe,
 task_raw_to_standardized_pivot,
 task_raw_to_standardized_termosreais,
 task_raw_to_standardized_inflacao  ] >> inicio_trusted
 
inicio_trusted >> [task_standardized_to_trusted_apex_acompanhamento_status ,
task_standardized_to_trusted_cargo,
task_standardized_to_trusted_cenario,
task_standardized_to_trusted_categoria,
task_standardized_to_trusted_consolidacao, 
task_standardized_to_trusted_guia_indicadores,
task_standardized_to_trusted_hierarquia,
task_standardized_to_trusted_kpi_exception,
task_standardized_to_trusted_metricas,
task_standardized_to_trusted_metricas_indicador,
task_standardized_to_trusted_participacao,
task_standardized_to_trusted_periodicidade,
task_standardized_to_trusted_spe,
task_standardized_to_trusted_termosreais,
task_standardized_to_trusted_inflacao ] >> inicio_trusted_metricas_real

inicio_trusted_metricas_real >> [task_standardized_to_trusted_gestao_desempenho_real ,
 task_standardized_to_trusted_gestao_desempenho_real_acum_periodo,
 task_standardized_to_trusted_gestao_desempenho_real_regional,
 task_standardized_to_trusted_gestao_desempenho_real_regional_acum,
 task_standardized_to_trusted_gestao_desempenho_real_okr,
 task_standardized_to_trusted_gestao_desempenho_real_okr_acum ] >> inicio_trusted_metricas_previsto 

inicio_trusted_metricas_previsto >> [task_standardized_to_trusted_gestao_desempenho_previsto ,
task_standardized_to_trusted_gestao_desempenho_previsto_acum_periodo,
 task_standardized_to_trusted_gestao_desempenho_previsto_regional,
 task_standardized_to_trusted_gestao_desempenho_previsto_regional_acum,
 task_standardized_to_trusted_gestao_desempenho_previsto_okr,
task_standardized_to_trusted_gestao_desempenho_previsto_okr_acum ] >> inicio_refined

inicio_refined >> [
 task_trusted_to_refined_dim_categoria,
 task_trusted_to_refined_dim_cenario ,
 task_trusted_to_refined_dim_consolidacao ,
 task_trusted_to_refined_dim_guia_indicadores,
 task_trusted_to_refined_dim_hierarquia,
 task_trusted_to_refined_dim_indicadores,
 task_trusted_to_refined_dim_inflacao,
 task_trusted_to_refined_dim_metrica_indicador,
 task_trusted_to_refined_dim_metricas,
 task_trusted_to_refined_dim_origem,
 task_trusted_to_refined_dim_participacao,
 task_trusted_to_refined_dim_periodicidade,
 task_trusted_to_refined_dim_spe 
 
  ] >> task_trusted_to_refined_fto_gestao_desempenho >> task_trusted_to_refined_fto_gestao_metricas  >> fim


