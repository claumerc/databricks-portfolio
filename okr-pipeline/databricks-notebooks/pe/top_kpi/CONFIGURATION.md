# Configuração segura do Top KPI

Os notebooks exigem as propriedades abaixo no Spark configuration do cluster ou job. Os valores devem ser configurados por ambiente e não devem ser versionados neste repositório.

```text
spark.top_kpi.database.standardized <standardized-database>
spark.top_kpi.database.trusted <trusted-database>
spark.top_kpi.database.refined <refined-database>
spark.top_kpi.secrets.scope <secret-scope>
spark.top_kpi.secrets.azure_sql.host_key <host-secret-key>
spark.top_kpi.secrets.azure_sql.password_key <password-secret-key>
spark.top_kpi.secrets.azure_sql.user_key <user-secret-key>
spark.top_kpi.secrets.azure_sql.database_key <database-secret-key>
```

O endereço do Data Lake continua sendo obtido da propriedade já utilizada pelo projeto:

```text
spark.okr.datalake.default <abfss-root>
```

Não inclua valores reais desses campos em código, notebooks, logs ou arquivos versionados.
