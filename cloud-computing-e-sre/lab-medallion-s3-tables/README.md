# Laboratório AWS — Arquitetura medallion com S3 Tables e Materialized Views

## Contexto

Atividade prática baseada em um workshop do **AWS Workshop Studio**. No cenário fictício da **UrbanRide**, uma empresa de corridas por aplicativo, os eventos de viagem chegam ao data lake e alimentam dashboards operacionais, métricas de motoristas e análises de demanda. Hoje isso exige jobs do Glue ETL, uma DAG do Airflow e lógica própria de detecção de mudanças. O objetivo é substituir esse pipeline por instruções SQL declarativas.

## Tecnologias utilizadas

Amazon S3 Tables · Apache Iceberg · AWS Glue Materialized Views · Amazon SageMaker Unified Studio · Athena Spark · AWS CloudFormation · PySpark · SQL

## Arquitetura

```text
Bronze (Iceberg em S3 Tables) — dados brutos, inseridos diretamente
    ↓ REFRESH
Silver MV — tipos corrigidos, filtros de qualidade e colunas derivadas
    ↓ REFRESH (agendado: EVERY 1 DAY)
Gold MVs — métricas diárias por cidade e desempenho por tipo de veículo → consultas no Athena
```

## Etapas do laboratório

| Etapa | Implementação / evidência |
|---|---|
| 1. Infraestrutura | Stack `Workshop-Infrastructure` no CloudFormation com status `CREATE_COMPLETE` |
| 2. Configuração | Inicialização do Spark (`sparkutils.init()`) e do catálogo do S3 Tables no SageMaker Unified Studio |
| 3. Bronze | Geração de 300 viagens sintéticas e gravação na tabela Iceberg `trips_bronze` |
| 4. Silver | MV `mv_trips_silver`: conversão de timestamps, filtros de registros inválidos, `revenue_per_mile` e `rating_category` |
| 5. Gold | MVs `mv_city_daily_metrics` e `mv_vehicle_performance` com `SCHEDULE REFRESH EVERY 1 DAY` |
| 6. Gestão das MVs | `SHOW VIEWS`, `DESCRIBE EXTENDED`, `REFRESH` (incremental e `FULL`) e `ALTER ... SCHEDULE` |
| 7. Propagação | INSERT, UPDATE (`MERGE`) e DELETE no Bronze propagados até o Gold |

Todas as etapas estão no [notebook executado](notebooks/medallion_notebook.ipynb), com as saídas salvas.

## Resultados

| Camada | Estado inicial | Estado final |
|---|---|---|
| Bronze | 300 viagens | 302 viagens (+3 inseridas, −1 excluída) |
| Silver | 300 viagens | 302 viagens |
| Gold | 203 viagens concluídas · US$ 11.466,09 | 205 viagens concluídas · US$ 11.530,09 |

A diferença de US$ 64,00 na receita corresponde aos US$ 14,00 da `DEMO_TRIP_003` mais os US$ 50,00 da `DEMO_TRIP_002` após o UPDATE. A `DEMO_TRIP_001` foi excluída antes do refresh final.

## Aprendizados

- **Declarativo:** a transformação é escrita em SQL; a AWS cuida da detecção de mudanças, do processamento incremental, do agendamento e da computação.
- **Incremental:** o `REFRESH` processa apenas dados novos ou alterados.
- **Exclusões:** só propagam com `REFRESH MATERIALIZED VIEW ... FULL`.
- **Agendamento:** `SCHEDULE REFRESH EVERY N DAYS/HOURS` substitui a orquestração externa.

## Notas técnicas e limitações

- Os dados são sintéticos e não têm registros inválidos; por isso 100% das viagens passaram pela validação do Silver, e os filtros de qualidade não chegaram a ser testados.
- No Silver, o `CASE` de `rating_category` classifica como `Low` as viagens sem nota (canceladas, com `rating` nulo). Uma correção seria tratar `rating IS NULL` como categoria própria.
- O notebook depende do ambiente do workshop (conta sandbox, stack do CloudFormation e Athena Spark no SageMaker Unified Studio); não é executável localmente.
- O ID da conta AWS e o identificador do table bucket foram substituídos por `<ACCOUNT_ID>` e `<TABLE_BUCKET_ID>` nas saídas do notebook.

## Referências

- [Using materialized views with AWS Glue](https://docs.aws.amazon.com/glue/latest/dg/materialized-views.html)
- [Using materialized views with Amazon EMR](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-spark-materialized-views.html)
- [Query AWS Glue Data Catalog materialized views](https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg-gdc-mv.html)
- [Working with Amazon S3 Tables](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables.html)
- [AWS Glue Pricing](https://aws.amazon.com/glue/pricing/)
