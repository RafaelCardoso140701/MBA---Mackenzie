# MBA em Engenharia de Dados — Mackenzie

Trabalhos e projetos das disciplinas do MBA em Engenharia de Dados da
Universidade Presbiteriana Mackenzie.

**Rafael Cardoso Nascimento**

## Disciplinas

| Pasta | Disciplina | Conteúdo |
|---|---|---|
| [`arquitetura-de-dados/`](arquitetura-de-dados/) | Arquitetura de Dados | Data Mesh, Mercado Inteligente, Governança e Segurança, estratégia de dados para supermercados |
| [`big-data-processing/`](big-data-processing/) | Big Data Processing | **Projeto final:** pipeline Medallion com PySpark, Airflow e Docker |
| [`cloud-computing-e-sre/`](cloud-computing-e-sre/) | Cloud Computing e SRE | Laboratórios AWS: SageMaker Unified Studio, Athena, Lakehouse, compartilhamento de Data Product, ML e campanha HTML; arquitetura medallion com S3 Tables (Iceberg) e Glue Materialized Views; leitura crítica sobre SRE e valor na nuvem |
| [`dados-e-analytics-organizacoes/`](dados-e-analytics-organizacoes/) | Dados e Analytics nas Organizações | Matriz TOWS e trabalho final |
| [`data-prep-and-transformation/`](data-prep-and-transformation/) | Data Prep & Transformation | Base Olist com DuckDB: diagnóstico das fontes, engenharia reversa e formas normais, modelo estrela / snowflake / Data Vault, limpeza bronze → silver e gold com OBT, série temporal e enriquecimento, texto e JSON, pipeline com testes, carga incremental e quarentena |
| [`data-science-experience/`](data-science-experience/) | Data Science Experience | Análise exploratória de gêneros musicais, EDA com pandas-profiling |
| [`data-visualization/`](data-visualization/) | Data Visualization | Dashboards publicados no Tableau Public e base SARESP do trabalho final |
| [`desenvolvimento-profissional/`](desenvolvimento-profissional/) | Desenvolvimento Profissional | PDI e mentoring |
| [`linguagens-de-programacao/`](linguagens-de-programacao/) | Linguagens de Programação para Dados e Analytics | Análise de cancelamentos, lead time de entrega, segmentação RFM, meios de pagamento, EDA Olist |

## Destaque

**[Projeto Final — Big Data Processing](big-data-processing/projeto-final/)**

Pipeline de produção containerizado que processa 1,5 milhão de registros de
vendas de e-commerce: ingestão multi-formato, arquitetura Medallion, seis
validações de qualidade com quarentena funcional e orquestração via Apache
Airflow. Sobe inteiro com um `docker compose up`.

PySpark 3.5 · Airflow 2.8 · Docker Compose · Parquet
