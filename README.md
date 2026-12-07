# Bikes Lakehouse: rebalanceamento de bikes compartilhadas no Databricks

Projeto ponta a ponta em **Databricks**: ingestão de dados abertos de bikes compartilhadas (Citi Bike NYC), arquitetura medallion com **Lakeflow Declarative Pipelines (DLT)**, governança com **Unity Catalog**, orquestração com **Lakeflow Jobs (Workflows)** via **Databricks Asset Bundles**, e um modelo de previsão de demanda com **MLflow** + **UC Model Registry** que gera, de hora em hora, uma **lista de estações que vão esvaziar ou lotar** nas próximas horas.

Todos os notebooks estão em `.ipynb` e rodam em **compute serverless** (funciona no Free Edition).

---

## O problema

Todo sistema de bikes compartilhadas sofre com desbalanceamento: de manhã as estações residenciais esvaziam e as do centro lotam, e à tarde o fluxo se inverte. Caminhões de rebalanceamento são caros, então a pergunta da operação é:

> **Em quais estações devo levar ou retirar bikes agora, considerando o estado atual, a hora, o dia e o clima das próximas horas?**

## Arquitetura

```mermaid
flowchart LR
    subgraph Fontes
        A1[GBFS ao vivo<br/>station_status / information]
        A2[Citi Bike tripdata<br/>CSV mensal - S3]
        A3[Open-Meteo<br/>histórico + previsão]
    end

    subgraph UC["Unity Catalog: bikes_lakehouse"]
        V[(raw.landing<br/>Volume)]
        subgraph DLT["Lakeflow Declarative Pipeline: bikes_medallion"]
            B[bronze<br/>Auto Loader]
            S[silver<br/>expectations, quarentena, SCD2]
            G[gold<br/>materialized views]
        end
        F[ml.station_hour_features<br/>feature table PK + TIMESERIES]
        M[[UC Models<br/>departures / arrivals<br/>@champion / @challenger]]
        R[gold.rebalancing_recommendations]
        O[ops.pipeline_event_log]
    end

    A1 & A2 & A3 -->|notebooks 01-03| V --> B --> S --> G --> F
    F -->|06 MLflow| M
    G & M -->|07 spark_udf| R
    DLT -.-> O
```

### Jobs (definidos em `resources/jobs.yml`)

| Job | Quando | Tasks |
|---|---|---|
| `bikes_backfill` | manual (carga inicial) | setup UC → ingestão (trips, clima, GBFS em paralelo) → pipeline → features → **for-each** treino (departures, arrivals) → scoring → relatório de qualidade |
| `bikes_live_rebalancing` | de hora em hora | GBFS + previsão do tempo → pipeline → recomendações |
| `bikes_monthly_retrain` | dia 15 de cada mês | mês anterior de viagens + clima → pipeline → features → retreino champion/challenger → qualidade |

## Estrutura do repositório

```
databricks.yml                         Asset Bundle (targets dev/prod, variáveis)
resources/
  pipeline.yml                         Pipeline Lakeflow (serverless, event log em ops)
  jobs.yml                             3 jobs, for-each, pipeline_task, retries, health rules
pipelines/
  bikes_medallion_pipeline.ipynb       bronze/silver/gold declarativos
notebooks/
  _config.ipynb                        widgets, nomes UC, funções compartilhadas
  00_setup_unity_catalog.ipynb         catálogo, schemas, volume, tags, grants
  01_ingest_gbfs.ipynb                 snapshot ao vivo das estações (GBFS)
  02_ingest_trips_history.ipynb        download idempotente das viagens históricas
  03_ingest_weather.ipynb              clima histórico + previsão (Open-Meteo)
  04_delta_lake_deep_dive.ipynb        MERGE, CDF, time travel, RESTORE, clustering, clone
  05_feature_engineering.ipynb         grade estação x hora, feature table com PK
  06_train_demand_model.ipynb          MLflow, tuning, baseline, champion/challenger
  07_batch_inference_rebalancing.ipynb scoring com spark_udf + mapa de rebalanceamento
  08_governance_and_quality.ipynb      event log, lineage, row filter, column mask, monitor
sql/
  dashboard_queries.sql                consultas para um AI/BI Dashboard
docs/img/                              prints do workspace
```

## O que cada recurso do Databricks resolve aqui

| Recurso | Onde | Para quê |
|---|---|---|
| **Unity Catalog**: catálogo, schemas, **Volumes** | `00`, todos | governança única para arquivos, tabelas, features e modelos |
| Tags, comentários, `information_schema` | `00`, `05`, `08` | descoberta e documentação no Catalog Explorer |
| **Grants** por grupo | `00` | analistas leem só `gold`; engenheiros escrevem em bronze/silver/gold/ml |
| **Row filter / column mask** | `08` | parceiro vê só viagens de membros e coordenadas arredondadas |
| **Lineage** (`system.access.table_lineage`) | `08` | rastrear do CSV até a recomendação |
| **Auto Loader** (`cloudFiles`) | pipeline | ingestão incremental, schema evolution / rescue |
| **Lakeflow Declarative Pipelines** | pipeline | streaming tables + materialized views, DAG automático |
| **Expectations** (`expect`, `expect_all_or_drop`) | pipeline | qualidade com métricas no event log |
| **Padrão de quarentena** | `silver.trips_quarantine` | nada é descartado em silêncio; motivo em `failed_rules` |
| **AUTO CDC / `apply_changes` SCD2** | `silver.dim_station` | histórico de mudanças de capacidade/localização das estações |
| **Liquid clustering** | pipeline, `04`, `05` | layout físico sem partições fixas |
| **Delta**: MERGE, CDF, time travel, RESTORE, constraints, shallow clone, schema evolution | `04` | operações do dia a dia de um lakehouse |
| **Feature table** (PK + TIMESERIES) | `05` | features reutilizáveis e versionadas no UC |
| **MLflow** tracking, runs aninhadas, datasets, figuras, assinatura | `06` | experimento reprodutível |
| **UC Model Registry** + **aliases** | `06`, `07` | champion/challenger e rollback trocando um ponteiro |
| `mlflow.pyfunc.spark_udf` | `07` | scoring distribuído |
| **Lakeflow Jobs**: for-each, `pipeline_task`, `run_if`, retries, health rules, schedules | `resources/jobs.yml` | orquestração |
| **Asset Bundles** (dev/prod) | `databricks.yml` | CI/CD e infraestrutura como código |
| Lakehouse Monitoring (data profiling) | `08` (opcional) | drift e estatísticas da feature table |

## Modelo

- **Alvos:** partidas e chegadas por estação por hora (dois modelos).
- **Features:** hora, dia da semana, fim de semana, clima (temperatura, sensação, umidade, chuva, neve, vento, nuvens, código WMO), localização e **perfil histórico** da estação (média e desvio por hora x tipo de dia, calculados numa janela anterior ao treino, sem vazamento).
- **Algoritmo:** `HistGradientBoostingRegressor` com perda **Poisson** (contagens com muitos zeros).
- **Validação temporal:** `perfil | fit | val | teste`. A busca de hiperparâmetros usa a validação; a avaliação final usa o teste.
- **Baseline:** o próprio perfil histórico (o que se faria numa planilha). O run registra o lift de MAE contra ele.
- **Promoção:** a nova versão só vira `@champion` se bater o campeão atual no mesmo teste; senão vira `@challenger`.

A recomendação final projeta o estoque ao fim do horizonte:

```
bikes_projetadas = bikes_agora - soma(partidas previstas) + soma(chegadas previstas)
```

Estações abaixo do colchão de segurança entram como `RISCO_VAZIA`, as sem docas como `RISCO_CHEIA`, com a quantidade sugerida de bikes a mover e uma prioridade.

## Como rodar

### Pré-requisitos
- Workspace Databricks com Unity Catalog e serverless (o **Free Edition** serve).
- Databricks CLI autenticada (`databricks auth login --host <workspace>`) ou a extensão Databricks do VS Code.

### 1. Catálogo
Em contas com *Default Storage* (Free Edition / trial), a API REST não cria catálogo sem `MANAGED LOCATION`, mas o SQL cria. Rode uma vez num SQL editor:

```sql
CREATE CATALOG IF NOT EXISTS bikes_lakehouse;
CREATE SCHEMA IF NOT EXISTS bikes_lakehouse.ops;
```

O restante (schemas, volume, tags) o notebook `00` cria.

### 2. Deploy e carga inicial

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run bikes_backfill -t dev
```

O backfill baixa 3 meses de viagens (~13 milhões de linhas; `start_month`/`end_month` são parâmetros do job), treina os dois modelos e gera a primeira lista de rebalanceamento.

### 3. Operação contínua
Despause `bikes_live_rebalancing` (de hora em hora) e `bikes_monthly_retrain` (mensal) na UI de Jobs. Em `dev` os schedules ficam pausados por padrão.

### Rodando notebooks avulsos
Abra a pasta do bundle no workspace (ou um Git folder com este repo), conecte a serverless e rode na ordem `00 → 01 → 02 → 03`, depois o pipeline, depois `05 → 06 (target=departures) → 06 (target=arrivals) → 07`. O `04` e o `08` são independentes.

### Outra cidade
O GBFS é um padrão aberto. Troque `gbfs_root_url`, `timezone`, `latitude` e `longitude` nas variáveis do bundle. O histórico de viagens (`02`) é específico da Citi Bike; para outra cidade, adapte o download mantendo o schema da silver.

## Prints

| | |
|---|---|
| Pipeline Lakeflow (DAG) | ![pipeline](docs/img/pipeline_dag.png) |
| Job de backfill | ![job](docs/img/job_backfill.png) |
| Catálogo no Unity Catalog | ![catalog](docs/img/catalog_explorer.png) |
| Experimento MLflow | ![mlflow](docs/img/mlflow_experiment.png) |
| Lista de rebalanceamento | ![mapa](docs/img/rebalancing_map.png) |

## Fontes de dados
- [Citi Bike System Data](https://citibikenyc.com/system-data): viagens históricas (licença Citi Bike Data License Agreement).
- [GBFS](https://github.com/MobilityData/gbfs): feed em tempo real da Citi Bike.
- [Open-Meteo](https://open-meteo.com/): clima histórico e previsão (CC BY 4.0).

## Próximos passos
- Feriados como feature e eventos (jogos, shows).
- Online table + Model Serving para consulta em tempo real por estação.
- AI/BI Dashboard versionado no bundle (`resources/*.lvdash.json`).
- Otimização de rota dos caminhões a partir das recomendações.
