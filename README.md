## Stack

- **Storage de aterrissagem:** Azure Blob Storage - Free Azure
- **Plataforma:** Databricks (Free Edition) + Unity Catalog 
- **Processamento:** PySpark + Delta Lake
- **Consumo:** Databricks SQL + Lakeview Dashboard
- **Secrets:** Databricks Secret Scope `azure-storage` (SAS token)

## Estrutura do repositório

```
.
├── README.md
├── data/                                       # amostras dos CSVs originais (reference only)
│   ├── abi_bus_case1_beverage_channel_group.csv
│   └── abi_bus_case1_beverage_sales.csv
├── docs/
│   ├── case_instructions.pdf                   # briefing original do case
│   └── pipeline_flow.png                       # diagrama ponta-a-ponta da pipeline
├── dashboard/
│   └── beverage_sales_analytics.lvdash.json    # export do dashboard Databricks (Lakeview)
├── src/
│   ├── bronze/                                 # ingestão raw → delta
│   │   ├── channel_group.py
│   │   └── sales.py
│   ├── silver/                                 # modelagem dimensional (star schema)
│   │   └── dimensional_model.py
│   └── gold/                                   # summary tables para consumo BU
│       └── summary_tables.py
└── queries/                                    # respostas às perguntas de negócio (item 4 do case)
    ├── q1_top3_trade_groups_by_region.sql
    ├── q2_brand_sales_per_month.sql
    └── q3_lowest_brand_per_region.sql
```

## Fluxo da pipeline

![Pipeline flow](docs/pipeline_flow.png)

### 1. Bronze — ingestão bruta

- Download via SAS token (URL assinada) para volume temporário, depois ingestão em Spark e remoção do arquivo local.
- Colunas de metadata: `_ingestion_ts`, `_file_name`.
- Normalização de nomes das colunas
- Escrita em Delta com `mergeSchema`

### 2. Silver — modelagem dimensional

```
                ┌────────────┐
                │  dim_date  │
                └─────┬──────┘
                      │
 ┌────────────┐  ┌────┴─────┐  ┌──────────────┐
 │ dim_brand  ├──┤ fact_    ├──┤ dim_channel  │
 └────────────┘  │  sales   │  └──────────────┘
                 └────┬─────┘
       ┌──────────────┼──────────────┐
 ┌─────┴──────┐                ┌─────┴────────┐
 │ dim_region │                │ dim_package  │
 └────────────┘                └──────────────┘
```

### 3. Gold — summary tables

Tabelas agregadas que respondem aos KPIs pedidos.

### Dashboard

Consumo e exibição dos dados relacionados a modelagem e tabelas agragadas

## Decisões de design

- **Medallion (Bronze/Silver/Gold)** — separa ingestão, modelagem e consumo.
- **Star schema na Silver** — facilita o desenho das agregações da Gold e mantém o modelo legível para a BU. Dims com surrogate keys (`row_number()`).
- **Summary tables na Gold** — pré-agrega os KPIs.

## Next steps (pós-MVP)
- **Fonte dos dados** Fonte produtiva, banco de dados ou arquivos de processo de mensageria + Criação de External Location e conector nativo (se houver)
- **Ingestão incremental** com Auto Loader / CDF em vez de `overwrite` total.
- **Schema enforcement** (Delta schema / Great Expectations) na bronze, verificação das transformações nas modelagens e uniquicidade das chaves.
- **Particionamento** Utilizar cluster by auto para particionamento otimizado de acordo com a necessidade.
- **Catalogação**: descrição de tabelas/colunas no Unity Catalog + lineage.
- **CI/CD**: deploy dos notebooks via Databricks Asset Bundles.
- **Qualidade de dados**: testes automatizados (counts, nulls em chaves de junção, regras de negócio — ex.: % de devolução por região).

