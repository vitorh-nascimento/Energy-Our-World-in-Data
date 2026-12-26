# Energy with Our World in Data

Pipeline de dados no Databricks que organiza a base pública de energia do Our World in Data em camadas Bronze, Silver e Gold.

## Problema

A base original é um único CSV com mais de 100 colunas, uma linha por local e ano. Ela mistura países com agregados (Europa, OCDE, grupos de renda), então uma soma simples conta o mesmo dado mais de uma vez.

O projeto separa os países, define o tipo de cada coluna e monta um modelo com dimensão e fatos. Com ele dá para responder perguntas como: quanto da eletricidade de cada país vem de fontes renováveis?

## Fonte dos dados

- Base: [owid/energy-data](https://github.com/owid/energy-data), do Our World in Data.
- Licença: o que o Our World in Data produz está sob [Creative Commons BY 4.0](https://creativecommons.org/licenses/by/4.0/), que exige citar a fonte e os autores. Os dados de terceiros incluídos na base (Ember, Energy Institute, EIA e outros) seguem a licença de cada um.
- Autores da base: Pablo Rosado, Hannah Ritchie, Edouard Mathieu e Max Roser.
- Situação: o repositório da fonte foi arquivado em 15/12/2026. O arquivo usado aqui continua disponível, mas os dados pararam em 27/04/2026. A [nova versão](https://ourworldindata.org/datasets/energy/owid-energy) mudou os nomes das colunas e a forma de medir energia primária.

## Camadas

| Camada | Tabela | Conteúdo |
|---|---|---|
| Bronze | `bronze_layer.energy` | CSV original, tudo como texto, com data, lote e origem da ingestão |
| Silver | `silver_layer.country` | Países com código ISO |
| Silver | `silver_layer.energy` | Colunas usadas na Gold, com tipo definido, só para países com código ISO |
| Gold | `gold_layer.dim_country` | Dimensão de países |
| Gold | `gold_layer.fact_energy` | Fatos: uma linha por país e ano, com geração por fonte, demanda, consumo de energia primária e emissões da eletricidade |

Todas ficam no catálogo `our_world_in_data`. Locais sem código ISO na fonte ficam fora da Silver e da Gold. Isso inclui os agregados e também o Kosovo.

O notebook `3_3_Gold_Quality_Check` testa 8 regras, como país e ano repetidos, valores negativos e soma das fontes. Se alguma falhar, ele para com erro.

## Consulta final

O notebook `3_4_Gold_Analysis_Renewables` calcula a parte renovável da eletricidade gerada em quatro países.

![Parte da eletricidade gerada por fontes renováveis no Brasil, Alemanha, China e Estados Unidos, de 2000 a 2025](docs/renovaveis_por_pais.png)

Gráfico gerado pelo próprio notebook em um Spark local, com o arquivo público de 27/04/2026.

## Como executar

Você precisa de um workspace Databricks com Unity Catalog, permissão para criar catálogo e acesso à internet para baixar o CSV.

1. No Databricks, crie uma Git folder com este repositório na sua pasta de usuário, mantendo o nome `Energy-Our-World-in-Data`.
2. Rode os notebooks nesta ordem:
   1. `Notebooks/0_Structure/0_1_CreatingCatalog`
   2. `Notebooks/1_Bronze/1_1_Bronze_Insert_Energy`
   3. `Notebooks/2_Silver/2_2_Silver_Tranform_Country`
   4. `Notebooks/2_Silver/2_3_Silver_Transform_Energy`
   5. `Notebooks/3_Gold/3_1_Gold_Dimension_Country`
   6. `Notebooks/3_Gold/3_2_Gold_Fact_Energy`
   7. `Notebooks/3_Gold/3_3_Gold_Quality_Check`
   8. `Notebooks/3_Gold/3_4_Gold_Analysis_Renewables`

O notebook `2_1_Silver_Filtered_and_Cleaned_Energy` é a exploração inicial e não faz parte da execução.

### Jobs

A pasta `Jobs` tem a definição dos jobs, um por camada, e `Job_ETL_Energy`, que chama os três em sequência. Os `job_id` são do workspace do autor. Em outro workspace, troque `w.jobs.reset(...)` por `w.jobs.create(...)` (a linha comentada no fim de cada arquivo) e coloque os IDs novos em `Job_ETL_Energy.py`.

## O que já foi testado

Em 26/12/2026, os 8 notebooks da lista acima rodaram em sequência no Databricks, em computação serverless, com o arquivo público de 27/04/2026.

- A tabela de fatos ficou com 17.265 linhas de 220 países. A quantidade de valores preenchidos e a soma de cada coluna são iguais às do CSV original.
- As 8 regras de qualidade passaram. Em um teste local, com uma amostra e erros provocados, a checagem acusou todos eles.
- As tarefas dos três jobs por camada também rodaram, como execução avulsa. Os dados da Gold não mudaram ao rodar de novo.

O job `ETL_Energy`, que chama os três em sequência, ainda não foi executado nesta versão.

## O que falta

- Criar os jobs e executar `ETL_Energy` de ponta a ponta.
- Migrar para a nova versão da base do Our World in Data.
- Montar um dashboard sobre a camada Gold.
