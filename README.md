# Energia no mundo

[![CI](https://github.com/vitorh-nascimento/Energy-Our-World-in-Data/actions/workflows/ci.yml/badge.svg)](https://github.com/vitorh-nascimento/Energy-Our-World-in-Data/actions/workflows/ci.yml)

Pipeline no Databricks que transforma a base pública de energia do Our World in Data em um modelo confiável, com dashboard e um Genie Space para perguntas em português.

![Dashboard Energia no mundo: eletricidade gerada, parte renovável, carbono por kWh e evolução por fonte](docs/dashboard.png)

## Problema

A base é um CSV com 130 colunas e uma linha por lugar e ano. "Lugar" pode ser o Brasil, a Europa, a OCDE ou o mundo inteiro, tudo na mesma coluna. Somar essa coluna conta o mesmo dado várias vezes:

| Eletricidade gerada em 2024 | TWh |
|---|---:|
| Todas as linhas somadas | 248.902 |
| Linha "World" | 30.930 |
| Só países com código ISO | 30.813 |

O projeto separa os países dos agregados, define o tipo de cada coluna e confere o total a cada carga.

O dataset também mostra a diferença entre eletricidade e energia total, que inclui transporte e calor:

| Parte renovável em 2024 | Eletricidade | Energia total |
|---|---:|---:|
| Brasil | 87,3% | 35,8% |
| Mundo (soma dos países) | 32,0% | 8,1% |

## Arquitetura

```mermaid
flowchart LR
    A[CSV do Our World in Data] --> B[Bronze<br/>texto original]
    B --> C[Silver<br/>tipos e países com ISO]
    C --> D[Gold<br/>dim_country e fact_energy]
    D --> E{17 regras<br/>de qualidade}
    E -->|falhou| X[Job termina com erro]
    D --> F[Metric view<br/>energy_metrics]
    F --> G[Dashboard]
    F --> H[Genie Space]
```

| Camada | Tabela | Conteúdo |
|---|---|---|
| Bronze | `bronze_layer.energy` | CSV original como texto, com data, lote, origem e hash do arquivo |
| Silver | `silver_layer.country` | Países com código ISO e nome em português |
| Silver | `silver_layer.energy` | Colunas usadas na Gold, com tipo definido |
| Gold | `gold_layer.dim_country` | Dimensão com 220 países |
| Gold | `gold_layer.fact_energy` | Uma linha por país e ano: 17.480 linhas |
| Gold | `gold_layer.energy_metrics` | Metric view com as medidas do dashboard e do Genie |

Tudo fica no catálogo `our_world_in_data`. Job, dashboard e Genie Space são criados por um Databricks Asset Bundle ([databricks.yml](databricks.yml)).

## Decisões

- **Contrato com a fonte.** Em 2026 o Our World in Data trocou os nomes das colunas. Antes de gravar, a Bronze confere se as colunas necessárias existem. Se faltar alguma, o job para e diz qual.
- **Só grava o que mudou.** Cada linha tem um hash. Rodar o job de novo com o mesmo arquivo não altera a tabela de fatos.
- **Chave por código ISO.** Se a fonte mudar o nome de um país, a linha é atualizada e a chave continua a mesma.
- **Percentual é soma dividida por soma.** A tabela de fatos guarda só valores em TWh. A conta fica na metric view, uma vez só.
- **O total é conferido.** Duas das 17 regras comparam a soma dos países com a linha "World", de 2000 a 2024, com 1% de folga: uma para a eletricidade, outra para a energia total. Uma terceira confere a parte fóssil da energia, com folga de 1 ponto percentual.
- **Dados fora do bundle.** Catálogo e schemas são criados por um notebook. Assim, `databricks bundle destroy` remove job, dashboard e Genie, mas não apaga os dados.

## Genie Space

As fontes, instruções e perguntas de teste ficam em [spaces/energia_no_mundo](spaces/energia_no_mundo), em YAML. O [GenieOps](https://github.com/vitorh-nascimento/databricks-genie-ops) valida esses arquivos e gera o JSON que o bundle publica.

São 41 perguntas de teste, cada uma com o SQL esperado, e toda medida aparece em pelo menos uma. Elas cobrem os erros mais prováveis: total mundial, ano incompleto, nome em português, percentual de um grupo de países e energia total em vez de eletricidade.

Em 29/12/2026 o Genie publicado respondeu às 41 perguntas e a uma versão de cada uma com outras palavras. O GenieOps executou o SQL de cada resposta e comparou os valores com os do SQL esperado, aceitando colunas a mais:

| Rodada | Perguntas originais | Com outras palavras |
|---|---:|---:|
| Primeira | 38 de 41 | 40 de 41 |
| Depois dos ajustes | 41 de 41 | 41 de 41 |

Na primeira rodada, três respostas vieram sem arredondar e uma usou `MEASURE()` no `WHERE`, que o Databricks recusa. As instruções do Genie passaram a tratar dos dois casos. O gabarito de um ranking também foi corrigido: ele ordenava pelo valor arredondado e criava um empate.

### Perguntas novas

As instruções foram ajustadas com essas mesmas perguntas, então acertar todas não garante acerto em perguntas novas. Por isso, no mesmo dia, o Genie respondeu a dois conjuntos que não estão no repositório. Cada pergunta foi feita duas vezes:

| Conjunto | Com valor esperado | Sobre os limites da base |
|---|---:|---:|
| Antes das últimas instruções | 44 de 48 | 16 de 16 |
| Depois, com outras perguntas | 47 de 48 | 9 de 12 |

As perguntas sobre limites pedem o que a base não tem, como preço ou União Europeia, ou exigem um aviso, como o de que 2025 está incompleto.

O primeiro conjunto mostrou três erros: usar 2024 para "ano passado", responder a soma de dez anos como média e dar o 1º lugar ao Brasil em um ranking em que ele é o 4º. Quatro instruções novas tratam desses casos e do arredondamento. Repetidas três vezes, as três perguntas vieram certas. As 82 respostas do teste anterior continuaram certas.

A comparação automática aprovou 38 e 44 das 48 respostas. As outras foram conferidas à mão, e entraram como certas as que tinham diferença de 0,1 no arredondamento, sinal trocado só no resultado do SQL ou gabarito ruim. Os dois conjuntos têm perguntas diferentes, então a passagem de 44 para 47 não mede sozinha o efeito das instruções.

## Como executar

Você precisa de um workspace Databricks com Unity Catalog, permissão para criar catálogo e o [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) autenticado.

```bash
databricks bundle deploy --select jobs.etl_energia
databricks bundle run etl_energia
databricks bundle deploy
```

Na primeira vez, a ordem importa: o Databricks só cria o Genie Space se a metric view já existir, e quem cria a metric view é o job. Repita os três comandos, na mesma ordem, sempre que uma medida for criada ou alterada na metric view. Nos outros casos, basta `databricks bundle deploy`.

O bundle procura um SQL warehouse chamado `Serverless Starter Warehouse`, o nome usado no Free Edition. Para usar outro, acrescente `--var warehouse_id=<ID>` aos comandos de deploy.

O job tem um agendamento mensal, criado pausado.

Para medir a qualidade das respostas do Genie publicado:

```bash
genieops benchmark energia_no_mundo --env prod --mode live --expand-paraphrases
```

Antes, preencha `space_id` e `warehouse_id` em `space.yaml`, só na sua máquina. O ID do Genie Space aparece em `databricks bundle summary`.

O GenieOps faz cada pergunta ao Genie, executa o SQL que ele gerou e compara os valores com os do SQL esperado.

Para alterar o Genie Space, edite os arquivos YAML e gere o JSON de novo:

```bash
pip install -r requirements-dev.txt
genieops lint energia_no_mundo --env prod --strict
genieops compile energia_no_mundo --env prod -o spaces/energia_no_mundo/energia_no_mundo.geniespace.json
```

## Testes

```bash
ruff check .
pytest
```

Os testes rodam as regras de qualidade no DuckDB, sem precisar do Databricks. Para cada regra, um erro é provocado e o teste confirma que ela acusa. O CI faz isso em todo pull request, valida o Genie Space e confere se o JSON está em dia com os arquivos YAML.

## O que foi conferido no Databricks

Em 29/12/2026, em computação serverless:

- O job rodou de ponta a ponta e as 17 regras passaram.
- As 25 colunas numéricas da tabela de fatos têm a mesma quantidade de valores e a mesma soma do CSV original.
- Todas as consultas do dashboard rodaram e devolveram dados.

Na versão anterior, com 12 regras, também foi conferido:

- Em uma nova execução com o mesmo arquivo, o `MERGE` leu 17.480 linhas e não alterou nenhuma.
- Com os dados da China duplicados em uma consulta de teste, as regras acusaram o erro.

## Limites

- **A checagem avisa, mas não desfaz a carga.** As regras rodam depois do `MERGE`. Se uma falhar, o job termina com erro, mas o dashboard e o Genie já leem os dados novos. Para voltar, use o histórico do Delta (`RESTORE TABLE`).
- **2025 está incompleto.** Só 90 países têm dado de geração. Para ranking e total mundial, o dashboard e o Genie usam 2024, com 196 países.
- **A energia total por fonte cobre poucos países.** Em 2024, 79 têm a parte renovável e 74 a fóssil. Eles representam bem o percentual mundial, mas a soma em TWh fica abaixo da linha "World": 5,6% no petróleo em 2024. O Genie tem instrução para avisar disso, mas nem sempre avisa: em um teste, avisou em 1 de 3 perguntas.
- **O Genie ainda erra.** Quando perguntado quanto o Brasil gerou "este ano", uma vez usou 2024 sem avisar e na outra somou todos os anos. Também errou, em uma de duas tentativas, o país que mais reduziu a geração a carvão. Confira o SQL da resposta antes de usar um número.
- **Lugares sem código ISO ficam fora.** São o Kosovo e países que deixaram de existir: URSS, Iugoslávia, Tchecoslováquia, Alemanha Oriental, Alemanha Ocidental e Sérvia e Montenegro.
- **As emissões são de ciclo de vida.** Por isso, fontes como solar, eólica e nuclear também têm emissão.
- **Antes de 2000 os dados são parciais.** Só 81 países têm geração informada, e em cerca de 200 linhas o total não bate com a soma das fontes. O dashboard começa em 2000.
- **Energia total não é comparável com versões antigas da base.** A fonte trocou "energia primária" por "oferta total de energia", com outro método de cálculo.

## Fonte dos dados

[Our World in Data, Energy](https://ourworldindata.org/datasets/energy/owid-energy), sob [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Autores: Pablo Rosado, Hannah Ritchie, Edouard Mathieu e Max Roser. Os dados de terceiros incluídos na base, como Ember e Energy Institute, seguem a licença de cada um.
