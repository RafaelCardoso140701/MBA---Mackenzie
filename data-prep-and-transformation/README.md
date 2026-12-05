# Data Prep & Transformation

Disciplina do MBA em Engenharia de Dados (Mackenzie) — Prof. Luciano Gillieron Gavinho, PhD.

| Aula | Tema | Notebook |
|---|---|---|
| 1 | Diagnóstico das fontes transacionais: inventário, grão, chaves, tipos e integridade | [`Aula01_Pratica_Diagnostico_Olist.ipynb`](Aula01_Pratica_Diagnostico_Olist.ipynb) |
| 2 | Engenharia reversa do modelo transacional, formas normais, restrições e modelagem em documento | [`Aula02_Pratica_Modelagem_Olist.ipynb`](Aula02_Pratica_Modelagem_Olist.ipynb) |
| 3 | Pedido como documento (continuação) e modelagem analítica: estrela, snowflake, wide table e Data Vault | [`Aula03_Pratica_NoSQL_Estrela_Olist.ipynb`](Aula03_Pratica_NoSQL_Estrela_Olist.ipynb) |
| 4 | Limpeza e padronização: do bronze ao silver | [`Aula04_Pratica_Limpeza_Silver_Olist.ipynb`](Aula04_Pratica_Limpeza_Silver_Olist.ipynb) |
| 5 | Transformação e enriquecimento: da silver à gold, série temporal e OBT | [`Aula05_Pratica_Silver_Gold_OBT_Olist.ipynb`](Aula05_Pratica_Silver_Gold_OBT_Olist.ipynb) |
| 6 | Texto e dados semiestruturados: JSON aninhado, comentários viram colunas e LLM como extrator | [`Aula06_Pratica_Texto_Semiestruturado_Olist.ipynb`](Aula06_Pratica_Texto_Semiestruturado_Olist.ipynb) |
| 7 | Pipeline e qualidade: ordem das etapas, idempotência, carga incremental, testes com severidade e quarentena | [`Aula07_Pratica_Pipeline_Qualidade_Olist.ipynb`](Aula07_Pratica_Pipeline_Qualidade_Olist.ipynb) |

## Aula 1 · Diagnóstico das fontes transacionais da Olist

**Notebook:** [`Aula01_Pratica_Diagnostico_Olist.ipynb`](Aula01_Pratica_Diagnostico_Olist.ipynb)

Primeiro contato com os CSVs da Olist, extraídos do ambiente transacional (OLTP) sem tratamento. Antes de construir qualquer pipeline: o que existe, qual o grão de cada tabela e o que quebra se o dado for usado direto.

**Stack:** Python · DuckDB · pandas · Google Colab

### Principais achados

| Achado | Evidência |
|---|---|
| Linhas do arquivo ≠ registros | `reviews` tem 104.719 linhas físicas para 99.224 registros. A diferença é **exatamente** o número de quebras de linha (`\r\n`) dentro de 3.852 comentários: `wc -l` não serve como controle de carga para CSV com texto livre |
| `customer_id` não é o cliente | 99.441 IDs para 96.096 pessoas; 2.997 pessoas com mais de um ID |
| `review_id` não é chave | 98.410 distintos em 99.224 linhas; 547 pedidos com mais de uma avaliação |
| CEP perde o zero à esquerda | Inferido como BIGINT em clientes e vendedores (sem aspas no CSV) e VARCHAR em geolocation (entre aspas); 23.995 clientes com menos de 5 dígitos |
| Geolocalização redundante | 261.831 duplicatas exatas; 1.000.163 linhas para 19.015 prefixos |
| Pedidos incompletos | 775 sem itens, 1 sem pagamento, 768 sem avaliação |
| Incoerências temporais | 61 pedidos entregues antes de aprovados; 166 coletados antes da compra |
| Grafia e codificação | `são paulo`, `sãopaulo` e `sa£o paulo` convivem com `sao paulo` |
| Catálogo | 610 produtos sem categoria; 2 categorias sem tradução; colunas com erro de digitação (`lenght`) |
| Valores que não fecham | 312 pedidos com diferença acima de R$ 1,00 entre itens e pagamentos |

O notebook termina com o **mapa de uso** (quais achados atrapalham cinco perguntas de negócio) e a **Tabela de Achados**, com 13 problemas, evidência, impacto e tratamento provável. Ela é o ponto de partida das Aulas 2 e 4.

## Aula 2 · Lendo e reconstruindo o modelo transacional da Olist

**Notebook:** [`Aula02_Pratica_Modelagem_Olist.ipynb`](Aula02_Pratica_Modelagem_Olist.ipynb)

Engenharia reversa do modelo da Olist a partir dos próprios dados: medição das cardinalidades reais, testes de dependência funcional contra a 2FN e a 3FN, imposição de PKs e FKs que os CSVs não têm e remodelagem do pedido como documento JSON, no estilo de um banco NoSQL.

**Stack:** Python · DuckDB · pandas · Google Colab

### Cardinalidades medidas

| Relacionamento | Mín | Máx | Cardinalidade | Leitura |
|---|---:|---:|---|---|
| `customer_id` → pedidos | 1 | 1 | 1:1 | `customer_id` é o cliente **num pedido**, não a pessoa |
| pessoa (`customer_unique_id`) → pedidos | 1 | 17 | 1:N | 2.997 pessoas compraram mais de uma vez |
| pedido → itens | 0 | 21 | 1:N | 775 pedidos sem nenhum item |
| pedido → pagamentos | 0 | 29 | 1:N | 2.961 pedidos com mais de um meio de pagamento |
| pedido ↔ avaliações | 0 | 3 | N:N | 547 pedidos com várias avaliações; 789 avaliações em vários pedidos |

Nenhum item aponta para produto, vendedor ou pedido inexistente. Por outro lado, **todos** os produtos foram vendidos e **todos** os vendedores venderam: `products` e `sellers` foram extraídos a partir das vendas e não são os cadastros completos (viés de seleção).

### Principais achados

| Teste | Resultado | Conclusão |
|---|---|---|
| Grão de `items` | 7.088 pares pedido-produto repetidos; um pedido com 20 linhas idênticas | Uma linha = **uma unidade** vendida; a quantidade é `COUNT(*)` |
| Frete por unidade? | Em 99,5% dos pedidos, `SUM(price) + SUM(freight_value)` bate ao centavo com o total pago | `freight_value` é **por unidade**, assim como `price` |
| `seller_zip_code_prefix → seller_state` (3FN) | 17 prefixos com mais de um estado; quase sempre a cidade correta com estado SP | Dependência transitiva; hipótese de SP como valor padrão no cadastro do vendedor. Em clientes, 0 violações |
| `product_id → price` (2FN) | 39,8% dos produtos revendidos têm mais de um preço; até 207% de variação | O preço é um fato **da venda**: a modelagem atual está correta |
| Anomalia de atualização | Com o status repetido em cada item, atualizar uma linha deixou 9.762 pedidos com dois status | `order_id → order_status` é dependência parcial: viola a 2FN |
| PK em `review_id` | Banco recusou a carga inteira (0 linhas) | Chave correta: `(review_id, order_id)`, com 99.224 de 99.224 linhas carregadas |
| PK em `geolocation` pelo prefixo | 52,6 linhas por prefixo; 8 prefixos com mais de um estado | Proposta `t_cep`: uma linha por prefixo, coordenada mediana e cidade/UF mais frequentes |

### Pedido como documento JSON

Um documento por pedido, com cliente, itens e pagamentos embutidos (99.441 documentos). Consultando só os documentos, os totais batem com as tabelas: 112.650 itens e R$ 13.591.643,70.

- **Armadilha encontrada:** nos 775 pedidos sem itens, a lista é `null`, e o `json_each` devolve uma linha nula em vez de nenhuma. O `SUM` não percebe, mas o `COUNT(*)` contava 775 itens a mais.
- **Tamanho:** 57,2 MB em JSON contra 44,7 MB dos quatro CSVs (1,28 vez), porque os nomes dos campos se repetem em cada documento.
- **Embutir o cliente:** 250 pessoas usaram mais de um CEP. O caso mais extremo alterna entre três CEPs da mesma cidade, o que indica endereços de entrega diferentes, e não mudança de endereço. Isso sustenta a hipótese de que o endereço é um fato do pedido, e de que o `customer_id` novo a cada compra congela o endereço de cada entrega.

### Modelo proposto

| Tabela | PK | Grão |
|---|---|---|
| customers | `customer_id` | O cliente num pedido (endereço de entrega daquela compra) |
| orders | `order_id` | Um pedido |
| items | (`order_id`, `order_item_id`) | Uma unidade vendida |
| payments | (`order_id`, `payment_sequential`) | Um meio de pagamento usado no pedido |
| reviews | (`review_id`, `order_id`) | A associação de uma avaliação a um pedido |
| products | `product_id` | Um produto do catálogo |
| sellers | `seller_id` | Um vendedor |
| geolocation → `t_cep` | `zip_prefix` | Um prefixo de CEP |

## Aula 3 · Do modelo transacional ao modelo estrela

**Notebook:** [`Aula03_Pratica_NoSQL_Estrela_Olist.ipynb`](Aula03_Pratica_NoSQL_Estrela_Olist.ipynb)

A Parte 1 conclui o pedido como documento JSON, iniciado na Aula 2. A Parte 2 constrói um **modelo estrela** a partir das tabelas transacionais e compara a mesma pergunta de negócio em cinco modelagens: transacional, estrela, snowflake, wide table e Data Vault.

**Stack:** Python · DuckDB · pandas · Google Colab

### O modelo estrela

| Tabela | Grão | Chave | Linhas |
|---|---|---|---:|
| `fato_vendas` | Uma unidade vendida | `order_id` + `order_item_id` (dimensão degenerada) | 112.650 |
| `dim_produto` | Um produto | `sk_produto` | 32.951 |
| `dim_vendedor` | Um vendedor | `sk_vendedor` | 3.095 |
| `dim_cliente` | O cliente num pedido | `sk_cliente` | 99.441 |
| `dim_tempo` | Um dia (04/09/2016 a 17/10/2018) | `sk_tempo` no formato AAAAMMDD | 774 |

A carga foi validada contra a origem: 112.650 linhas, R$ 13.591.643,70 em preço e R$ 2.256.599,44 em frete, sem nenhuma chave de tempo órfã.

### A mesma pergunta em cinco modelos

Pergunta: **faturamento por categoria, só de pedidos entregues.** Todos os modelos chegam ao mesmo top 3: beleza_saude (R$ 1,23 mi), relogios_presentes (R$ 1,17 mi) e cama_mesa_banho (R$ 1,02 mi).

| Modelo | JOINs no top 3 | Ponto forte | Custo |
|---|---:|---|---|
| Transacional | 2 | Fonte da verdade, sem redundância | Cada consulta repete as regras de negócio (como tratar categoria nula) |
| Estrela | 1 | Regras aplicadas uma vez nas dimensões; consultas legíveis | Redundância controlada nas dimensões |
| Snowflake | 2 | Categoria guardada uma vez (74 linhas) | Um JOIN a mais em toda consulta por categoria |
| Wide table | 0 | Consumo direto em BI e ML | `cama_mesa_banho` repetida em 11.115 linhas; corrigir exige reprocessar |
| Data Vault | 3 | Integração com histórico e rastreabilidade de origem | Não é feito para consulta direta |

### Achados

- **A estrela e o transacional dão resultados idênticos** (1.273 linhas mês × categoria), mas só a estrela garante isso sem depender de quem escreve a consulta lembrar das regras.
- **O link do Data Vault tem 102.425 linhas para 112.650 itens.** A diferença, 10.225, é exatamente o número de unidades repetidas do mesmo produto no mesmo pedido encontradas na Aula 2: o link registra o relacionamento uma vez, e o satélite separa as unidades pelo `order_item_id`.
- **SCD:** a `dim_cliente`, com uma linha por cliente no pedido, já se comporta como uma dimensão tipo 2: cada compra guarda o endereço daquele momento e o histórico de "vendas por estado" não se altera quando a pessoa muda de endereço.
- **Pontos de evolução do modelo:** dimensões montadas a partir da silver (Aula 4), e não do bronze; membro desconhecido (chave -1) em cada dimensão para a fato não perder linhas em silêncio; e uma segunda chave de tempo (data de entrega) para análises de prazo.

## Aula 4 · Limpeza e padronização: do bronze ao silver

**Notebook:** [`Aula04_Pratica_Limpeza_Silver_Olist.ipynb`](Aula04_Pratica_Limpeza_Silver_Olist.ipynb)

Construção da camada **silver** a partir dos CSVs públicos da Olist (camada bronze), usando DuckDB no Google Colab. Cada regra de limpeza aplicada fica registrada num log, com o número de linhas afetadas, e cada resultado é validado por testes de qualidade que devem retornar zero violações.

**Stack:** Python · DuckDB · pandas · Google Colab

### Princípios seguidos

- **Medir antes de limpar:** perfil de cada tabela com `SUMMARIZE` antes de qualquer alteração.
- **Nenhuma linha válida some:** problemas são **marcados** com flags; só duplicatas comprovadas são removidas.
- **Toda regra é rastreável:** o log final tem 20 regras, e as remoções somadas batem exatamente com a diferença entre bronze e silver.
- **Todo resultado é testado:** 14 testes de qualidade, todos aprovados.

### Principais achados

| Problema | Impacto | Decisão |
|---|---|---|
| CEP lido como número, perdendo o zero à esquerda | 23.995 clientes (24%) e 1.027 vendedores (33%) afetados; o JOIN com geolocalização caía de 99,7% para 75,6% de correspondência | Corrigido com `lpad` para texto de 5 dígitos |
| Cidade de vendedores em texto livre (`sao paulo - sp`, `sbc/sp`, CEP ou e-mail no campo) | 611 grafias para 587 cidades; 35 cidades só existem em outra UF e 39 não foram encontradas | Padronizada; casos sem correspondência marcados com `flag_cidade` |
| `review_id` repetido em 1.603 linhas | O conteúdo era idêntico: a mesma avaliação cobre vários pedidos. Além disso, 547 pedidos têm mais de uma avaliação (202 com notas diferentes) | Chave da silver = `(review_id, order_id)`; relação N:N documentada; nenhuma linha removida |
| `geolocation` redundante | 279.667 linhas removidas (28%): 261.831 duplicatas exatas e 17.836 que só diferiam na grafia da cidade | Removidas; 33 coordenadas fora do Brasil marcadas |
| Datas incoerentes em pedidos | 1.382 pedidos com coleta antes da compra/aprovação ou entrega antes da coleta | Marcados com `flag_datas_incoerentes`, sem imputar datas |
| Preço com cauda longa (média R$ 120,65 × mediana R$ 74,99) | O IQR no preço bruto marcaria 7,5% dos itens; no log do preço, 1,1% | Não removidos: são produtos caros reais |

### Tabelas silver geradas

| Tabela | Bronze | Silver | Observação |
|---|---:|---:|---|
| `silver_customers` | 99.441 | 99.441 | CEP com 5 dígitos, cidade padronizada |
| `silver_sellers` | 3.095 | 3.095 | CEP com 5 dígitos, cidade padronizada, `flag_cidade` |
| `silver_geolocation` | 1.000.163 | 720.496 | Sem duplicatas, `flag_fora_do_brasil` |
| `silver_orders` | 99.441 | 99.441 | Flags de entrega sem data, cancelado com data e datas incoerentes |
| `silver_products` | 32.951 | 32.951 | Peso 0 convertido em nulo |
| `silver_items` | 112.650 | 112.650 | `flag_frete_zero` |
| `silver_reviews` | 99.224 | 99.224 | Chave `(review_id, order_id)` testada |

### Decisões que dependem do negócio

- Qual avaliação vale para o pedido quando há mais de uma com notas diferentes (primeira, última ou média)?
- Nos 1.359 pedidos coletados antes da aprovação: a aprovação é gravada com atraso ou a "coleta" registra a emissão da etiqueta?

## Aula 5 · Da silver à gold: enriquecimento, série temporal e OBT

**Notebook:** [`Aula05_Pratica_Silver_Gold_OBT_Olist.ipynb`](Aula05_Pratica_Silver_Gold_OBT_Olist.ipynb)

A partir das tabelas silver, construção da camada **gold**: mudança de grão do item para o pedido sem perder informação (listas de *structs*), colunas derivadas de prazo, enriquecimento com distância e feriados, análise da série temporal de pedidos e a **OBT** (*One Big Table*) com uma linha por pedido.

**Stack:** Python · DuckDB · pandas · matplotlib · statsmodels · Google Colab

### Tabelas gold geradas

| Tabela | Grão | Linhas | Conteúdo |
|---|---|---:|---|
| `pedido_itens` | Um pedido com itens | 98.666 | Lista completa de itens, categorias e resumos (vendedor e categoria principais) |
| `pedido_avaliacao` | Um pedido avaliado | 98.673 | Lista de avaliações e a nota respondida mais recentemente |
| `pedido_prazo` | Um pedido entregue com data | 96.470 | Prazo real, prazo prometido, atraso e `flag_atrasado` |
| `pedido_distancia` | Um pedido com itens | 98.666 | Distância cliente → vendedor principal (haversine sobre a coordenada mediana do CEP) |
| `pedido_pagamentos` | Um pedido pago | 99.440 | Lista de pagamentos e resumos |
| `obt_pedidos` | Um pedido | 99.441 | 42 colunas, sem nenhum item, pagamento ou avaliação perdido |

A OBT passou nos sete testes: uma linha por pedido, nenhum pedido perdido, valor igual ao de `silver_items` (R$ 13.591.643,70) e as listas devolvendo exatamente 112.650 itens, 103.886 pagamentos e 99.224 avaliações.

### Principais achados

| Achado | Evidência |
|---|---|
| A decisão de grão afeta poucos pedidos | 9,9% dos pedidos têm mais de um item, mas só 1,3% mais de um vendedor e 0,8% mais de uma categoria |
| O atraso explica a nota ruim | Atrasados: nota média 2,27 e 62,4% de notas 1 ou 2. No prazo: 4,29 e 9,3%. O efeito é o mesmo em todas as grandes categorias |
| A promessa de prazo é folgada, mas não protege as entregas longas | Prazo real médio de 12,5 dias contra 24,4 prometidos; os atrasos sobem de 4,5% (até 100 km) para 12,0% (acima de 2.000 km) |
| Feriados vendem menos, mas menos do que a média simples sugere | 117,8 contra 164,0 pedidos por dia, em parte porque a maioria dos feriados cai em 2017, quando a Olist era menor. Contra a semana anterior, a maioria fica entre −23% e −41%; o Dia do Trabalho fica acima |
| Black Friday | 24/11/2017 teve 1.176 pedidos, e os quatro dias seguintes completam o top 5 |
| Bordas da série | Novembro de 2016 vazio, zero pedidos de 01 a 04/01/2017 e queda artificial depois de 22/08/2018 (fim da extração). Período recomendado: 01/01/2017 a 22/08/2018 |
| Sazonalidade semanal | Segunda é o dia mais forte (16.074 pedidos) e sábado o mais fraco (10.774) |

### Vazamento

Para prever, no momento da compra, se o cliente dará nota 1 ou 2, ficam fora do modelo a nota e as avaliações, o status, as datas de aprovação, coleta e entrega, as flags derivadas delas e, principalmente, `prazo_real_dias`, `atraso_dias` e `flag_atrasado`, as variáveis que mais explicam a nota. O prazo prometido pode ser usado, porque aparece para o cliente na compra.

## Aula 6 · Texto e semiestruturado: comentários viram colunas

**Notebook:** [`Aula06_Pratica_Texto_Semiestruturado_Olist.ipynb`](Aula06_Pratica_Texto_Semiestruturado_Olist.ipynb)

Os comentários das avaliações, que estavam como texto livre dentro da OBT, viram colunas de tema por palavra-chave. Cada regra é medida contra um fato (o atraso pela data prometida) e refinada. A aula também cobre JSON aninhado (`read_json_auto`, `unnest`) e um LLM usado como extrator de campos.

**Stack:** Python · DuckDB · pandas · regex · Google Colab

### Principais achados

| Achado | Evidência |
|---|---|
| Os comentários não representam os clientes | 41,3% das 99.224 avaliações têm comentário, mas 76,5% das notas 1 comentam, contra 35,8% das notas 5. Os insatisfeitos também escrevem o dobro (99,9 × 51,9 caracteres) |
| Palavra-chave não entende sentido | "ainda não utilizei, mas a entrega foi ótima" virou problema de entrega; `\bcade` casou com "cadeira" |
| A regra se mede contra um fato | Entrega v1: precisão 40,5% e cobertura 54,5%. A v2 sobe a precisão para 47,9% e perde só 1,9 ponto de cobertura |
| Regra mais estreita também erra | A v2 de produto deixou de marcar "veio cor e tamanho diferente" e "produto em falta" |
| O texto confirma a relação entre atraso e nota | Pedidos que reclamam da entrega: nota 1,89 e 48,0% atrasados. Os demais: nota 4,00 e 5,1% atrasados |
| LLM tem mais cobertura | Em 20 comentários, a regra marcou 3 problemas de entrega e o LLM marcou 7, incluindo os 3 da regra |

### Decisões

- **Tema nulo, e não falso, no pedido sem comentário** (58.614 pedidos). Com falso, a taxa de problema de entrega cairia de 12,2% para 5,0% só pela troca do denominador.
- **Vazamento:** `tem_comentario` e os temas só existem depois da avaliação; não servem para prever a nota na compra.

## Aula 7 · Pipeline e qualidade: do notebook a um processo que roda de novo sem erro

**Notebook:** [`Aula07_Pratica_Pipeline_Qualidade_Olist.ipynb`](Aula07_Pratica_Pipeline_Qualidade_Olist.ipynb)

As transformações deixam de depender de alguém rodar as células na ordem: etapas com dependências declaradas (DAG com `graphlib`), cargas idempotentes com chave primária, carga incremental por marca d'água, testes gravados numa tabela com severidade, quarentena de linhas inválidas e publicação da OBT só quando nenhum teste de erro falha.

**Stack:** Python · DuckDB · pandas · graphlib · Google Colab

### Principais achados

| Exercício | Resultado |
|---|---|
| Idempotência | `INSERT` rodado duas vezes dobrou a base (225.300 linhas, R$ 27,2 mi) sem nenhum erro. Com a chave `(order_id, order_item_id)` e `INSERT OR REPLACE`, ficou igual à silver: 112.650 linhas e R$ 13.591.643,70 |
| Testes na OBT | Os cinco testes de erro passaram; o aviso registrou os 8 pedidos `delivered` sem data de entrega. O pipeline pode seguir |
| Carga incremental | Quatro cargas (86.617 + 6.292 + 6.512 + 20) somam os 99.441 pedidos. Repetir a carga de setembro não traz nada, porque a marca d'água já passou |
| Quarentena | Lote de 15 linhas: 9 válidas e 6 na quarentena, com o motivo. As válidas já existiam e foram substituídas, sem duplicar |

### Decisões

- **A marca d'água pela data da compra não vê atualizações:** um pedido que muda de status ou recebe a data de entrega fica para trás. Como 95,5% das entregas acontecem em até 30 dias e 99,7% em até 60, uma janela de reprocessamento de 60 dias cobriria quase todas.
- **Quarentena quando as linhas são independentes; rejeitar o lote** quando o problema indica que ele inteiro é suspeito (esquema diferente, arquivo truncado, proporção de inválidas acima de um limite).
- **A quarentena é idempotente:** cada linha leva o identificador do lote, e a carga apaga e regrava só aquele lote.
