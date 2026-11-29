# Projeto ETL IBGE

Projeto desenvolvido para a disciplina de **Engenharia de Dados e Big Data** do curso de **Análise e Desenvolvimento de Sistemas (ADS)** da **CESAR School**.

## Integrante
* Maria Luiza Vieira Belo | 4º Período Regular

Pipeline ETL que consome a [API de agregados do IBGE (SIDRA)](https://servicodados.ibge.gov.br/api/docs/agregados?versao=3) e alimenta um produto de dados: o **Observatório do mercado de trabalho e dos preços**, um dashboard em Streamlit.

O caminho do dado é **API → MongoDB Atlas (bronze) → transformação em Spark → NeonDB (prata) → camada ouro em SQL → produto**, orquestrado pelo Airflow. O detalhamento completo do projeto, atividade por atividade da disciplina, está em [`docs/DETALHAMENTO.md`](docs/DETALHAMENTO.md) (e em [PDF](docs/DETALHAMENTO.pdf)).

São **quatro fontes** do IBGE, de **duas pesquisas** e **duas periodicidades**:

| Fonte | Agregado | O que traz | Frequência | Linhas |
|---|---|---|---|---|
| Mercado de trabalho | 4093 (PNAD Contínua) | Taxa de desocupação, pessoas desocupadas, informalidade, participação e nível da ocupação | trimestral, 2012-T1 a 2026-T2 | 28.710 |
| Rendimento | 5436 (PNAD Contínua) | Rendimento médio mensal **real**, em R$ | trimestral, 2012-T1 a 2026-T2 | 9.900 |
| Preços, Brasil | 1737 (IPCA) | Número-índice e variação de preços ao consumidor | **mensal**, 2012-01 a 2026-10 | 534 |
| Preços, RM do Recife | 1419 + 7060 (IPCA) | Variação de preços na Região Metropolitana do Recife | **mensal**, 2012-01 a 2026-10 | 356 |

Tudo por sexo (Total, Homens e Mulheres, exceto o IPCA, que não tem classificação de sexo) e para **Brasil, as 5 Grandes Regiões e as 27 UFs**. Os dois agregados de preços são a exceção: o 1737 só existe para o Brasil, e o par 1419 + 7060 cobre a Região Metropolitana do Recife. O dashboard abre em Pernambuco, mas permite consultar qualquer localidade.

A quarta fonte vem **emendada de dois agregados**: o IBGE reorganizou as regiões metropolitanas em 2020 e partiu a série em duas tabelas (o 1419 vai até 2019-12 e o 7060 começa em 2020-01). Nenhuma das duas publica o número-índice, então ele é reconstruído na camada ouro encadeando as variações mensais.

Cruzar as quatro fontes é o que permite as análises da **camada ouro**, que não existem em nenhuma tabela do IBGE: o **poder de compra** (quanto do salário a inflação comeu, medido pela inflação do país e, em Pernambuco, pela da RM do Recife) e o **gap de renda entre homens e mulheres** por UF.

## Arquitetura

O fluxo usa um banco NoSQL (MongoDB Atlas) e um banco relacional em nuvem (NeonDB):

```
API do IBGE ──► MongoDB Atlas ──► Transformação ──► NeonDB ─────────► NeonDB ──────► Dashboard
4 fontes        (bronze: JSON      (Spark ou pandas,  (prata: pnadc,     (ouro:          (Streamlit,
4093 · 5436      bruto de cada      lê só a carga      rendimento,        poder_de_compra  lê só do
1737             carga, com         mais recente)      ipca,              e gap_genero,    banco)
1419 + 7060      data_extracao)                        ipca_recife;       SQL sobre a prata)
                                                       upsert por chave)
      └──────────────── orquestrado pela DAG ibge_pnadc_etl no Airflow (@monthly) ────────────────┘
```

| Etapa | Classe | Arquivo | Responsabilidade |
|---|---|---|---|
| Config | `Fonte` | `src/config.py` | Lê o `.env` **uma única vez** e expõe `MONGODB_URI`, `NEON_URI`, `GPT`, `MODELO`, `TRANSFORM_ENGINE` e os nomes de banco e tabelas. O registro `FONTES` descreve cada fonte (agregado, variáveis, coleção da bronze, tabela da prata, frequência, níveis e classificação), e é dele que o Extract, o Transform, o `main.py` e a DAG tiram o que fazer — acrescentar uma fonte nova é mexer em um lugar só. Todos os outros arquivos importam daqui (nenhum usa `os.getenv`). `get_transformer()` devolve o transformador do engine configurado. |
| Extract | `Extract` | `src/extract.py` | `agregado` é genérico (`requests.get` + `raise_for_status()`); `pnadc`, `rendimento`, `ipca` e `ipca_recife` são atalhos configurados para cada agregado, que validam os códigos pedidos contra dicionários de classe (`VARIAVEIS_PNADC`, `VARIAVEIS_RENDIMENTO`, `VARIAVEIS_IPCA`, `VARIAVEIS_IPCA_LOCAL`, `NIVEIS_TERRITORIAIS`, `UFS`); `ipca_recife` é o único que faz mais de uma requisição, porque emenda os agregados 1419 e 7060 em uma série só; `por_fonte` escolhe entre eles pelo registro `FONTES`. `extract_collection_from_mongo` recupera do Atlas só a **carga mais recente** (maior `data_extracao`). |
| Transform (padrão) | `SparkTransformer` | `src/transform_spark.py` | Mesma transformação em **Apache Spark** (PySpark): herda de `Transformer` e sobrescreve só `_transformar`, percorrendo as listas e os mapas aninhados do JSON com `explode`. Devolve um `DataFrame` pandas, para o Load não mudar. |
| Transform (alternativa) | `Transformer` | `src/transform.py` | Converte o JSON bruto em um `DataFrame` pandas com uma linha por variável × categoria × localidade × período, convertendo os símbolos de dado ausente do IBGE em nulo e adicionando nível territorial e Grande Região. Trata as duas frequências: trimestral (com `sexo` e `tri`) e mensal (com `mes`, sem `sexo`). |
| Load | `Loader`, `TabelaPrata` | `src/load.py` | `load_mongo` acrescenta o dado bruto ao Atlas com `data_extracao`; `load_neon` faz **upsert** de qualquer uma das quatro tabelas da prata (o esquema de cada uma é um `TabelaPrata`); `count_neon` conta os registros de uma carga; `load_ouro` recalcula em SQL as duas tabelas da camada ouro; `load_sqlite` grava em um SQLite local (usado na primeira entrega e mantido na classe, mas desativado no `main.py`). |
| Produto | — | `dashboard/app.py` | Dashboard Streamlit que lê a tabela `pnadc` e as duas tabelas da ouro no NeonDB (e o resumo das cargas do Atlas) com as conexões do `config.py`. |

O `main.py` roda, **para cada fonte**, a mesma sequência: extrair da API, gravar no Atlas, recuperar do Atlas, transformar, gravar no NeonDB e conferir se a quantidade de registros da bronze é igual à da tabela final (se não for, o pipeline falha). No fim, com as quatro tabelas carregadas, recalcula a camada ouro. URL base, códigos dos agregados, período padrão e caminho do SQLite são atributos definidos no `__init__` de cada classe.

## Como executar

Requisitos: Python 3.12+ e [uv](https://docs.astral.sh/uv/).

1. Instale as dependências:

   ```bash
   uv sync
   ```

2. Crie um arquivo `.env` na raiz com as strings de conexão (o arquivo está no `.gitignore` e **não** vai para o repositório):

   ```env
   MONGODB_URI=mongodb+srv://<usuario>:<senha>@<cluster>.mongodb.net/
   NEON_URI=postgresql://<usuario>:<senha>@<host>.neon.tech/<banco>?sslmode=require
   TRANSFORM_ENGINE=spark   # opcional: "spark" (padrão) ou "pandas"
   SPARK_UI=false           # opcional: "true" abre a UI do Spark em localhost:4040
   GPT=sk-...               # opcional: só para o servidor MCP (aula 10)
   MODELO=gpt-6-luna        # opcional: modelo usado pelo servidor MCP
   ```

   - No MongoDB Atlas, libere o seu IP em **Security → Network Access**.
   - A `NEON_URI` é a *connection string* do projeto no painel do NeonDB.

3. Rode o pipeline:

   ```bash
   uv run main.py
   ```

   A transformação roda em **Spark** por padrão, o que exige um **Java 17+** instalado
   (`java -version`). Para rodar sem Java, use o engine pandas:

   ```bash
   TRANSFORM_ENGINE=pandas uv run main.py
   ```

   O pipeline roda as quatro fontes, uma depois da outra, e termina recalculando a
   camada ouro. A execução completa leva cerca de 1 minuto.

4. (Opcional) Rode os testes, que conferem se os dois engines produzem o mesmo
   resultado nas duas frequências:

   ```bash
   uv run pytest tests/test_transform_engines.py -v
   ```

## Resultado

| Destino | Onde | O que contém |
|---|---|---|
| MongoDB Atlas | banco `IBGE`, coleções `PNADC`, `RENDIMENTO`, `IPCA` e `IPCA_RECIFE` | Camada bronze: a resposta bruta da API de **cada** execução, marcada com `data_extracao` (UTC). Nada é apagado. |
| NeonDB | tabela `pnadc` | Camada prata: **28.710 registros** (5 indicadores × 3 sexos × 33 localidades × 58 trimestres), dos quais 5.325 são nulos (dado não divulgado pelo IBGE). |
| NeonDB | tabela `rendimento` | Camada prata: **9.900 registros** (2 variáveis × 3 sexos × 33 localidades × 50 trimestres), sem nulos. |
| NeonDB | tabela `ipca` | Camada prata: **534 registros** (3 variáveis × 178 meses, só Brasil), sem nulos. |
| NeonDB | tabela `ipca_recife` | Camada prata: **356 registros** (2 variáveis × 178 meses, só a RM do Recife), com 22 nulos: a variação acumulada em 12 meses não existe nos 11 primeiros meses de cada um dos dois agregados emendados. |
| NeonDB | tabela `poder_de_compra` | Camada ouro: **4.950 linhas** (33 localidades × 3 sexos × 50 trimestres) com renda real, renda a preços da época, IPCA do trimestre, desocupação e informalidade no mesmo registro. Nas 150 linhas de Pernambuco, também a renda recalculada pela inflação da RM do Recife. |
| NeonDB | tabela `gap_genero` | Camada ouro: **1.650 linhas** (33 localidades × 50 trimestres) com a renda de homens e de mulheres e a diferença em R$ e em %. |

Colunas da tabela `pnadc` (a tabela `rendimento` tem exatamente as mesmas):

| Coluna | Tipo | Descrição |
|---|---|---|
| `periodo` | `DATE` | Primeiro dia do trimestre (ex.: 2026-04-01 = 2026-T2) |
| `ano`, `tri` | `INTEGER` | Ano e trimestre |
| `variavel_id`, `variavel`, `unidade` | `INTEGER`, `TEXT`, `TEXT` | Indicador da PNADC (código, nome e unidade do IBGE) |
| `sexo` | `TEXT` | Total, Homens ou Mulheres |
| `nivel` | `TEXT` | Brasil, Grande Região ou Unidade da Federação |
| `localidade_id`, `localidade` | `INTEGER`, `TEXT` | Código IBGE e nome da localidade |
| `regiao` | `TEXT` | Grande Região (para UFs e regiões; nulo para o Brasil) |
| `valor` | `DOUBLE PRECISION` | Valor do indicador; **nulo** quando o IBGE não divulgou |
| `data_extracao` | `TIMESTAMPTZ` | Carga da bronze de onde a linha veio |

Chave primária: `(variavel_id, sexo, nivel, localidade_id, periodo)`. O `nivel` entra na chave porque o IBGE reusa códigos entre níveis: o Brasil e a região Norte têm, os dois, o código `1`. A validação bronze × NeonDB descobriu isso. Sem o `nivel`, 870 linhas colidiam e uma delas era descartada.

As tabelas `ipca` e `ipca_recife` são a exceção: como os agregados de preços são mensais e não entram por sexo, elas têm `mes` em lugar de `tri`, não têm `sexo` nem `regiao`, e a chave é `(variavel_id, nivel, localidade_id, periodo)`. As duas compartilham o mesmo esquema, e é por isso que a série emendada de dois agregados cabe em uma tabela só.

Para conferir o resultado no NeonDB, use o **SQL Editor** do painel:

```sql
-- quantidade de registros e de nulos por indicador
SELECT variavel_id, COUNT(*) AS registros, COUNT(valor) AS com_valor
FROM pnadc GROUP BY variavel_id;

-- taxa de desocupação mais recente de PE, Nordeste e Brasil
SELECT localidade, valor FROM pnadc
WHERE variavel_id = 4099 AND sexo = 'Total'
  AND localidade IN ('Pernambuco', 'Nordeste', 'Brasil')
  AND periodo = (SELECT MAX(periodo) FROM pnadc);

-- camada ouro: as UFs com o maior gap de renda entre homens e mulheres
SELECT localidade, renda_homens, renda_mulheres, ROUND(gap_percentual::numeric, 1) AS gap_pct
FROM gap_genero
WHERE nivel = 'Unidade da Federação'
  AND periodo = (SELECT MAX(periodo) FROM gap_genero)
ORDER BY gap_percentual DESC LIMIT 5;

-- camada ouro: o salário médio de PE a preços de hoje e a preços da época
SELECT ano, tri, ROUND(renda_real) AS a_precos_de_hoje,
       ROUND(renda_corrente) AS a_precos_da_epoca, ipca_12m
FROM poder_de_compra
WHERE localidade = 'Pernambuco' AND sexo = 'Total' AND tri = 4
ORDER BY periodo;
```

O `data/ibge.db` versionado é o SQLite gerado na primeira entrega (formato antigo, só com o Total), e permite ver dados tratados sem precisar das credenciais do `.env`:

```bash
sqlite3 data/ibge.db "SELECT * FROM pnadc LIMIT 5;"
```

## Conceitos da disciplina aplicados

| Conceito | Como está no projeto |
|---|---|
| **Camada bronze** (dado bruto no MongoDB) | Coleção `IBGE.PNADC` no Atlas guarda o JSON da API de **cada** carga, marcado com `data_extracao`, sem apagar o histórico. |
| **Camada prata** (dado tratado no Neon) | Tabelas `pnadc`, `rendimento` e `ipca` no NeonDB, com esquema fixo, tipos, chave primária e nulos no lugar dos símbolos do IBGE. |
| **Camada ouro** (dado derivado, pronto para análise) | Tabelas `poder_de_compra` e `gap_genero`, calculadas **em SQL** a partir das quatro tabelas da prata e reconstruídas a cada execução. São elas que respondem as perguntas do projeto. |
| **Mais de uma fonte, com periodicidades diferentes** | Duas pesquisas (PNAD Contínua e IPCA) e cinco agregados (4093, 5436, 1737, 1419 e 7060), três deles mensais e os outros trimestrais. O registro `FONTES` descreve cada uma, e o mesmo código trata todas. |
| **Carga idempotente** | Bronze: cada carga tem sua `data_extracao` e a transformação lê só a última, então reprocessar não mistura cargas. Prata: `load_neon` faz *upsert* (`INSERT ... ON CONFLICT (chave) DO UPDATE`) a partir de uma tabela de staging, numa única transação. Rodar o pipeline duas vezes seguidas deixa a tabela com os mesmos 28.710 registros. |
| **Validação da carga** | O Transform confere linhas do DataFrame × pares (série, período) da bronze; o `main.py` e a task `validar_neon` conferem a bronze × as linhas da carga no NeonDB. Se a contagem não bate, o pipeline falha. |
| **Transformação com Spark** | `SparkTransformer` (PySpark) é o engine padrão da etapa de transformação, com `explode` das listas e dos mapas aninhados do JSON; `Transformer` (pandas) continua disponível por `TRANSFORM_ENGINE=pandas`, e um teste garante que os dois dão o mesmo resultado. |
| **Orquestração e agendamento** | DAG `ibge_pnadc_etl` no **Airflow** (Astro CLI), mensal, com *retries* por task. O Airflow cumpre o papel do Prefect sugerido no enunciado (combinado com o professor). |
| **Credenciais centralizadas, fora do código** | `.env` (fora do Git) lido uma única vez por `src/config.py`. |
| **Produto lendo do banco, não da API** | O dashboard só consulta o NeonDB (e o Atlas, para mostrar as cargas). |

## Análises do projeto (camada ouro)

A primeira versão do projeto só tinha a série de desemprego da PNAD Contínua — a mesma dos exemplos da aula. A revisão de novembro acrescentou **rendimento** (agregado 5436) e **IPCA** (agregado 1737) justamente para o projeto ter análise própria, que nenhuma das três tabelas responde sozinha, e depois o **IPCA da Região Metropolitana do Recife** (1419 + 7060), para a inflação da conta ser a do lugar que o projeto estuda.

As duas tabelas da ouro são calculadas por SQL em `Loader.load_ouro` (`src/load.py`), dentro de uma única transação, e **reconstruídas inteiras** a cada execução: elas são uma função das tabelas da prata, então recalcular é mais simples e mais correto do que atualizar linha a linha.

### 1. `poder_de_compra` — o que a inflação comeu do salário

Junta, num mesmo registro (trimestre × localidade × sexo): rendimento médio real, IPCA do trimestre (média do número-índice dos três meses, só trimestres completos), variação do IPCA em 12 meses, taxa de desocupação e taxa de informalidade.

A coluna que só existe por causa do cruzamento é a **`renda_corrente`**. O IBGE publica o rendimento "real", isto é, já deflacionado a preços do **fim da série**; multiplicando essa série pela razão entre o IPCA do trimestre e o IPCA do trimestre-base, ela volta a preços **correntes da época** — quanto a pessoa de fato recebia naquele trimestre.

| Brasil, pessoas ocupadas | 2012-T1 | 2026-T2 |
|---|---|---|
| Renda a preços de hoje (série real do IBGE) | R$ 3.179 | R$ 3.753 |
| Renda a preços da época (`renda_corrente`) | R$ 1.431 | R$ 3.753 |
| IPCA acumulado no período | — | **+122,1%** |

Ou seja: o salário médio nominal mais que dobrou, mas o ganho **real** em 14 anos foi de 18%. As duas linhas se encontram no trimestre-base, como tem de ser.

**Conferência:** a `renda_corrente` média anual que o pipeline calcula para o Brasil em 2024 é R$ 3.212; o rendimento **nominal** que o IBGE publica para o mesmo ano (agregado 4660) é R$ 3.209 — 0,1% de diferença. Em 2025, R$ 3.510 contra R$ 3.555 (1,3%). A reconstrução bate com o dado publicado.

**A inflação daqui, não a do país.** A conta acima usa o IPCA do Brasil, porque é só para o Brasil que o agregado 1737 publica o índice. Com a quarta fonte, as linhas de Pernambuco ganham a coluna **`renda_real_local`**: a mesma renda nominal reconstruída acima, trazida a preços de hoje pelo IPCA da Região Metropolitana do Recife. Como nenhum dos dois agregados regionais publica o número-índice, ele é reconstruído em SQL encadeando as variações mensais — `indice(t) = 100 × Π (1 + variação/100)`, que vira `exp(SUM(ln(...)))` sobre uma janela acumulada. Se faltasse um mês, o índice ficaria nulo dali para frente, em vez de tratar o mês ausente como inflação zero.

| Pernambuco, pessoas ocupadas | 2012-T1 | 2026-T2 | Ganho real |
|---|---|---|---|
| Renda a preços de hoje, pelo IPCA do Brasil (`renda_real`) | R$ 2.521 | R$ 2.778 | **+10,2%** |
| Renda a preços de hoje, pelo IPCA da RM do Recife (`renda_real_local`) | R$ 2.541 | R$ 2.778 | **+9,3%** |

Em 14 anos a inflação acumulada na RM do Recife foi de **123,8%**, contra 122,1% do Brasil. A diferença parece pequena, mas come **0,9 ponto percentual** do ganho real de quem trabalha em Pernambuco — um nono do ganho do período.

### 2. `gap_genero` — a diferença de renda entre homens e mulheres

Derivada da tabela anterior: para cada trimestre e localidade, a renda média dos homens, a das mulheres, a diferença em reais e em percentual, e as taxas de desocupação e informalidade dos dois.

| Brasil | 2012 | 2019 | 2026 |
|---|---|---|---|
| Gap de renda (% da renda dos homens) | 26,3% | 21,5% | **20,2%** |
| Gap em reais | R$ 943 | R$ 793 | R$ 838 |

O gap caiu 6 pontos em 14 anos, mas em reais quase não mudou. E ele varia muito por UF: no trimestre mais recente vai de **27,3% em Goiás** a **−2,3% no Amapá** (único estado em que a renda média das mulheres ficou acima da dos homens). Na média de toda a série, os maiores são Mato Grosso (28,3%), Goiás (28,0%) e São Paulo (27,6%); os menores, Amapá (3,9%), Acre (7,2%) e Amazonas (11,3%).

### 3. Desocupação × inflação

Com as duas pesquisas na mesma tabela dá para olhar a relação entre desemprego e inflação (a *curva de Phillips*). No Brasil, de 2012-T1 a 2026-T2, a correlação entre a taxa de desocupação e o IPCA acumulado em 12 meses é **−0,17**: negativa, como a teoria sugere, mas **fraca** — o gráfico de dispersão da aba 🛒 do dashboard mostra uma nuvem, não uma curva. O projeto relata isso como está, sem tentar fazer o dado dizer mais do que ele diz.

## Transformação com Spark

A etapa de transformação tem **dois engines**, escolhidos pela variável `TRANSFORM_ENGINE` do `.env` (`spark`, o padrão, ou `pandas`):

| Engine | Classe | Arquivo |
|---|---|---|
| Spark (padrão) | `SparkTransformer` | `src/transform_spark.py` |
| pandas | `Transformer` | `src/transform.py` |

`SparkTransformer` **herda** de `Transformer` e reaproveita dele o que não depende do motor de cálculo: os símbolos de dado ausente do SIDRA (`VALORES_AUSENTES`, `VALOR_ZERO_ABSOLUTO`), o mapa de Grandes Regiões (`REGIOES`), as colunas de cada frequência (`COLUNAS_TRIMESTRAL`, `COLUNAS_MENSAL`) e `contar_registros_brutos`. Só o método interno `_transformar` é sobrescrito: como os atalhos públicos (`transform_pnadc`, `transform_rendimento`, `transform_ipca` e `transformar`) chamam esse método, as quatro fontes passam a rodar em Spark sem nenhuma linha a mais. O contrato público é o mesmo (recebe o JSON bruto, devolve um `DataFrame` pronto para o Load) — por isso `Extract`, `Loader`, o `main.py`, a DAG e o dashboard não mudam ao trocar o engine. Quem decide é `get_transformer()`, em `src/config.py`.

Como a transformação em Spark funciona:

- o JSON do IBGE é lido com um **esquema explícito** (`ESQUEMA_IBGE`, um `StructType`), porque `serie` (período → valor) e `categoria` (código → nome) são **mapas de chaves dinâmicas**: a inferência automática os leria como *structs* e perderia períodos e categorias que não aparecem no primeiro documento;
- a estrutura aninhada é aberta só com `explode` — de `resultados`, das `classificacoes`, dos valores do mapa `categoria`, das `series` e do mapa `serie` —, **sem nenhum índice fixo**. Até o sexo sai de `explode(map_values(categoria))` em vez de pegar o primeiro valor do mapa: se uma classificação vier com mais de uma categoria, as linhas se multiplicam e a validação de contagem acusa, em vez de descartar dado silenciosamente. No IPCA, que não tem classificação, esses dois `explode` simplesmente não entram no plano;
- os símbolos de ausente viram nulo e o `-` vira zero com `when/otherwise` antes do `cast("double")`; a Grande Região sai de um `create_map` aplicado ao primeiro dígito do código IBGE da UF; o `periodo` sai de `make_date`, do primeiro mês do trimestre na série trimestral e do próprio mês na série mensal;
- no fim, `toPandas()` entrega o resultado para `Loader.load_neon`, e a mesma validação de contagem do engine pandas é aplicada.

O teste `tests/test_transform_engines.py` compara os dois engines linha por linha nas duas frequências — no dado real salvo em `tests/fixtures/pnadc_bruto.json` e `tests/fixtures/ipca_bruto.json`, e em um caso ampliado com os 3 sexos, os 3 níveis territoriais, os símbolos de ausente, o zero absoluto e a unidade vazia — e garante que a troca de engine não muda o dado.

**Honestidade sobre o ganho:** neste volume (28.710 linhas por carga), o Spark é mais **lento** que o pandas — cerca de 4,8 s contra 0,07 s, quase tudo gasto em subir a sessão (`local[*]`). O Spark está aqui pelo que ele oferece quando a série cresce (processamento distribuído e execução preguiçosa com plano otimizado), e o pandas segue disponível em um comando para quem roda sem Java. O projeto não depende de cluster: `local[*]` usa os núcleos da própria máquina.

Dentro do container do Airflow, o `packages.txt` instala o `openjdk-21-jre-headless` e o `requirements.txt` instala o `pyspark`, então a task `transformar` roda em Spark igual ao `main.py`. A UI do Spark fica desligada por padrão (`SPARK_UI=false`): o Jetty que a serve não consegue ler os arquivos estáticos quando o caminho do projeto tem espaços ou acentos, e enchia o log de *stack trace* sem afetar o cálculo.

## Adequações (melhorias do pipeline PNADC da aula)

> Esta seção documenta a entrega anterior, quando o pipeline extraía só a taxa de desocupação de Pernambuco. Os números de antes e depois abaixo se referem a essa versão. As correções continuam valendo na versão atual, com 28.710 registros.

### 1. Configuração centralizada (`src/config.py`)

O `.env` era lido com `load_dotenv()` + `os.getenv` em `extract.py` e em `load.py`. Agora `src/config.py` chama `load_dotenv` uma única vez (com caminho absoluto para o `.env` da raiz, então funciona de qualquer pasta) e expõe as constantes `MONGODB_URI`, `NEON_URI`, `MONGO_DB`, `MONGO_COLLECTION` e `NEON_TABLE`. `Extract`, `Loader`, `main.py`, a DAG e o dashboard importam dali. A função `require` falha com uma mensagem clara se uma variável obrigatória não estiver no `.env`.

### 2. Dados completos

A consulta à API usa `classificacao=2[all]` (Sexo), então a resposta tem **3 séries**: Total, Homens e Mulheres, cada uma com 58 trimestres. O Transform antigo fazia:

```python
serie = data[0]["resultados"][0]["series"][0]["serie"]
```

Os índices fixos `[0]` pegavam só o primeiro resultado (Total) e **descartavam Homens e Mulheres**: a bronze tinha 174 pares (série, período), mas a tabela final só 58. Agora o `transform_pnadc` percorre todos os itens de `data`, `resultados` e `series`, e grava o nome da categoria na coluna `sexo` e a localidade em `localidade_id`/`localidade`, `nivel` e `regiao`.

A contagem é conferida em dois pontos:

- no próprio Transform, que compara o número de linhas do DataFrame com `contar_registros_brutos(data)` e falha se forem diferentes;
- no fim do `main.py` (e na task `validar_neon` da DAG), que compara a contagem da bronze com `SELECT COUNT(*)` da tabela no NeonDB.

| | Antes | Depois |
|---|---|---|
| Registros na bronze (carga mais recente) | 174 | 174 |
| Registros na tabela `pnadc` do NeonDB | 58 | **174** |

### 3. Valores ausentes

No SIDRA, o IBGE usa símbolos no lugar do número quando não há valor ([legenda de sinais do SIDRA](https://sidra.ibge.gov.br/)):

| Símbolo | Significado | Como é gravado |
|---|---|---|
| `...` | Dado numérico não disponível | nulo |
| `..` | Não se aplica dado numérico | nulo |
| `X` | Dado omitido para evitar identificação do informante | nulo |
| vazio | — | nulo |
| `-` | Zero absoluto, não resultante de arredondamento | **0** (é um zero de verdade) |

Nesta série aparecem **8 valores `...` por categoria (24 no total)**, em todos os trimestres de **2020-T2 a 2022-T1**: durante a pandemia o IBGE não divulgou essa estimativa para Pernambuco. O Transform antigo fazia `replace("...", "0")`, o que gravava **taxa de desocupação de 0%** nesses trimestres, um valor falso que puxava médias para baixo e aparecia como mínimo histórico. Agora eles viram `NULL` no NeonDB, e o dashboard mostra esse intervalo como uma lacuna no gráfico. O `-` não é tratado como ausente porque, no padrão do IBGE, ele significa zero.

### 4. Camada bronze com `data_extracao`

Antes, `load_mongo` fazia `delete_many({})` e regravava a coleção, perdendo o histórico. Agora:

- `load_mongo` **não apaga nada**: acrescenta os documentos da execução com um campo `data_extracao` (o mesmo instante UTC para todos os documentos daquela carga) e cria um índice nesse campo;
- `extract_collection_from_mongo` busca a maior `data_extracao` da coleção e devolve só os documentos dessa carga, então a transformação lê apenas a carga mais recente. Documentos antigos, gravados antes desta mudança e sem `data_extracao`, ficam na coleção mas são ignorados;
- a `data_extracao` também é levada para a tabela final, e o dashboard mostra de quando são os dados.

## Produto: Observatório do mercado de trabalho (Streamlit)

`dashboard/app.py` é o produto de dados do projeto. Ele lê a tabela `pnadc` do NeonDB usando `NEON_URI` do `src/config.py`, com cache de 10 minutos, e **nunca consulta a API do IBGE**. Para rodar, a partir da **raiz do projeto** (com o pipeline já executado pelo menos uma vez):

```bash
uv sync
uv run python -m streamlit run dashboard/app.py
# ou, com o ambiente virtual ativado (source .venv/bin/activate):
python -m streamlit run dashboard/app.py
```

**Filtros** (em uma linha no topo, valendo para todas as abas): localidade (Brasil, 5 regiões ou 27 UFs; padrão Pernambuco), sexo, indicador e intervalo de anos. Ficavam na barra lateral, que custava 450px de largura em todas as telas; na linha de cima ocupam 86px de altura e devolvem a página inteira para o gráfico.

**Indicadores** (no topo): o indicador escolhido no filtro ganha um cartão grande, com o número em 58px e uma minissérie dos últimos 17 trimestres; os outros quatro ficam ao lado, em `st.metric`. Cinco métricas do mesmo tamanho não dizem por onde começar a ler. A cor da variação respeita o sentido do indicador: desocupação caindo fica verde, participação caindo fica vermelho.

**Cor:** o laranja `#ff6002` é o mesmo da apresentação, e com o azul `#1F6FEB` forma o único par que carrega significado — validado para daltonismo (ΔE 30,9 em protanopia, contra um mínimo de 8). Os cinzas são contexto, não cor: quem lidera cada gráfico é a localidade escolhida, e o resto é régua. Como o laranja fica pouco abaixo do contraste mínimo contra o branco (2,95:1 para 3:1 exigidos), todo gráfico traz o valor escrito na ponta da linha e uma tabela em **"Ver tabela"** — é isso que torna a cor legível sem depender de enxergá-la bem.

**Abas:**

| Aba | O que mostra |
|---|---|
| 📈 Evolução | Série trimestral do indicador escolhido para a localidade, a sua Grande Região e o Brasil (ex.: PE × Nordeste × Brasil), com um texto comparando o trimestre mais recente. Trimestres sem dado aparecem como lacuna sombreada, nunca como zero. |
| 🏆 Ranking das UFs | As 27 UFs ordenadas pelo indicador num trimestre escolhido: a UF selecionada em laranja, as demais da mesma região em cinza médio, o restante em cinza claro, a média do Brasil como linha de referência e a **posição** da UF. |
| ⚖️ Homens × Mulheres | Série por sexo e a diferença Mulheres − Homens (mais recente, quanto mudou desde o início e a média do período). |
| 💰 Renda e gap de gênero | **(camada ouro)** Renda média de homens e mulheres na localidade, o gap em R$ e em %, quanto ele mudou desde 2012, as duas séries com **a faixa entre elas sombreada** (o gap vira o objeto desenhado, em vez de algo que se infere comparando duas linhas) e o ranking do gap nas 27 UFs. A linha "Total" não entra: ela é a média das outras duas. |
| 🛒 Inflação e poder de compra | **(camada ouro)** A mesma renda vista de duas maneiras — a preços de hoje e a preços da época, reconstruída com o IPCA —, o ganho real contra a inflação acumulada do período, e a dispersão desocupação × IPCA em 12 meses, trimestre a trimestre. |
| 🛠️ Caminho do dado | O fluxo API → bronze → prata → produto, com números ao vivo: quantidade de cargas e documentos na bronze (MongoDB), data da última extração, registros e nulos na prata (NeonDB), e uma amostra da tabela. Pensada para a apresentação. |

**📈 Evolução:** taxa de desocupação de Pernambuco × Nordeste × Brasil, com a lacuna da pandemia (2020–2021) sombreada.

![Aba Evolução](docs/dashboard-evolucao.png)

**🏆 Ranking das UFs:** taxa de informalidade no 2º trimestre de 2026, com Pernambuco em 9º lugar.

![Aba Ranking das UFs](docs/dashboard-ranking.png)

**⚖️ Homens × Mulheres:** desocupação por sexo em Pernambuco.

![Aba Homens × Mulheres](docs/dashboard-homens-mulheres.png)

**💰 Renda e gap de gênero** (camada ouro): renda de homens e mulheres em Pernambuco, com o gap em R$ e em %.

![Aba Renda e gap de gênero](docs/dashboard-renda-gap.png)

**🛒 Inflação e poder de compra** (camada ouro): a mesma renda a preços de hoje e a preços da época, reconstruída com o IPCA.

![Aba Inflação e poder de compra](docs/dashboard-poder-de-compra.png)

**🛠️ Caminho do dado:** o fluxo API → bronze → prata → produto, com os números ao vivo do MongoDB e do NeonDB.

![Aba Caminho do dado](docs/dashboard-caminho-do-dado.png)

## Roteiro da apresentação (caminho do dado)

1. **API pública:** abrir a URL que o `Extract` monta, por exemplo `https://servicodados.ibge.gov.br/api/v3/agregados/4093/periodos/202602/variaveis/4099?localidades=N3[26]&classificacao=2[all]`, e mostrar o JSON com os símbolos `...`. Em seguida, a do IPCA (`.../agregados/1737/periodos/202601-202610/variaveis/2266?localidades=N1[all]`), para mostrar que é outra pesquisa, mensal e sem classificação.
2. **Pipeline:** na UI do Airflow, disparar a DAG `ibge_pnadc_etl` e mostrar os quatro ramos, as 25 tasks e o log de `validar_neon_pnadc` (`28710 registros ... = 28710 na bronze`). Sem Docker, dá para usar `uv run main.py`.
3. **Bronze:** no MongoDB Atlas (Browse Collections → `IBGE.PNADC`, `IBGE.RENDIMENTO`, `IBGE.IPCA`), mostrar os documentos brutos e o campo `data_extracao` de cada carga.
4. **Prata:** no SQL Editor do Neon, rodar as consultas da seção [Resultado](#resultado).
5. **Ouro:** rodar as duas últimas consultas daquela seção — o ranking do gap por UF e o salário de PE a preços de hoje × a preços da época — e lembrar que nenhuma tabela do IBGE responde isso sozinha.
6. **Idempotência:** rodar o pipeline de novo e mostrar que `SELECT COUNT(*) FROM pnadc` continua 28.710, enquanto o número de cargas na bronze aumenta em 1.
7. **Produto:** abrir o dashboard, começando pela aba 🛠️ *Caminho do dado* (os números batem com os passos 3 a 6) e depois as análises de PE, terminando nas abas 💰 e 🛒.

## Orquestração com Airflow (Astronomer)

A pipeline também roda orquestrada pelo [Apache Airflow](https://airflow.apache.org/), usando o [Astro CLI](https://www.astronomer.io/docs/astro/cli/overview) da Astronomer, que sobe o Airflow localmente em containers Docker. A DAG `ibge_pnadc_etl` (`dags/ibge_etl_dag.py`) transforma cada etapa do `main.py` em uma task, chamando os mesmos métodos das classes `Extract`, `Transformer` e `Loader`:

As tasks são genéricas e recebem o nome da fonte; um laço sobre o registro `FONTES` as instancia uma vez para cada agregado, com `.override(task_id=...)`. São **quatro ramos paralelos de seis tasks** (25 no total), que se encontram na task final da camada ouro. A quarta fonte não exigiu nenhuma linha nova aqui: o laço é sobre `FONTES`.

```
extrair_api_pnadc ──► carregar_mongo_pnadc ──► … ──► validar_neon_pnadc ───────┐
extrair_api_rendimento ──► … ─────────────────────► validar_neon_rendimento ───┼──► construir_ouro
extrair_api_ipca ──► … ───────────────────────────► validar_neon_ipca ─────────┤
extrair_api_ipca_recife ──► … ────────────────────► validar_neon_ipca_recife ──┘
```

| Task (por fonte) | O que faz |
|---|---|
| `extrair_api_<fonte>` | Busca a série na API do IBGE (`Extract.por_fonte`). |
| `carregar_mongo_<fonte>` | Acrescenta o dado bruto à coleção da fonte no MongoDB Atlas, com `data_extracao` (`Loader.load_mongo`). |
| `extrair_mongo_<fonte>` | Recupera do Atlas a carga mais recente (`Extract.extract_collection_from_mongo`). |
| `transformar_<fonte>` | Converte o JSON em `DataFrame` com o engine configurado (`get_transformer().transformar`; Spark por padrão). |
| `carregar_neon_<fonte>` | Faz upsert do `DataFrame` na tabela da prata correspondente (`Loader.load_neon`). |
| `validar_neon_<fonte>` | Confere se o NeonDB tem, com a `data_extracao` desta carga, a mesma quantidade de registros da bronze; falha caso contrário. |
| `construir_ouro` | Depois que as quatro fontes passam na validação, recalcula em SQL `poder_de_compra` e `gap_genero` (`Loader.load_ouro`). |

Os dados passam de uma task para a outra por XCom. Cada task tem 2 *retries*, com 1 minuto de intervalo, e a DAG está agendada para rodar mensalmente (`@monthly`, sem *catchup*). Se uma task falha, as seguintes ficam como `upstream_failed`, então dá pra ver na UI em qual etapa e em qual fonte ocorreu o erro — e a camada ouro não é recalculada com dado pela metade, porque depende das quatro validações.

`tests/dags/test_dag_integrity.py` confere exatamente isso: que existem as seis etapas para cada fonte de `FONTES`, que dentro de cada fonte uma depende da anterior, e que `construir_ouro` depende da validação de todas.

### Como executar

Requisitos: Docker em execução e o Astro CLI (`brew install astro`). O `.env` da raiz, com `MONGODB_URI` e `NEON_URI`, é injetado automaticamente nos containers.

```bash
astro dev parse    # valida a DAG (sem erros de import)
astro dev pytest   # roda os testes em tests/dags/
astro dev start    # sobe o Airflow e mostra a URL da UI
astro dev stop     # encerra os containers
```

Na UI do Airflow (URL exibida pelo `astro dev start`):

1. Ative a DAG `ibge_pnadc_etl` e clique em **Trigger** para executá-la.
2. Acompanhe a execução na aba **Grid** (histórico de runs) e na aba **Graph** (ordem e estado das tasks).
3. Clique em uma task para ver os **Logs**: `validar_neon` mostra, por exemplo, `Validação OK: 28710 registros na tabela 'pnadc' do NeonDB = 28710 na bronze`.
4. Em caso de falha, a task fica vermelha e o log mostra o erro. Depois de corrigir, use **Clear** na task para reexecutá-la a partir dali.

## Servidor MCP (aula 10)

A pasta `mcp_server/` tem um servidor [MCP](https://modelcontextprotocol.io/) feito com [FastMCP](https://gofastmcp.com/) que aponta para o mesmo NeonDB carregado pelo pipeline. Com ele, um app de IA (Claude Desktop, VS Code, Cursor…) consegue consultar as tabelas do projeto e responder perguntas em português. Como o servidor descobre o esquema pelo catálogo do Postgres (`listar_tabelas` e `esquema_completo`), as tabelas novas — `rendimento`, `ipca`, `poder_de_compra` e `gap_genero` — passaram a estar disponíveis sem nenhuma mudança no código dele.

| Arquivo | Conteúdo |
|---|---|
| `banco.py` | `BancoNeon`: conexão **somente leitura** (`readonly=True`), `consultar`, `listar_tabelas`, `descrever_tabela`, `contar_linhas` e `esquema_completo`. `BancoComLimite` herda dela e devolve no máximo 10 linhas em `consultar`. |
| `assistente.py` | `AssistenteGPT`: `perguntar`, `gerar_sql` (pergunta → SELECT) e `explicar_resultado` (dados → frase). |
| `servidor.py` | Ferramentas MCP: `listar_tabelas`, `descrever_tabela`, `contar_linhas`, `executar_select` e `perguntar_ao_banco`. |
| `cliente_teste.py` | Cliente em memória que lista as ferramentas e faz uma pergunta pelo terminal. |

Variáveis no `.env`, além do `NEON_URI` que já existe:

```
GPT=sk-...            # chave criada em platform.openai.com
MODELO=gpt-6-luna     # opcional; se não existir, o padrão é gpt-6-luna
```

```bash
uv run python mcp_server/cliente_teste.py                 # teste pelo terminal
uv run fastmcp dev inspector mcp_server/servidor.py       # teste visual no MCP Inspector
```

Exercícios:
1. **Nova ferramenta:** `contar_linhas(tabela)` confere se o nome está na lista de tabelas reais (nome de tabela não pode ir no `%s`) e monta o `COUNT(*)` com `sql.Identifier`.
2. **Modelo configurável:** `os.getenv("MODELO", "gpt-6-luna")` no `servidor.py`.
3. **Herança:** `BancoComLimite(BancoNeon)` usa `super()` no construtor e em `consultar`. No `servidor.py`, trocar `BancoNeon` por `BancoComLimite` basta (polimorfismo). O `listar_tabelas` usa a consulta do pai diretamente, para o catálogo de tabelas nunca ser cortado pelo limite.

Testado: `listar_tabelas` → `['gap_genero', 'ipca', 'pnadc', 'poder_de_compra', 'rendimento', 'teste_neon']`, `contar_linhas("pnadc")` → 28.710, `SELECT * FROM pnadc` → 10 linhas, `DELETE FROM pnadc` → `cannot execute DELETE in a read-only transaction`.

## Requisitos da entrega

- [x] Implementação em Python com orientação a objetos (`Extract`, `Transformer`, `Loader`).
- [x] Fluxo obrigatório **API → MongoDB Atlas → Transformação → NeonDB**.
- [x] Dados extraídos da API gravados no MongoDB Atlas (NoSQL) com `load_mongo`.
- [x] Dados **recuperados do Atlas** (`extract_collection_from_mongo`) antes da transformação, em vez de reaproveitar o retorno da API.
- [x] Transformação em `DataFrame` pandas pronto para carga.
- [x] Dados transformados gravados no NeonDB (relacional em nuvem) com `load_neon`.
- [x] Credenciais em variáveis de ambiente (`.env`), lidas uma única vez em `src/config.py`.
- [x] Docstring em todos os métodos públicos.
- [x] Funcionamento completo testado: cargas brutas com `data_extracao` na coleção `PNADC` do Atlas e 28.710 registros na tabela `pnadc` do NeonDB.
- [x] Pipeline orquestrada no Airflow (Astro CLI): etapas como tasks da DAG `ibge_pnadc_etl`, executadas em ordem pelas dependências e acompanhadas pela UI do Airflow.
- [x] Todas as séries da API chegam ao destino (sem índices fixos no Transform), com a contagem bronze × NeonDB conferida a cada execução.
- [x] Dados ausentes do IBGE (`...`, `..`, `X`) gravados como nulo, e não como zero.
- [x] Camada bronze com histórico de cargas (`data_extracao`), e transformação lendo só a mais recente.
- [x] Dashboard Streamlit (`dashboard/app.py`) lendo do NeonDB, com filtros, gráficos e indicadores (`st.metric`), paleta validada para daltonismo e tabela em cada gráfico.
- [x] Produto de dados (Observatório do mercado de trabalho) com 5 indicadores, 33 localidades e a aba "Caminho do dado" para a apresentação.
- [x] Carga idempotente no NeonDB (upsert por chave primária), verificada rodando o pipeline duas vezes.
- [x] Transformação com **Spark** (`SparkTransformer`, PySpark 4.3), como engine padrão do pipeline, com o engine pandas mantido como alternativa e um teste comparando os dois.
- [x] **Mais de uma análise**: além do desemprego da aula, o pipeline traz rendimento real (agregado 5436), IPCA do Brasil (1737) e IPCA da RM do Recife (1419 + 7060), de duas pesquisas e duas periodicidades.
- [x] **Camada ouro** com as análises próprias do projeto (`poder_de_compra` e `gap_genero`), calculada em SQL sobre as quatro tabelas da prata e exposta em duas abas do dashboard.
- [x] Detalhamento do projeto em [`docs/DETALHAMENTO.md`](docs/DETALHAMENTO.md) e [`docs/DETALHAMENTO.pdf`](docs/DETALHAMENTO.pdf).
