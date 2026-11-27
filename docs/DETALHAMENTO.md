# Detalhamento do projeto — Pipeline ETL da PNAD Contínua (IBGE)

| Identificação | |
|---|---|
| **Disciplina** | Engenharia de Dados e Big Data |
| **Curso** | Análise e Desenvolvimento de Sistemas (ADS) — CESAR School |
| **Integrante** | Maria Luiza Vieira Belo (4º Período Regular) |
| **Repositório** | <https://github.com/vbluuiza/elt_poo_ibge_ed_cesar> |
| **Produto de dados** | Observatório do mercado de trabalho (dashboard em Streamlit) + servidor MCP |
| **Data deste documento** | 27 de novembro de 2026 |

---

## 1. Resumo executivo

Este projeto é um pipeline de dados completo, do dado público bruto até um produto que
qualquer pessoa consegue usar. Ele extrai da **API de agregados do IBGE (SIDRA)** os
indicadores do mercado de trabalho da **PNAD Contínua** (agregado 4093), guarda a
resposta crua em um banco NoSQL na nuvem (**MongoDB Atlas**, camada bronze), transforma
esse dado com **Apache Spark**, grava o resultado em um banco relacional na nuvem
(**NeonDB/PostgreSQL**, camada prata) e entrega três produtos que leem **do banco, nunca
da API**: um **dashboard em Streamlit**, um **servidor MCP** que responde perguntas em
português sobre a tabela final, e a própria tabela, consultável por SQL.

Tudo em Python com orientação a objetos, orquestrado pelo **Apache Airflow** e com as
credenciais fora do código.

| Em números | |
|---|---|
| Indicadores extraídos | 5 (desocupação, pessoas desocupadas, informalidade, participação, nível da ocupação) |
| Recortes por sexo | 3 (Total, Homens, Mulheres) |
| Localidades | 33 (Brasil + 5 Grandes Regiões + 27 UFs) |
| Período | 2012-T1 a 2026-T2 (58 trimestres) |
| Registros na camada prata | **28.710** por carga (5.325 nulos, por não divulgação do IBGE) |
| Cargas guardadas na camada bronze | 12 cargas / 53 documentos (histórico preservado; 1 documento é anterior ao campo `data_extracao`) |
| Linhas de verificação | contagem bronze × prata a cada execução; o pipeline falha se divergir |

---

## 2. Contexto e objetivo

A PNAD Contínua é a principal fonte oficial sobre trabalho no Brasil, mas o acesso a ela
é pouco convidativo: a API do SIDRA devolve um JSON profundamente aninhado, com códigos
numéricos no lugar de nomes, períodos como chaves de dicionário (`"202602"`) e símbolos
no lugar dos números quando o dado não existe (`"..."`, `".."`, `"X"`, `"-"`).

O objetivo do projeto é transformar isso em algo **consultável e confiável**:

1. preservar o dado bruto, exatamente como veio, para auditoria (camada **bronze**);
2. tratá-lo uma vez, com regras explícitas e testadas, em uma tabela relacional com
   tipos, chave primária e nulos de verdade (camada **prata**);
3. construir sobre essa tabela um produto que responda perguntas reais — por exemplo
   *"a informalidade em Pernambuco é maior que a média do Nordeste?"* ou *"a diferença
   de desocupação entre homens e mulheres aumentou desde 2012?"*.

O recorte de interesse é **Pernambuco**, comparado à sua região e ao Brasil, mas o
pipeline carrega todas as 33 localidades e o produto permite consultar qualquer uma.

---

## 3. Fonte de dados

**API:** `https://servicodados.ibge.gov.br/api/v3/agregados` — pública, sem chave e sem
cadastro.

**Agregado 4093:** *Pessoas de 14 anos ou mais de idade, total, na força de trabalho,
ocupadas, desocupadas, fora da força de trabalho, em situação de informalidade e
respectivas taxas e níveis, por sexo.*

| Variável | Código | Unidade |
|---|---|---|
| Taxa de desocupação | 4099 | % |
| Pessoas desocupadas | 4092 | Mil pessoas |
| Taxa de participação na força de trabalho | 4096 | % |
| Nível da ocupação | 4097 | % |
| Taxa de informalidade das pessoas ocupadas | 12466 | (vazia na API; tratada como %) |

**Classificação 2 (Sexo):** `6794` Total, `4` Homens, `5` Mulheres — pedida à API como
`classificacao=2[all]`.

**Níveis territoriais:** `N1` Brasil, `N2` Grandes Regiões, `N3` Unidades da Federação —
pedidos como `localidades=N1[all]|N2[all]|N3[all]`.

Exemplo de URL que a classe `Extract` monta:

```
https://servicodados.ibge.gov.br/api/v3/agregados/4093/periodos/201201-202602
  /variaveis/4099|4092|4096|4097|12466?localidades=N1[all]|N2[all]|N3[all]&classificacao=2[all]
```

A resposta é uma lista com uma entrada por variável; dentro dela, `resultados` (um por
combinação de categoria da classificação), e dentro de cada resultado, `series` (uma por
localidade), cada uma com um dicionário `serie` de período → valor.

---

## 4. Arquitetura da solução

```
 API do IBGE          MongoDB Atlas        Transformação         NeonDB            Produtos
 (SIDRA, 4093)        (bronze)             (Spark)               (prata)
 ────────────         ─────────────        ─────────────         ──────────        ──────────────
 5 indicadores   ──►  JSON bruto de    ──► explode das      ──►  tabela pnadc  ──► dashboard
 × 3 sexos            cada carga,          listas e mapas        1 linha por        Streamlit
 × 33 localidades     marcada com          aninhados;            indicador ×    ──► servidor MCP
 × 58 trimestres      data_extracao        ausentes → nulo       sexo ×             (IA + SQL)
                      (nada é apagado)     regiões, datas        localidade ×   ──► SQL direto
                                                                 trimestre
                                                                 upsert por PK
        └──────────── orquestrado pela DAG ibge_pnadc_etl no Airflow (@monthly) ────────────┘
```

**Por que duas camadas e dois tipos de banco**

- a **bronze** no MongoDB guarda o JSON como ele é: aninhado, com chaves variáveis e sem
  esquema fixo. É o tipo de dado em que um banco de documentos é melhor que um
  relacional, e é o que permite reprocessar uma carga antiga sem chamar a API de novo;
- a **prata** no NeonDB tem esquema, tipos, chave primária e nulos — o que torna o dado
  consultável por SQL, por BI e pelo dashboard, com garantia de não duplicar.

**Tecnologias**

| Camada | Tecnologia |
|---|---|
| Linguagem | Python 3.12 (POO), `uv` para dependências |
| Extração | `requests` |
| Camada bronze | MongoDB Atlas (`pymongo`) |
| Transformação | **Apache Spark 4.3 (PySpark)**, com pandas como engine alternativo |
| Camada prata | NeonDB — PostgreSQL gerenciado (`SQLAlchemy` + `psycopg2`) |
| Orquestração | Apache Airflow 3 (Astro CLI / Astronomer, em Docker) |
| Produto | Streamlit + Plotly |
| Produto (IA) | Servidor MCP com FastMCP + cliente `openai` |
| Testes | pytest |

---

## 5. Estrutura do repositório

```
ibge-etl/
├── main.py                       # pipeline completo, etapa por etapa
├── src/
│   ├── config.py                 # .env lido uma única vez + get_transformer()
│   ├── extract.py                # Extract: API do IBGE e leitura da bronze
│   ├── transform.py              # Transformer: transformação em pandas
│   ├── transform_spark.py        # SparkTransformer: transformação em Spark (padrão)
│   └── load.py                   # Loader: Mongo (bronze), Neon (prata), SQLite, JSON
├── dags/ibge_etl_dag.py          # DAG ibge_pnadc_etl (6 tasks)
├── dashboard/app.py              # produto: Observatório do mercado de trabalho
├── mcp_server/
│   ├── banco.py                  # BancoNeon (somente leitura) e BancoComLimite
│   ├── assistente.py             # AssistenteGPT: pergunta → SQL → resposta
│   ├── servidor.py               # ferramentas MCP (FastMCP)
│   └── cliente_teste.py          # cliente em memória, para testar no terminal
├── tests/
│   ├── test_transform_engines.py # Spark × pandas: mesmo resultado
│   ├── fixtures/pnadc_bruto.json # dado bruto real da API, para os testes
│   └── dags/test_dag_integrity.py
├── docs/                         # prints do dashboard e este detalhamento
├── scripts/md_to_pdf.py          # gera docs/DETALHAMENTO.pdf a partir do .md
├── Dockerfile, requirements.txt, packages.txt   # imagem do Airflow
└── pyproject.toml, uv.lock, .env (fora do Git)
```

---

## 6. Implementação: orientação a objetos por etapa

Cada etapa do ETL é uma classe, com os valores fixos da fonte (URL base, código do
agregado, período padrão, caminhos, nomes de tabela) definidos no `__init__` — nunca
escritos soltos dentro dos métodos — e com docstring em todos os métodos públicos.

### 6.1 `Extract` (`src/extract.py`)

Responsável por **buscar** dados, tanto na API quanto na camada bronze.

| Método | O que faz |
|---|---|
| `agregado(agregado_id, variaveis, localidades, periodo_inicio, periodo_fim, classificacao)` | Consulta genérica a **qualquer** agregado do IBGE: monta a URL, faz `requests.get` com `timeout` e `raise_for_status()`. |
| `pnadc(variaveis, niveis, estado, periodo_inicio, periodo_fim)` | Atalho para o agregado 4093: valida os parâmetros contra os dicionários de classe e delega para `agregado`. |
| `extract_collection_from_mongo(db_name, collection_name)` | Lê do Atlas **somente a carga mais recente** (maior `data_extracao`), que é o que a transformação consome. |
| `close()` | Encerra a conexão com o MongoDB. |

Os conjuntos fechados de opções da fonte são **dicionários de classe**, usados para
validar o que chega e para dar mensagens de erro úteis:
`VARIAVEIS_PNADC` (34 variáveis do agregado), `UFS` (os 27 códigos do IBGE) e
`NIVEIS_TERRITORIAIS` (N1, N2, N3). Pedir uma variável que não existe no agregado falha
na hora, com a lista dos códigos inválidos, em vez de devolver JSON vazio.

Este desenho é o que atendeu ao desafio de **15/08**: uma única solução parametrizável,
em vez de um script por série. Trocar de indicador, de recorte de sexo ou de localidade é
mudar argumento, não código.

### 6.2 `Transformer` (`src/transform.py`) e `SparkTransformer` (`src/transform_spark.py`)

Responsáveis por transformar o JSON bruto em um DataFrame pronto para carga. Os dois têm
o mesmo contrato público — `transform_pnadc(data) -> DataFrame` — e `SparkTransformer`
**herda** de `Transformer` (detalhes na seção 7).

Regras de negócio aplicadas:

- **uma linha por indicador × sexo × localidade × trimestre**, percorrendo *todas* as
  listas da resposta, sem índices fixos;
- **símbolos de dado ausente do SIDRA viram nulo**, não zero (seção 10.2);
- **Grande Região** derivada do primeiro dígito do código IBGE da UF (26 → Nordeste);
- **período** convertido de `"202602"` para a data do primeiro dia do trimestre
  (`2026-04-01`), com `ano` e `tri` em colunas próprias;
- **unidade vazia** (a API devolve `""` para a variável 12466) gravada como nulo;
- **validação de contagem**: o número de linhas geradas é comparado com
  `contar_registros_brutos(data)`, e a transformação falha se divergir.

### 6.3 `Loader` (`src/load.py`)

Responsável por **persistir**.

| Método | Destino | Comportamento |
|---|---|---|
| `load_mongo(data, db, collection)` | MongoDB Atlas (bronze) | **Acrescenta** os documentos da carga, todos com a mesma `data_extracao` (UTC), e cria índice nesse campo. Nada é apagado. Devolve a `data_extracao` usada. |
| `load_neon(df)` | NeonDB (prata) | Cria a tabela com chave primária se não existir, sobe o DataFrame para uma tabela de *staging* e faz `INSERT ... ON CONFLICT (chave) DO UPDATE`, tudo em **uma transação**. Carga **idempotente**. |
| `count_neon(data_extracao)` | NeonDB | Conta as linhas da tabela, opcionalmente só as de uma carga — usado na validação final. |
| `load_sqlite(df)` | SQLite local | Mantido da primeira entrega (atividade de 22/08); desativado no `main.py`. |
| `load_json(path, data)` | Arquivo local | Salva o bruto em disco, criando as pastas. |

### 6.4 `config.py` — configuração central

`src/config.py` chama `load_dotenv` **uma única vez**, com caminho absoluto para o `.env`
da raiz (funciona de qualquer pasta), e expõe constantes: `MONGODB_URI`, `NEON_URI`,
`GPT`, `MODELO`, `TRANSFORM_ENGINE`, `SPARK_UI`, `MONGO_DB`, `MONGO_COLLECTION`,
`NEON_TABLE`, `PNADC_VARIAVEIS` e `PNADC_NIVEIS`. Nenhum outro arquivo do projeto chama
`os.getenv`: `extract.py`, `load.py`, `main.py`, a DAG, o dashboard e o servidor MCP
importam daqui.

Duas funções completam o módulo:

- `require(nome, valor)` — falha com mensagem clara se uma variável obrigatória não
  estiver no `.env`, em vez de estourar um erro de conexão confuso;
- `get_transformer()` — devolve o transformador do engine configurado, com import tardio
  do PySpark (quem usa pandas não paga o custo de carregá-lo).

O `.env` está no `.gitignore` e nunca foi para o repositório.

---

## 7. Transformação com Apache Spark

### 7.1 Desenho: herança em vez de duplicação

```
Transformer  (src/transform.py, pandas)
   │  VALORES_AUSENTES, VALOR_ZERO_ABSOLUTO, REGIOES, contar_registros_brutos
   │  transform_pnadc()  ← laços em Python
   ▼
SparkTransformer  (src/transform_spark.py, PySpark)
      herda tudo acima; sobrescreve só transform_pnadc()  ← DataFrames Spark
```

`SparkTransformer` herda de `Transformer` as regras que **não dependem do motor de
cálculo**: os símbolos de dado ausente do SIDRA, o mapa de Grandes Regiões e a contagem
de registros brutos usada na validação. Assim, uma correção de regra de negócio vale para
os dois engines, e só a execução muda. Como o contrato público é idêntico, `Extract`,
`Loader`, o `main.py`, a DAG e o dashboard não sabem qual engine está rodando.

A escolha é feita por `TRANSFORM_ENGINE` no `.env` (`spark`, o padrão, ou `pandas`), via
`get_transformer()`.

### 7.2 O que a transformação em Spark faz

**Esquema explícito.** O JSON é lido com um `StructType` declarado (`ESQUEMA_IBGE`), em
que `serie` (período → valor) e `categoria` (código → nome) são `MapType`. Isso é
necessário porque as chaves desses dois objetos são **dinâmicas**: a inferência automática
do Spark as leria como campos de um *struct* e perderia qualquer período ou categoria que
não apareça no primeiro documento.

**Só `explode`, nenhum índice fixo.** A estrutura aninhada é aberta em cinco passos:

```python
.select(..., F.explode("resultados").alias("resultado"))
.select("*", F.explode("resultado.classificacoes").alias("classificacao"))
.select("*", F.explode(F.map_values("classificacao.categoria")).alias("sexo"))
.select("*", F.explode("resultado.series").alias("serie_obj"))
.select("*", F.explode("serie_obj.serie").alias("periodo_bruto", "valor_bruto"))
```

Vale reparar no terceiro passo: o sexo sai de `explode(map_values(categoria))`, e não do
primeiro valor do mapa. Se uma classificação vier com mais de uma categoria, as linhas se
multiplicam e a validação de contagem **acusa**, em vez de descartar dado em silêncio. É
a mesma lição da atividade de 24/10, aplicada ao código novo.

**Transformações colunares.**

| Coluna | Expressão Spark |
|---|---|
| `valor` | `when(... isin(VALORES_AUSENTES), null).when(... == "-", 0.0).otherwise(cast("double"))` |
| `regiao` | `create_map(REGIOES)[substring(localidade_id, 1, 1)]`, só para o nível N3; o próprio nome para N2; nulo para o Brasil |
| `periodo` | `make_date(ano, (tri - 1) * 3 + 1, 1)` |
| `ano`, `tri` | `substr` do período bruto (`"202602"` → 2026 e 2), com `cast("int")` |
| `unidade` | `when(length(trim(unidade)) == 0, null)` |

No fim, `toPandas()` entrega o resultado para `Loader.load_neon` — o Load não muda — e a
mesma validação de contagem do engine pandas é aplicada.

### 7.3 Prova de equivalência

`tests/test_transform_engines.py` roda os dois engines sobre o mesmo dado e compara os
DataFrames linha por linha (`pandas.testing.assert_frame_equal`), em dois casos:

1. **dado real** da API, salvo em `tests/fixtures/pnadc_bruto.json`;
2. **caso ampliado**, construído no teste para cobrir o que o arquivo real não tem: os 3
   recortes de sexo, os 3 níveis territoriais, os quatro símbolos de ausente, o zero
   absoluto `-`, a unidade vazia e o campo `data_extracao` da bronze.

Mais dois testes conferem invariantes do engine Spark: cada símbolo de ausente do bruto
virou exatamente um nulo, cada `-` virou exatamente um zero, a chave primária não repete
e a Grande Região foi preenchida corretamente por nível.

```
$ uv run pytest tests/test_transform_engines.py -q
....                                                      [100%]
4 passed
```

O mesmo conjunto roda dentro do container do Airflow (`astro dev pytest` → *All tests
passed!*), o que também prova que o Spark funciona na imagem do Airflow.

### 7.4 Avaliação honesta do ganho

| Engine | Tempo da transformação de 28.710 linhas |
|---|---|
| pandas | **0,07 s** |
| Spark (`local[*]`, incluindo subir a sessão) | **4,76 s** |

Neste volume, o Spark é mais lento — quase todo o tempo é a inicialização da sessão. Ele
está no projeto pelo que oferece **quando a série cresce**: execução distribuída,
avaliação preguiçosa com plano otimizado e o mesmo código rodando em um cluster sem
mudança. Como o custo de manter os dois caminhos é baixo (herança + um teste de
equivalência), o pandas continua disponível em um comando — útil, por exemplo, em uma
máquina sem Java.

**Requisito novo:** Java 17+. Local, `java -version` (OpenJDK 17). No container do
Airflow, o `packages.txt` instala `openjdk-21-jre-headless` e o `requirements.txt`
instala o `pyspark`.

---

## 8. Modelo de dados da camada prata

Tabela `pnadc` no NeonDB:

| Coluna | Tipo | Descrição |
|---|---|---|
| `periodo` | `DATE NOT NULL` | Primeiro dia do trimestre (2026-04-01 = 2026-T2) |
| `ano`, `tri` | `INTEGER NOT NULL` | Ano e trimestre |
| `variavel_id` | `INTEGER NOT NULL` | Código da variável no IBGE (ex.: 4099) |
| `variavel` | `TEXT NOT NULL` | Nome da variável, como o IBGE devolve |
| `unidade` | `TEXT` | `%` ou `Mil pessoas`; nulo quando a API não informa |
| `sexo` | `TEXT NOT NULL` | Total, Homens ou Mulheres |
| `nivel` | `TEXT NOT NULL` | Brasil, Grande Região ou Unidade da Federação |
| `localidade_id` | `INTEGER NOT NULL` | Código IBGE da localidade |
| `localidade` | `TEXT NOT NULL` | Nome da localidade |
| `regiao` | `TEXT` | Grande Região; nulo para o Brasil |
| `valor` | `DOUBLE PRECISION` | Valor do indicador; **nulo** quando o IBGE não divulgou |
| `data_extracao` | `TIMESTAMPTZ NOT NULL` | Carga da bronze de onde a linha veio |

**Chave primária:** `(variavel_id, sexo, nivel, localidade_id, periodo)`.

O `nivel` entra na chave por um motivo descoberto pela própria validação do pipeline: o
IBGE **reusa códigos entre níveis territoriais** — o Brasil (N1) e a região Norte (N2)
têm, os dois, o código `1`. Sem o `nivel` na chave, 870 linhas colidiam e uma de cada par
era descartada no `ON CONFLICT`, fazendo a contagem bronze × prata não fechar. Foi a
checagem automática que apontou o erro, não uma inspeção manual.

---

## 9. Orquestração com Airflow

A DAG `ibge_pnadc_etl` (`dags/ibge_etl_dag.py`) transforma cada etapa do `main.py` em uma
task, chamando os mesmos métodos das mesmas classes:

```
extrair_api ─► carregar_mongo ─► extrair_mongo ─► transformar ─► carregar_neon ─► validar_neon
```

| Task | O que faz |
|---|---|
| `extrair_api` | `Extract.pnadc` — busca as séries na API do IBGE |
| `carregar_mongo` | `Loader.load_mongo` — acrescenta o bruto ao Atlas com `data_extracao` |
| `extrair_mongo` | `Extract.extract_collection_from_mongo` — lê a carga mais recente |
| `transformar` | `get_transformer().transform_pnadc` — Spark por padrão |
| `carregar_neon` | `Loader.load_neon` — upsert no NeonDB |
| `validar_neon` | `Loader.count_neon` — confere prata × bronze e **falha** se divergir |

Configuração: `schedule="@monthly"` (a PNADC é trimestral; mensal garante pegar a
divulgação sem atraso), `catchup=False`, 2 *retries* por task com 1 minuto de intervalo.
Os dados passam entre tasks por **XCom**, serializados em JSON.

A ordem é garantida pelas dependências: `extrair_mongo` só roda depois de
`carregar_mongo` (`carga_mongo >> data`), porque ler a carga mais recente só faz sentido
depois de gravá-la. Se uma task falha, as seguintes ficam `upstream_failed` e a UI mostra
exatamente onde o fluxo parou.

O ambiente é o **Astro CLI** da Astronomer, que sobe o Airflow local em Docker:

```bash
astro dev parse    # valida as DAGs (constrói a imagem; inclui pyspark + Java)
astro dev pytest   # roda tests/ dentro do container
astro dev start    # sobe o Airflow e mostra a URL da UI
```

> **Observação sobre o enunciado de 17/10:** a atividade pedia **Prefect**. O uso do
> **Airflow** foi combinado com o professor e aprovado. Os requisitos pedidos foram
> cumpridos no Airflow: etapas como tasks, um flow (a DAG) com dependências explícitas,
> ordem garantida e acompanhamento das execuções pela UI.

---

## 10. Qualidade de dados e validações

### 10.1 Nada se perde entre o bruto e o destino

A transformação percorre **todas** as listas da resposta. A versão da aula usava índices
fixos:

```python
serie = data[0]["resultados"][0]["series"][0]["serie"]   # pega só o primeiro de cada
```

Isso descartava Homens e Mulheres (e, depois, 32 das 33 localidades). Hoje há três
checagens em série:

1. o Transform compara as linhas geradas com os pares (série, período) do bruto e falha
   se divergir;
2. o `main.py` compara a contagem da bronze com `SELECT COUNT(*)` da carga no NeonDB;
3. a task `validar_neon` faz a mesma comparação dentro do Airflow.

Resultado da última execução: **28.710 na bronze = 28.710 no NeonDB**.

### 10.2 Dado ausente é nulo, não zero

O SIDRA usa símbolos no lugar do número. Cada um tem um significado diferente:

| Símbolo | Significado no IBGE | Como o pipeline grava |
|---|---|---|
| `...` | Dado numérico não disponível | **nulo** |
| `..` | Não se aplica dado numérico | **nulo** |
| `X` | Omitido para não identificar o informante | **nulo** |
| vazio | — | **nulo** |
| `-` | **Zero absoluto**, não resultante de arredondamento | **0** (é um zero de verdade) |

A versão da aula fazia `replace("...", "0")`, o que gravava *taxa de desocupação de 0%*
nos trimestres em que o IBGE simplesmente não divulgou o número — um valor falso que
puxava médias para baixo e aparecia como mínimo histórico. Hoje são 5.325 nulos em
28.710 registros (18,5%), concentrados sobretudo em 2020-T2 a 2022-T1, quando a coleta
foi afetada pela pandemia. O dashboard mostra esse intervalo como uma **lacuna sombreada**
nos gráficos, nunca como zero.

### 10.3 Cargas idempotentes

- **bronze**: cada execução acrescenta documentos com a sua própria `data_extracao`
  (mesmo instante UTC para toda a carga, com índice nesse campo) e **não apaga nada**; a
  transformação lê só a maior `data_extracao`, então reprocessar não mistura cargas;
- **prata**: `load_neon` faz `INSERT ... ON CONFLICT (chave) DO UPDATE` a partir de uma
  tabela de *staging*, em uma única transação. O `SELECT DISTINCT ON (chave)` do staging
  protege contra duplicatas dentro da própria carga.

Verificado na prática: o pipeline foi executado quatro vezes nesta revisão (três com
Spark e uma com pandas); a tabela continuou com **28.710** linhas, enquanto o número de
cargas na bronze subiu de 8 para 12.

---

## 11. Produto de dados: Observatório do mercado de trabalho

`dashboard/app.py`, em Streamlit, lê a tabela `pnadc` do NeonDB com a conexão de
`src/config.py` (cache de 10 minutos) e **nunca consulta a API do IBGE**.

```bash
python -m streamlit run dashboard/app.py     # a partir da raiz do projeto
```

**Filtros** (barra lateral): localidade (Brasil, 5 regiões ou 27 UFs; abre em
Pernambuco), sexo e intervalo de anos.

**Indicadores** (`st.metric`): o valor mais recente dos 5 indicadores, com a variação
contra o trimestre anterior. A cor respeita o sentido do indicador — desocupação caindo
fica verde; participação caindo fica vermelha.

| Aba | O que mostra |
|---|---|
| 📈 Evolução | Série trimestral do indicador para a localidade, a sua Grande Região e o Brasil, com lacunas sombreadas e um texto comparando o trimestre mais recente |
| 🏆 Ranking das UFs | As 27 UFs ordenadas em um trimestre, com a UF escolhida em destaque, as da mesma região em verde, a linha do Brasil como referência e a posição no ranking |
| ⚖️ Homens × Mulheres | Série por sexo e a diferença Mulheres − Homens (atual, variação desde 2012 e média do período) |
| 🛠️ Caminho do dado | O fluxo API → bronze → prata → produto com números ao vivo: cargas e documentos no Mongo, data da última extração, registros e nulos no Neon, amostra da tabela |

**📈 Evolução** — desocupação de Pernambuco × Nordeste × Brasil, com a lacuna da pandemia:

![Aba Evolução](dashboard-evolucao.png)

**🏆 Ranking das UFs** — informalidade no 2º trimestre de 2026:

![Aba Ranking das UFs](dashboard-ranking.png)

**⚖️ Homens × Mulheres** — desocupação por sexo em Pernambuco:

![Aba Homens × Mulheres](dashboard-homens-mulheres.png)

**🛠️ Caminho do dado** — a prova visual das camadas, usada na apresentação:

![Aba Caminho do dado](dashboard-caminho-do-dado.png)

Exemplo de leitura possível só por causa do pipeline (2026-T2, Pernambuco): desocupação
**8,3%** (−0,9 p.p. no trimestre), informalidade **45,4%**, participação **51,8%**,
nível da ocupação **47,5%**, **334 mil** pessoas desocupadas — contra 7,6% de desocupação
no Nordeste e 5,4% no Brasil.

---

## 12. Segundo produto: servidor MCP sobre o banco

`mcp_server/` expõe o NeonDB do projeto para um app de IA (Claude Desktop, VS Code,
Cursor) via **MCP**, com FastMCP.

| Arquivo | Conteúdo |
|---|---|
| `banco.py` | `BancoNeon`: conexão **somente leitura** (`set_session(readonly=True)`), `consultar`, `listar_tabelas`, `descrever_tabela`, `contar_linhas`, `valores_distintos`, `esquema_completo`. `BancoComLimite(BancoNeon)` devolve no máximo 10 linhas |
| `assistente.py` | `AssistenteGPT`: `gerar_sql` (pergunta → SELECT) e `explicar_resultado` (dados → frase) |
| `servidor.py` | Ferramentas MCP: `listar_tabelas`, `descrever_tabela`, `contar_linhas`, `executar_select`, `perguntar_ao_banco` |
| `cliente_teste.py` | Cliente em memória para testar pelo terminal |

Cuidados de segurança e de qualidade:

- a sessão é **somente leitura**: `DELETE FROM pnadc` volta
  `cannot execute DELETE in a read-only transaction`;
- nomes de tabela e coluna não vão por parâmetro `%s` (não é permitido em SQL); são
  validados contra o catálogo real e montados com `sql.Identifier`, que evita injeção;
- `esquema_completo` inclui os **valores possíveis** das colunas de texto com poucas
  opções (sexo, nível, localidade), para o modelo não inventar filtros como
  `nivel = 'Total'`;
- `listar_tabelas` chama `BancoNeon.consultar` diretamente, para o catálogo nunca ser
  cortado pelo limite de 10 linhas da subclasse.

**Exercícios da aula 10:** (1) `contar_linhas(tabela)` → 28.710 em `pnadc`;
(2) modelo lido do `.env` (`MODELO`, padrão `gpt-6-luna`), agora via `src/config.py`;
(3) `BancoComLimite(BancoNeon)`, com `super()` no construtor e em `consultar` — no
servidor, trocar a classe foi suficiente (polimorfismo).

---

## 13. Como executar

**Pré-requisitos:** Python 3.12+, [uv](https://docs.astral.sh/uv/), Java 17+ (para o
Spark), Docker + Astro CLI (apenas para o Airflow), contas no MongoDB Atlas e no NeonDB.

```bash
# 1. dependências
uv sync

# 2. .env na raiz (fora do Git)
#    MONGODB_URI=mongodb+srv://<usuario>:<senha>@<cluster>.mongodb.net/
#    NEON_URI=postgresql://<usuario>:<senha>@<host>.neon.tech/<banco>?sslmode=require
#    TRANSFORM_ENGINE=spark      (opcional: spark | pandas)
#    GPT=sk-...                  (opcional: servidor MCP)

# 3. pipeline completo (transformação em Spark)
uv run main.py

# 4. testes: os dois engines produzem o mesmo resultado
uv run pytest tests/test_transform_engines.py -v

# 5. produto
uv run python -m streamlit run dashboard/app.py

# 6. orquestração
astro dev parse && astro dev start

# 7. servidor MCP
uv run python mcp_server/cliente_teste.py
```

No MongoDB Atlas, é preciso liberar o IP em **Security → Network Access**.

---

## 14. Evidências da última execução (27/11/2026)

```
12:53:07 | INFO | Etapa 1/5: extraindo dados da API do IBGE
12:53:07 | INFO | Etapa 2/5: salvando dados brutos no MongoDB Atlas
          5 documento(s) inseridos na coleção 'PNADC' (data_extracao=2026-11-27T15:53:08+00:00)
12:53:09 | INFO | Etapa 3/5: recuperando a carga mais recente do MongoDB Atlas
12:53:10 | INFO | Etapa 4/5: transformando os dados (engine: spark)
          Dados transformados com Spark 4.3.0: 28710 registros (5325 sem valor, gravados como nulo)
12:53:15 | INFO | Etapa 5/5: salvando no NeonDB
          28710 registros gravados (upsert) na tabela 'pnadc' do NeonDB!
12:53:34 | INFO | Pipeline concluído com sucesso: 28710 registros na bronze = 28710 no NeonDB
```

| Verificação | Resultado |
|---|---|
| `pytest tests/test_transform_engines.py` | 4 passed (Spark ≡ pandas) |
| `astro dev parse` | ✔ No errors detected in your Dags |
| `astro dev pytest` | ✔ All tests passed (inclui o Spark dentro do container) |
| `main.py` com `TRANSFORM_ENGINE=spark` | 28.710 = 28.710 |
| `main.py` com `TRANSFORM_ENGINE=pandas` | 28.710 = 28.710 |
| Pipeline rodado 4× | tabela segue com 28.710 linhas (idempotente); bronze foi de 8 para 12 cargas |
| Dashboard | abre lendo a carga de 27/11/2026 15:54 UTC, sem erro |
| Servidor MCP | `listar_tabelas` → `['pnadc', 'teste_neon']`; `contar_linhas('pnadc')` → 28.710; `DELETE` recusado (somente leitura) |

---

## 15. Atendimento às atividades da disciplina

| Data | O que foi pedido | Como está atendido |
|---|---|---|
| **15/08** | Adaptar o código da aula para extrair variáveis e categorias de sexo do agregado 4093, **sem um código por série**; repositório com o nome dos integrantes | `Extract.agregado` é genérico para qualquer agregado; `Extract.pnadc` recebe `variaveis`, `niveis`/`estado` e período, validando contra `VARIAVEIS_PNADC`, `NIVEIS_TERRITORIAIS` e `UFS`. As três variáveis do enunciado (4099, 4096, 12466) estão entre as cinco carregadas, e o sexo vem de `classificacao=2[all]` (Total, Homens, Mulheres). Integrante no README |
| **22/08** | Extract/Transform/Load no padrão da aula, com tipagem, dicionários de classe validados, valores fixos no `__init__`, docstrings, `load_mongo` e `load_sqlite` | As três classes em `src/`, com tipagem nos parâmetros, docstring em todo método público, dicionários de classe validados, URL base/agregado/período/caminhos no `__init__`, `requests.get` + `raise_for_status()`, `Loader.load_mongo` e `Loader.load_sqlite` (este mantido na classe) |
| **19/09** | Fluxo obrigatório **API → MongoDB Atlas → Transformação → NeonDB**, em Python com POO, usando os dois tipos de banco | `main.py` executa exatamente nessa ordem; a transformação **lê do Atlas** (`extract_collection_from_mongo`), não reaproveita o retorno da API; o resultado vai para a tabela `pnadc` do NeonDB |
| **17/10** | Orquestrar a pipeline (Prefect no enunciado; **Airflow** combinado com o professor): etapas como tasks, flow, ordem respeitada, acompanhamento das execuções | DAG `ibge_pnadc_etl` com 6 tasks, dependências explícitas, retries, `@monthly` e acompanhamento pela UI do Airflow (Grid, Graph, Logs) |
| **24/10** | `src/config.py` lido uma vez; conferir se tudo chega ao destino; eliminar índices fixos; ausentes como nulo; `data_extracao` na bronze lendo só a carga mais recente; dashboard Streamlit com filtro, gráfico e `st.metric` | Seções 6.4, 10.1, 10.2, 10.3 e 11. O dashboard tem 3 filtros, 4 abas de gráficos e 5 `st.metric` de indicadores (+ posição no ranking e métricas da aba "Caminho do dado") |
| **14/11 (MCP)** | Servidor MCP apontando para o banco do projeto; `contar_linhas`; modelo no `.env`; classe `BancoComLimite` por herança | Seção 12 — os três exercícios implementados e testados |
| **14/11 (Desafio)** | Produto baseado nos dados, lendo **do banco** e não da API; quanto mais completa a pipeline, melhor (bronze/prata, cargas idempotentes, **Spark**, orquestração, credenciais fora do código) | Dois produtos (dashboard e servidor MCP), ambos lendo só do banco; bronze no Mongo e prata no Neon; cargas idempotentes nas duas camadas; **transformação em Spark** (seção 7); orquestração no Airflow; credenciais no `.env` centralizado |

---

## 16. Decisões técnicas e por quê

| Decisão | Alternativa | Por que assim |
|---|---|---|
| Spark como engine padrão, pandas mantido por herança | só pandas, ou só Spark | atende ao requisito de Spark sem perder o caminho leve; a herança evita duplicar regra de negócio, e um teste garante a equivalência |
| Bronze no Mongo guardando **todas** as cargas | sobrescrever a cada execução | permite auditar e reprocessar uma carga antiga sem chamar a API; é o histórico que a aba "Caminho do dado" mostra |
| Upsert com tabela de staging em uma transação | `to_sql(if_exists="replace")` | não deixa a tabela vazia no meio da carga, não duplica e não apaga o que já estava lá |
| `nivel` dentro da chave primária | chave sem o nível | o IBGE reusa códigos entre níveis (Brasil e Norte são, os dois, `1`) |
| Carregar as 33 localidades, não só PE | só Pernambuco | permite comparar PE com a região e com o Brasil, e o ranking das 27 UFs — o que dá valor analítico ao produto |
| `@monthly` no Airflow | diário | a PNADC é trimestral; mensal pega a divulgação sem gastar execução |
| Airflow em vez de Prefect | Prefect | combinado com o professor; os requisitos de orquestração foram cumpridos |
| UI do Spark desligada por padrão | ligada | o Jetty não serve os arquivos estáticos quando o caminho do projeto tem espaços/acentos, e poluía o log; liga-se com `SPARK_UI=true` |
| Produtos lendo só do banco | ler da API no app | requisito do desafio, e garante que o produto reflete exatamente o dado tratado |

---

## 17. Limitações conhecidas

- **O Spark não traz ganho de desempenho neste volume** (seção 7.4). O valor é de
  arquitetura e escalabilidade, não de velocidade hoje.
- **PySpark 4.3 avisa que ainda não suporta plenamente o pandas 3.0** (`FutureWarning` em
  `toPandas`). Os resultados foram conferidos pelos testes e estão corretos, mas é um
  aviso a acompanhar em futuras atualizações.
- **XCom carregando o DataFrame em JSON** funciona para 28.710 linhas, mas não escala: em
  um volume maior, o certo seria gravar em armazenamento (ex.: Parquet em object storage)
  e passar só o caminho entre as tasks.
- **A sessão Spark sobe e desce dentro da task** `transformar`, pagando a inicialização a
  cada execução. Em produção, usaria um cluster/sessão compartilhada.
- **Não há camada ouro** (agregações pré-calculadas). O dashboard agrega em memória, o
  que é adequado neste tamanho.
- **O `data/ibge.db` versionado** é o SQLite da primeira entrega, em formato antigo (só o
  Total, só PE). Está mantido como registro histórico da atividade de 22/08.
- **A janela de período é fixa** (`201201`–`202602` em `src/config.py`). Quando o IBGE
  divulgar trimestres além disso, o fim precisa ser atualizado.

**Próximos passos naturais:** camada ouro com agregados anuais por UF e sexo; cálculo do
período final a partir dos metadados do agregado; publicação do dashboard (Streamlit
Community Cloud); alerta no Airflow quando a divulgação do IBGE não trouxer trimestre
novo.

---

## 18. Checklist final

- [x] Python com orientação a objetos (`Extract`, `Transformer`, `SparkTransformer`, `Loader`, `BancoNeon`, `BancoComLimite`, `AssistenteGPT`)
- [x] Extração de API pública com `requests.get` + `raise_for_status()`, parâmetros tipados e conjuntos fechados validados por dicionários de classe
- [x] Valores fixos da fonte definidos no `__init__`, não soltos nos métodos
- [x] Docstring em todos os métodos públicos
- [x] Fluxo **API → MongoDB Atlas → Transformação → NeonDB**, com a transformação lendo do Atlas
- [x] Camada bronze (NoSQL) com histórico de cargas marcado por `data_extracao`
- [x] Camada prata (relacional em nuvem) com esquema, tipos, chave primária e nulos
- [x] **Transformação com Apache Spark** como engine padrão, com pandas por herança e teste de equivalência
- [x] Cargas idempotentes nas duas camadas, verificadas rodando o pipeline quatro vezes
- [x] Todas as séries chegam ao destino (sem índices fixos), com contagem bronze × prata a cada execução
- [x] Dados ausentes do IBGE gravados como nulo; `-` gravado como zero
- [x] Credenciais centralizadas fora do código (`.env` + `src/config.py`, sem `os.getenv` espalhado)
- [x] Orquestração e agendamento (DAG `ibge_pnadc_etl` no Airflow, `@monthly`, com retries e validação)
- [x] Testes automatizados, rodando local e dentro do container do Airflow
- [x] Produto de dados lendo **do banco**: dashboard Streamlit (filtros, gráficos, `st.metric`) e servidor MCP
- [x] Documentação: `README.md` e este detalhamento (`docs/DETALHAMENTO.md` / `.pdf`)

---

## 19. Referências

- IBGE — API de agregados (SIDRA), v3: <https://servicodados.ibge.gov.br/api/docs/agregados?versao=3>
- IBGE — Tabela 4093 (PNAD Contínua trimestral) e legenda de sinais: <https://sidra.ibge.gov.br/tabela/4093>
- Apache Spark — documentação do PySpark: <https://spark.apache.org/docs/latest/api/python/>
- Apache Airflow: <https://airflow.apache.org/> · Astro CLI: <https://www.astronomer.io/docs/astro/cli/overview>
- MongoDB Atlas: <https://www.mongodb.com/atlas> · NeonDB: <https://neon.tech/docs>
- Streamlit: <https://docs.streamlit.io/> · FastMCP: <https://gofastmcp.com/> · Model Context Protocol: <https://modelcontextprotocol.io/>
