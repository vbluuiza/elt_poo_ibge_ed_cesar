# Detalhamento do projeto — Pipeline ETL de mercado de trabalho e preços (IBGE)

| Identificação | |
|---|---|
| **Disciplina** | Engenharia de Dados e Big Data |
| **Curso** | Análise e Desenvolvimento de Sistemas (ADS) — CESAR School |
| **Integrante** | Maria Luiza Vieira Belo (4º Período Regular) |
| **Repositório** | <https://github.com/vbluuiza/elt_poo_ibge_ed_cesar> |
| **Produto de dados** | Observatório do mercado de trabalho e dos preços (dashboard em Streamlit) + servidor MCP |
| **Data deste documento** | 27 de novembro de 2026 |

---

## 1. Resumo executivo

Este projeto é um pipeline de dados completo, do dado público bruto até um produto que
qualquer pessoa consegue usar. Ele extrai da **API de agregados do IBGE (SIDRA)** três
séries — os indicadores de **mercado de trabalho** da PNAD Contínua (agregado 4093), o
**rendimento médio real** da mesma pesquisa (agregado 5436) e o **IPCA** (agregado
1737) —, guarda as respostas cruas em um banco NoSQL na nuvem (**MongoDB Atlas**, camada
bronze), transforma esse dado com **Apache Spark**, grava o resultado em um banco
relacional na nuvem (**NeonDB/PostgreSQL**, camada prata) e, a partir das três tabelas,
calcula em SQL uma **camada ouro** com as análises próprias do projeto.

Três produtos leem **do banco, nunca da API**: um **dashboard em Streamlit**, um
**servidor MCP** que responde perguntas em português sobre as tabelas, e as próprias
tabelas, consultáveis por SQL.

Tudo em Python com orientação a objetos, orquestrado pelo **Apache Airflow** e com as
credenciais fora do código.

| Em números | |
|---|---|
| Fontes | 3 agregados do IBGE, de 2 pesquisas e 2 periodicidades (trimestral e mensal) |
| Variáveis extraídas | 10 (5 de mercado de trabalho, 2 de rendimento, 3 do IPCA) |
| Recortes por sexo | 3 (Total, Homens, Mulheres), exceto no IPCA, que não tem classificação |
| Localidades | 33 (Brasil + 5 Grandes Regiões + 27 UFs); o IPCA só existe para o Brasil |
| Período | 2012-T1 a 2026-T2 (58 trimestres) e 2012-01 a 2026-10 (178 meses) no IPCA |
| Registros na camada prata | **39.144** por carga: 28.710 em `pnadc` (5.325 nulos, por não divulgação do IBGE), 9.900 em `rendimento` e 534 em `ipca` |
| Registros na camada ouro | **6.600**: 4.950 em `poder_de_compra` e 1.650 em `gap_genero` |
| Cargas guardadas na camada bronze | 18 cargas / 73 documentos: 14 em `PNADC` (mais 1 documento anterior ao campo `data_extracao`), 2 em `RENDIMENTO` e 2 em `IPCA` — histórico preservado |
| Linhas de verificação | contagem bronze × prata a cada execução, **por fonte**; o pipeline falha se divergir |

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

**A revisão de novembro.** Até esta versão, o projeto trabalhava apenas com a série de
desemprego da PNAD Contínua — a mesma usada nos exemplos da disciplina. Na devolutiva, o
professor apontou exatamente isso e pediu que o projeto tivesse **outro tipo de
análise**. A resposta foi acrescentar duas fontes e uma camada:

- **rendimento médio real** (agregado 5436), que tem a mesma periodicidade, as mesmas
  localidades e a mesma classificação de sexo do agregado 4093 — ou seja, cruza com o
  que já existia sem nenhuma conversão de chave;
- **IPCA** (agregado 1737), de **outra pesquisa**, **mensal** e sem classificação, que é
  o que permite falar de preços;
- uma **camada ouro** que junta as três e responde duas perguntas que nenhuma tabela do
  IBGE responde sozinha: *quanto do salário a inflação comeu* e *qual é a diferença de
  renda entre homens e mulheres em cada UF* (seção 8).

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

**Agregado 5436:** *Rendimento médio mensal real das pessoas de 14 anos ou mais de idade
ocupadas na semana de referência com rendimento de trabalho, por sexo.*

| Variável | Código | Unidade |
|---|---|---|
| Rendimento médio real, habitual, em **todos os trabalhos** | 5933 | Reais |
| Rendimento médio real, habitual, no **trabalho principal** | 5932 | Reais |

**Agregado 1737 (IPCA):** *Série histórica com número-índice, variação mensal e variações
acumuladas* — do **Índice Nacional de Preços ao Consumidor Amplo**, outra pesquisa do
IBGE.

| Variável | Código | Unidade |
|---|---|---|
| Número-índice (base: dezembro de 1993 = 100) | 2266 | Número-índice |
| Variação mensal | 63 | % |
| Variação acumulada em 12 meses | 2265 | % |

**Classificação 2 (Sexo):** `6794` Total, `4` Homens, `5` Mulheres — pedida à API como
`classificacao=2[all]` nos agregados 4093 e 5436. O agregado 1737 **não tem
classificação**, e por isso a consulta a ele é feita sem esse parâmetro: mandá-lo faria a
API recusar.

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

O formato é o mesmo para os três agregados — o que muda é o conteúdo: no IPCA,
`classificacoes` vem vazia e as chaves de `serie` são meses (`"202610"`) em vez de
trimestres (`"202602"`). É por isso que o mesmo código de transformação dá conta das três
fontes, com uma única bifurcação: a frequência.

**As três fontes no registro `FONTES`** (`src/config.py`):

| Fonte | Agregado | Pesquisa | Frequência | Coleção (bronze) | Tabela (prata) |
|---|---|---|---|---|---|
| `pnadc` | 4093 | PNAD Contínua | trimestral | `IBGE.PNADC` | `pnadc` |
| `rendimento` | 5436 | PNAD Contínua | trimestral | `IBGE.RENDIMENTO` | `rendimento` |
| `ipca` | 1737 | IPCA | mensal | `IBGE.IPCA` | `ipca` |

---

## 4. Arquitetura da solução

```
 API do IBGE        MongoDB Atlas      Transformação       NeonDB (prata)     NeonDB (ouro)    Produtos
 3 agregados        (bronze)           (Spark)
 ──────────────     ──────────────     ──────────────      ───────────────    ──────────────   ────────────
 4093 trabalho ──►  JSON bruto de  ──► explode das    ──►  pnadc        ──┐
 5436 renda         cada carga,        listas e mapas      rendimento     ├─► poder_de_compra ──► dashboard
 1737 IPCA          marcada com        aninhados;          ipca         ──┘   gap_genero          Streamlit
 (2 pesquisas,      data_extracao      ausentes → nulo     upsert por PK      (SQL sobre     ──► servidor MCP
  2 frequências)    (nada é apagado)   regiões, datas      1 tabela/fonte      a prata)           (IA + SQL)
                                                                                             ──► SQL direto
        └──────────────── orquestrado pela DAG ibge_pnadc_etl no Airflow (@monthly) ────────────────┘
```

**Por que duas camadas e dois tipos de banco**

- a **bronze** no MongoDB guarda o JSON como ele é: aninhado, com chaves variáveis e sem
  esquema fixo. É o tipo de dado em que um banco de documentos é melhor que um
  relacional, e é o que permite reprocessar uma carga antiga sem chamar a API de novo;
- a **prata** no NeonDB tem esquema, tipos, chave primária e nulos — o que torna o dado
  consultável por SQL, por BI e pelo dashboard, com garantia de não duplicar. Cada fonte
  tem a sua tabela, com o esquema que a periodicidade dela pede;
- a **ouro**, também no NeonDB, é o dado já cruzado e pronto para análise: ela junta as
  três tabelas da prata e calcula o que nenhuma delas tem sozinha. Diferente da prata,
  não vem da API — é derivada — e por isso é **reconstruída inteira** a cada execução.

**Tecnologias**

| Camada | Tecnologia |
|---|---|
| Linguagem | Python 3.12 (POO), `uv` para dependências |
| Extração | `requests` |
| Camada bronze | MongoDB Atlas (`pymongo`) |
| Transformação | **Apache Spark 4.3 (PySpark)**, com pandas como engine alternativo |
| Camada prata | NeonDB — PostgreSQL gerenciado (`SQLAlchemy` + `psycopg2`) |
| Camada ouro | SQL puro no próprio NeonDB (CTEs, `FILTER`, `TRUNCATE` + `INSERT ... SELECT` em uma transação) |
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
│   ├── config.py                 # .env lido uma vez + registro FONTES + get_transformer()
│   ├── extract.py                # Extract: API do IBGE e leitura da bronze
│   ├── transform.py              # Transformer: transformação em pandas
│   ├── transform_spark.py        # SparkTransformer: transformação em Spark (padrão)
│   └── load.py                   # Loader: Mongo (bronze), Neon (prata + ouro), SQLite, JSON
├── dags/ibge_etl_dag.py          # DAG ibge_pnadc_etl (3 fontes × 6 tasks + camada ouro)
├── dashboard/app.py              # produto: Observatório do mercado de trabalho e preços
├── mcp_server/
│   ├── banco.py                  # BancoNeon (somente leitura) e BancoComLimite
│   ├── assistente.py             # AssistenteGPT: pergunta → SQL → resposta
│   ├── servidor.py               # ferramentas MCP (FastMCP)
│   └── cliente_teste.py          # cliente em memória, para testar no terminal
├── tests/
│   ├── test_transform_engines.py # Spark × pandas: mesmo resultado
│   ├── fixtures/pnadc_bruto.json # dado bruto real da PNADC, para os testes
│   ├── fixtures/ipca_bruto.json  # dado bruto real do IPCA (série mensal)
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
| `rendimento(variaveis, niveis, periodo_inicio, periodo_fim)` | Atalho para o agregado 5436 (rendimento médio real), com a mesma classificação de sexo. |
| `ipca(variaveis, periodo_inicio, periodo_fim)` | Atalho para o agregado 1737: só Brasil (`N1`), período mensal e **sem** o parâmetro `classificacao`. |
| `por_fonte(fonte)` | Recebe uma `Fonte` do registro `FONTES` (ou o nome dela) e chama o atalho certo. É o que permite ao `main.py` e à DAG tratarem as três fontes no mesmo laço. |
| `extract_collection_from_mongo(db_name, collection_name)` | Lê do Atlas **somente a carga mais recente** (maior `data_extracao`), que é o que a transformação consome. |
| `close()` | Encerra a conexão com o MongoDB. |

Os conjuntos fechados de opções da fonte são **dicionários de classe**, usados para
validar o que chega e para dar mensagens de erro úteis:
`VARIAVEIS_PNADC` (34 variáveis do agregado 4093), `VARIAVEIS_RENDIMENTO` (8 do 5436),
`VARIAVEIS_IPCA` (6 do 1737), `UFS` (os 27 códigos do IBGE) e `NIVEIS_TERRITORIAIS`
(N1, N2, N3). Pedir uma variável que não existe no agregado falha na hora, com a lista
dos códigos inválidos, em vez de devolver JSON vazio.

Este desenho é o que atendeu ao desafio de **15/08**: uma única solução parametrizável,
em vez de um script por série. Trocar de indicador, de recorte de sexo ou de localidade é
mudar argumento, não código — e foi ele que permitiu acrescentar duas fontes inteiras, em
novembro, sem reescrever a extração: o `agregado` genérico já servia, e os dois atalhos
novos são dez linhas cada.

### 6.2 `Transformer` (`src/transform.py`) e `SparkTransformer` (`src/transform_spark.py`)

Responsáveis por transformar o JSON bruto em um DataFrame pronto para carga. Os dois têm
o mesmo contrato público — `transform_pnadc`, `transform_rendimento`, `transform_ipca` e
`transformar(fonte, data)`, todos devolvendo um `DataFrame` — e `SparkTransformer`
**herda** de `Transformer` (detalhes na seção 7).

Os quatro métodos públicos são atalhos para um método interno, `_transformar(data,
frequencia)`, que é onde mora a travessia do JSON. A diferença entre as fontes cabe em
duas colunas:

| Frequência | Fontes | Colunas de período | Classificação |
|---|---|---|---|
| trimestral | `pnadc`, `rendimento` | `ano`, `tri`, `periodo` = 1º dia do trimestre | `sexo` |
| mensal | `ipca` | `ano`, `mes`, `periodo` = 1º dia do mês | nenhuma (sem coluna `sexo`) |

Regras de negócio aplicadas:

- **uma linha por variável × categoria × localidade × período**, percorrendo *todas* as
  listas da resposta, sem índices fixos;
- **símbolos de dado ausente do SIDRA viram nulo**, não zero (seção 11.2);
- **Grande Região** derivada do primeiro dígito do código IBGE da UF (26 → Nordeste);
- **período** convertido de `"202602"` para a data do primeiro dia do trimestre
  (`2026-04-01`) ou de `"202610"` para o primeiro dia do mês (`2026-10-01`), com `ano` e
  `tri`/`mes` em colunas próprias;
- **unidade vazia** (a API devolve `""` para a variável 12466) gravada como nulo;
- **validação de contagem**: o número de linhas geradas é comparado com
  `contar_registros_brutos(data)`, e a transformação falha se divergir.

### 6.3 `Loader` (`src/load.py`)

Responsável por **persistir**.

| Método | Destino | Comportamento |
|---|---|---|
| `load_mongo(data, db, collection)` | MongoDB Atlas (bronze) | **Acrescenta** os documentos da carga, todos com a mesma `data_extracao` (UTC), e cria índice nesse campo. Nada é apagado. Devolve a `data_extracao` usada. |
| `load_neon(df, tabela)` | NeonDB (prata) | Cria a tabela com chave primária se não existir, sobe o DataFrame para uma tabela de *staging* e faz `INSERT ... ON CONFLICT (chave) DO UPDATE`, tudo em **uma transação**. Carga **idempotente**. O argumento `tabela` é um `TabelaPrata`, então o mesmo método carrega as três tabelas, cada uma com o seu esquema. |
| `load_ouro()` | NeonDB (ouro) | Recalcula `poder_de_compra` e `gap_genero` a partir das três tabelas da prata: cria se não existirem, `TRUNCATE` e `INSERT ... SELECT`, tudo em **uma transação**. Devolve a contagem de cada tabela. |
| `count_neon(data_extracao, tabela)` | NeonDB | Conta as linhas de uma tabela, opcionalmente só as de uma carga — usado na validação final. |
| `load_sqlite(df)` | SQLite local | Mantido da primeira entrega (atividade de 22/08); desativado no `main.py`. |
| `load_json(path, data)` | Arquivo local | Salva o bruto em disco, criando as pastas. |

Um pequeno objeto de valor, `TabelaPrata` (`dataclass` congelada), descreve cada tabela
da prata: nome, dicionário de colunas → tipo SQL e colunas da chave primária. É dele que
o `load_neon` monta o `CREATE TABLE`, o `INSERT` e o `ON CONFLICT`, sem SQL escrito
na mão para cada fonte.

### 6.4 `config.py` — configuração central

`src/config.py` chama `load_dotenv` **uma única vez**, com caminho absoluto para o `.env`
da raiz (funciona de qualquer pasta), e expõe constantes: `MONGODB_URI`, `NEON_URI`,
`GPT`, `MODELO`, `TRANSFORM_ENGINE`, `SPARK_UI`, `MONGO_DB`, os nomes das tabelas e as
listas de variáveis de cada fonte. Nenhum outro arquivo do projeto chama `os.getenv`:
`extract.py`, `load.py`, `main.py`, a DAG, o dashboard e o servidor MCP importam daqui.

**O registro `FONTES`.** O módulo também define a `dataclass` `Fonte` — nome, descrição,
agregado, variáveis, coleção da bronze, tabela da prata, frequência, níveis territoriais,
classificação e início do período — e um dicionário `FONTES` com as três fontes do
projeto. O Extract decide qual chamada fazer a partir dela, o Transform decide o esquema,
o `load.py` monta as tabelas da prata e a DAG cria as tasks em um laço sobre ela.
**Acrescentar uma quarta fonte é escrever um `Fonte` novo**, não mexer em cinco arquivos.

Três funções completam o módulo:

- `require(nome, valor)` — falha com mensagem clara se uma variável obrigatória não
  estiver no `.env`, em vez de estourar um erro de conexão confuso;
- `get_fonte(nome)` — devolve a fonte registrada, com erro claro se o nome não existir;
- `get_transformer()` — devolve o transformador do engine configurado, com import tardio
  do PySpark (quem usa pandas não paga o custo de carregá-lo).

O `.env` está no `.gitignore` e nunca foi para o repositório.

---

## 7. Transformação com Apache Spark

### 7.1 Desenho: herança em vez de duplicação

```
Transformer  (src/transform.py, pandas)
   │  VALORES_AUSENTES, VALOR_ZERO_ABSOLUTO, REGIOES, contar_registros_brutos
   │  COLUNAS_TRIMESTRAL, COLUNAS_MENSAL
   │  transform_pnadc() / transform_rendimento() / transform_ipca() / transformar()
   │        └── todos chamam _transformar(data, frequencia)  ← laços em Python
   ▼
SparkTransformer  (src/transform_spark.py, PySpark)
      herda tudo acima; sobrescreve só _transformar()  ← DataFrames Spark
```

`SparkTransformer` herda de `Transformer` as regras que **não dependem do motor de
cálculo**: os símbolos de dado ausente do SIDRA, o mapa de Grandes Regiões, as colunas de
cada frequência e a contagem de registros brutos usada na validação. Assim, uma correção
de regra de negócio vale para os dois engines, e só a execução muda.

O ponto de extensão é o método interno `_transformar`. Como os quatro métodos públicos
chamam ele, sobrescrever **só esse método** fez as três fontes — inclusive as duas
acrescentadas depois — passarem a rodar em Spark sem uma linha a mais no
`SparkTransformer`. É o tipo de economia que a herança bem colocada dá. Como o contrato público é idêntico, `Extract`,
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

No IPCA, que não tem classificação, os dois passos do meio simplesmente não entram no
plano de execução — e não por acaso: um `explode` de lista vazia **descarta a linha**,
então usá-los ali apagaria a série inteira em silêncio. O método recebe essa decisão
pronta (`"sexo" in colunas`), em vez de tentar adivinhar pelo conteúdo do documento.

**Transformações colunares.**

| Coluna | Expressão Spark |
|---|---|
| `valor` | `when(... isin(VALORES_AUSENTES), null).when(... == "-", 0.0).otherwise(cast("double"))` |
| `regiao` | `create_map(REGIOES)[substring(localidade_id, 1, 1)]`, só para o nível N3; o próprio nome para N2; nulo para o Brasil |
| `periodo` | `make_date(ano, (tri - 1) * 3 + 1, 1)` na série trimestral; `make_date(ano, mes, 1)` na mensal |
| `ano`, `tri`/`mes` | `substr` do período bruto (`"202602"` → 2026 e 2), com `cast("int")` |
| `unidade` | `when(length(trim(unidade)) == 0, null)` |

No fim, `toPandas()` entrega o resultado para `Loader.load_neon` — o Load não muda — e a
mesma validação de contagem do engine pandas é aplicada.

### 7.3 Prova de equivalência

`tests/test_transform_engines.py` roda os dois engines sobre o mesmo dado e compara os
DataFrames linha por linha (`pandas.testing.assert_frame_equal`), em três casos:

1. **dado real** da PNADC, salvo em `tests/fixtures/pnadc_bruto.json`;
2. **caso ampliado**, construído no teste para cobrir o que o arquivo real não tem: os 3
   recortes de sexo, os 3 níveis territoriais, os quatro símbolos de ausente, o zero
   absoluto `-`, a unidade vazia e o campo `data_extracao` da bronze;
3. **dado real do IPCA**, em `tests/fixtures/ipca_bruto.json` — a série mensal, sem
   classificação, que exercita o outro caminho do `_transformar`.

Os demais testes conferem invariantes: cada símbolo de ausente do bruto virou exatamente
um nulo, cada `-` virou exatamente um zero, a chave primária não repete, a Grande Região
foi preenchida corretamente por nível, a tabela do IPCA sai com `mes` e **sem** `sexo`
(com o período sempre no dia 1), e `transformar` escolhe o esquema pela `Fonte` — com o
rendimento saindo **idêntico** ao esquema da PNADC, que é o que permite cruzá-los na
camada ouro.

```
$ uv run pytest tests/test_transform_engines.py -q
.........                                                 [100%]
9 passed
```

O mesmo conjunto roda dentro do container do Airflow (`astro dev pytest` → *All tests
passed!*, 15 testes com os de integridade da DAG), o que também prova que o Spark
funciona na imagem do Airflow.

### 7.4 Avaliação honesta do ganho

| Engine | Tempo da transformação de 28.710 linhas (fonte `pnadc`) |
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

## 8. Camada ouro: as análises do projeto

Esta seção é a resposta à devolutiva do professor. Até novembro, o projeto trabalhava a
mesma série de desemprego dos exemplos da aula; o que faltava era **análise própria**. A
camada ouro é onde ela está: duas tabelas calculadas em SQL (`Loader.load_ouro`,
`src/load.py`) a partir das três tabelas da prata, dentro de uma única transação.

As duas respondem perguntas que **nenhuma tabela do IBGE responde sozinha**, porque
dependem de cruzar duas pesquisas diferentes.

### 8.1 `poder_de_compra` — o que a inflação comeu do salário

Um registro por **trimestre × localidade × sexo** (4.950 linhas), juntando:

| Coluna | De onde vem |
|---|---|
| `renda_real` | `rendimento`, variável 5933 |
| `renda_corrente` | calculada: `renda_real × IPCA do trimestre ÷ IPCA do trimestre-base` |
| `ipca_indice` | `ipca`, variável 2266 — média do número-índice dos 3 meses do trimestre |
| `ipca_12m` | `ipca`, variável 2265 — acumulado em 12 meses no último mês do trimestre |
| `taxa_desocupacao` | `pnadc`, variável 4099 |
| `taxa_informalidade` | `pnadc`, variável 12466 |

Dois cuidados no SQL:

- o IPCA é **mensal** e o resto é **trimestral**. O índice do trimestre é a média dos
  três meses, e um `HAVING COUNT(indice) = 3` descarta o trimestre em curso, que ainda
  não tem os três meses divulgados — sem isso, o último trimestre entraria com um índice
  calculado pela metade;
- o IPCA e os indicadores entram por `LEFT JOIN`, não `INNER`: se o IBGE atrasar uma
  divulgação, a linha de renda continua lá, com a coluna que falta em nulo. O pipeline
  não apaga dado bom por causa de dado que ainda não chegou.

**A coluna que só existe por causa do cruzamento.** O IBGE publica o rendimento "real",
isto é, já deflacionado a preços do **fim da série** — o que é ótimo para comparar
trimestres, mas esconde quanto a pessoa de fato recebia na época. Multiplicando a série
real pela razão entre o IPCA do trimestre e o IPCA do trimestre-base, ela volta a preços
**correntes**:

```sql
r.renda_real * t.ipca_indice / (SELECT ipca_indice FROM base_precos)
```

onde `base_precos` é o índice do **último trimestre com renda divulgada** — o trimestre a
cujos preços a série real está expressa.

| Brasil, pessoas ocupadas | 2012-T1 | 2026-T2 |
|---|---|---|
| Renda a preços de hoje (série real do IBGE) | R$ 3.179 | R$ 3.753 |
| Renda a preços da época (`renda_corrente`) | R$ 1.431 | R$ 3.753 |
| IPCA acumulado no período | — | **+122,1%** |

O salário médio nominal mais que dobrou em 14 anos; o ganho **real** foi de 18%. As duas
colunas coincidem no trimestre-base, como tem de ser — e coincidem mesmo: no 2026-T2, as
duas marcam R$ 3.753.

**Conferência contra o dado publicado.** O IBGE publica o rendimento **nominal** anual no
agregado 4660. Comparando com a média anual da `renda_corrente` que o pipeline calcula
para o Brasil:

| Ano | `renda_corrente` (calculada aqui) | Nominal publicado (agregado 4660) | Diferença |
|---|---|---|---|
| 2023 | R$ 2.949 | R$ 2.965 | −0,5% |
| 2024 | R$ 3.212 | R$ 3.209 | +0,1% |
| 2025 | R$ 3.510 | R$ 3.555 | −1,3% |

A reconstrução bate com o número oficial dentro de ~1%. A diferença que sobra é
esperada: a média de quatro trimestres não é idêntica à média anual que o IBGE calcula
com os pesos da amostra.

### 8.2 `gap_genero` — a diferença de renda entre homens e mulheres

Derivada da tabela anterior, um registro por **trimestre × localidade** (1.650 linhas),
com a renda média dos homens, a das mulheres, a diferença em reais e em percentual, e as
taxas de desocupação e informalidade dos dois. O pivô é feito com `FILTER`:

```sql
MAX(renda_real) FILTER (WHERE sexo = 'Homens')   AS renda_homens,
MAX(renda_real) FILTER (WHERE sexo = 'Mulheres') AS renda_mulheres,
...
(renda_homens - renda_mulheres) / renda_homens * 100 AS gap_percentual
```

| Brasil | 2012 | 2019 | 2026 |
|---|---|---|---|
| Gap de renda (% da renda dos homens) | 26,3% | 21,5% | **20,2%** |
| Gap em reais | R$ 943 | R$ 793 | R$ 838 |

O gap caiu 6 pontos percentuais em 14 anos, mas **em reais quase não mudou** — é o tipo
de leitura que só aparece quando as duas medidas estão lado a lado.

A variação entre estados é grande. No trimestre mais recente, vai de **27,3% em Goiás** a
**−2,3% no Amapá**, o único estado em que a renda média das mulheres ficou acima da dos
homens. Na média de toda a série: Mato Grosso (28,3%), Goiás (28,0%) e São Paulo (27,6%)
no topo; Amapá (3,9%), Acre (7,2%) e Amazonas (11,3%) na outra ponta.

Em Pernambuco, no 2026-T2: homens R$ 2.911, mulheres R$ 2.586, gap de R$ 325 (11,2%) —
enquanto a desocupação das mulheres (10,4%) é bem maior que a dos homens (6,8%).

### 8.3 Desocupação × inflação

Com as duas pesquisas na mesma tabela, dá para olhar a relação entre desemprego e
inflação — a *curva de Phillips*. No Brasil, de 2012-T1 a 2026-T2, a correlação entre a
taxa de desocupação e o IPCA acumulado em 12 meses é **−0,17**: negativa, na direção que
a teoria sugere, mas **fraca**. O gráfico de dispersão da aba 🛒 do dashboard mostra uma
nuvem, não uma curva.

Relatar isso é parte do trabalho. Seria fácil escolher um recorte de anos em que a
relação aparecesse bonita; o projeto mostra a série inteira e diz que o dado não sustenta
uma conclusão forte.

### 8.4 Por que a ouro é reconstruída, e não atualizada

A prata usa *upsert*, porque cada carga traz um pedaço do dado e o histórico importa. A
ouro não: ela é uma **função** das três tabelas da prata. Se a renda de 2015 for revisada
pelo IBGE, todas as linhas derivadas dela mudam — inclusive as que dependem do
trimestre-base, que é o **último** da série e se move a cada divulgação.

Por isso `load_ouro` faz `TRUNCATE` + `INSERT ... SELECT` dentro de **uma transação**:
recalcular inteiro é mais simples e mais correto do que tentar descobrir quais linhas
mudaram, e a transação garante que ninguém leia a tabela vazia no meio do caminho. O
resultado é igualmente idempotente — rodar duas vezes seguidas deixa exatamente as mesmas
4.950 e 1.650 linhas.

---

## 9. Modelo de dados

### 9.1 Camada prata

Tabela `pnadc` no NeonDB (a tabela `rendimento` tem **exatamente as mesmas colunas e a
mesma chave** — foi isso que permitiu cruzá-las na camada ouro sem conversão nenhuma):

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

A tabela `ipca` é a exceção, porque a fonte é outra: mensal e sem classificação.

| Coluna | Tipo | Descrição |
|---|---|---|
| `periodo` | `DATE NOT NULL` | Primeiro dia do mês (2026-10-01 = outubro de 2026) |
| `ano`, `mes` | `INTEGER NOT NULL` | Ano e mês |
| `variavel_id`, `variavel`, `unidade` | `INTEGER`, `TEXT`, `TEXT` | Variável do IPCA (2266, 63 ou 2265) |
| `nivel`, `localidade_id`, `localidade` | `TEXT`, `INTEGER`, `TEXT` | Sempre Brasil — o agregado 1737 só tem N1 |
| `valor` | `DOUBLE PRECISION` | Número-índice ou variação percentual |
| `data_extracao` | `TIMESTAMPTZ NOT NULL` | Carga da bronze de onde a linha veio |

**Chave primária:** `(variavel_id, nivel, localidade_id, periodo)` — sem `sexo`, que não
existe nesta fonte.

### 9.2 Camada ouro

**`poder_de_compra`** — chave `(nivel, localidade_id, sexo, periodo)`:

| Coluna | Tipo | Descrição |
|---|---|---|
| `periodo`, `ano`, `tri` | `DATE`, `INTEGER`, `INTEGER` | Trimestre |
| `nivel`, `localidade_id`, `localidade`, `regiao` | `TEXT`, `INTEGER`, `TEXT`, `TEXT` | Localidade |
| `sexo` | `TEXT NOT NULL` | Total, Homens ou Mulheres |
| `renda_real` | `DOUBLE PRECISION` | Rendimento médio real (R$), a preços do fim da série |
| `renda_corrente` | `DOUBLE PRECISION` | O mesmo rendimento a preços correntes do trimestre |
| `ipca_indice` | `DOUBLE PRECISION` | Número-índice médio do trimestre |
| `ipca_12m` | `DOUBLE PRECISION` | IPCA acumulado em 12 meses no fim do trimestre |
| `taxa_desocupacao`, `taxa_informalidade` | `DOUBLE PRECISION` | Da tabela `pnadc` |
| `atualizado_em` | `TIMESTAMPTZ NOT NULL` | Quando a camada ouro foi recalculada (`DEFAULT now()`) |

**`gap_genero`** — chave `(nivel, localidade_id, periodo)`: as mesmas colunas de
identificação, mais `renda_homens`, `renda_mulheres`, `gap_reais`, `gap_percentual`,
`desocupacao_homens`, `desocupacao_mulheres`, `informalidade_homens` e
`informalidade_mulheres`.

Uma observação de honestidade sobre completude: `taxa_informalidade` é nula em 1.485 das
4.950 linhas de `poder_de_compra`. Não é erro do pipeline — a variável 12466 do IBGE só
começa em 2015-T4, e os trimestres anteriores simplesmente não têm esse indicador.

---

## 10. Orquestração com Airflow

A DAG `ibge_pnadc_etl` (`dags/ibge_etl_dag.py`) transforma cada etapa do `main.py` em uma
task, chamando os mesmos métodos das mesmas classes. As tasks são **genéricas e recebem o
nome da fonte**: um laço sobre o registro `FONTES` as instancia uma vez por agregado, com
`.override(task_id=...)` dando nome próprio a cada uma no grafo. São três ramos paralelos
de seis tasks, que se encontram na task final da camada ouro — 19 tasks ao todo.

```
extrair_api_pnadc      ─► … ─► validar_neon_pnadc      ──┐
extrair_api_rendimento ─► … ─► validar_neon_rendimento ──┼─► construir_ouro
extrair_api_ipca       ─► … ─► validar_neon_ipca       ──┘
```

| Task (por fonte) | O que faz |
|---|---|
| `extrair_api_<fonte>` | `Extract.por_fonte` — busca a série na API do IBGE |
| `carregar_mongo_<fonte>` | `Loader.load_mongo` — acrescenta o bruto à coleção da fonte, com `data_extracao` |
| `extrair_mongo_<fonte>` | `Extract.extract_collection_from_mongo` — lê a carga mais recente |
| `transformar_<fonte>` | `get_transformer().transformar` — Spark por padrão |
| `carregar_neon_<fonte>` | `Loader.load_neon` — upsert na tabela da prata correspondente |
| `validar_neon_<fonte>` | `Loader.count_neon` — confere prata × bronze e **falha** se divergir |
| `construir_ouro` | `Loader.load_ouro` — recalcula `poder_de_compra` e `gap_genero` |

Acrescentar uma fonte nova **não cria código novo na DAG**: ela passa a aparecer no grafo
porque entrou no registro `FONTES`.

Configuração: `schedule="@monthly"` (a PNADC é trimestral; mensal garante pegar a
divulgação sem atraso), `catchup=False`, 2 *retries* por task com 1 minuto de intervalo.
Os dados passam entre tasks por **XCom**, serializados em JSON.

A ordem é garantida pelas dependências: `extrair_mongo_<fonte>` só roda depois de
`carregar_mongo_<fonte>`, porque ler a carga mais recente só faz sentido depois de
gravá-la. Se uma task falha, as seguintes ficam `upstream_failed` e a UI mostra
exatamente em que etapa e em que fonte o fluxo parou.

A `construir_ouro` depende das **três** validações (`chain(validacoes, construir_ouro())`).
Isso não é detalhe de desenho: a camada ouro cruza as três tabelas, e recalculá-la com
uma fonte faltando produziria análise com buraco em vez de erro. Se uma fonte falhar, a
ouro simplesmente não roda, e a versão anterior dela continua no banco.

`tests/dags/test_dag_integrity.py` verifica exatamente essas três coisas: que cada fonte
de `FONTES` tem as seis tasks, que dentro de cada fonte uma depende da anterior, e que a
`construir_ouro` depende da validação de todas.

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

## 11. Qualidade de dados e validações

### 11.1 Nada se perde entre o bruto e o destino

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

A validação roda **por fonte**. Resultado da última execução:

| Fonte | Bronze | Prata |
|---|---|---|
| `pnadc` | 28.710 | 28.710 |
| `rendimento` | 9.900 | 9.900 |
| `ipca` | 534 | 534 |

### 11.2 Dado ausente é nulo, não zero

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

### 11.3 Cargas idempotentes

- **bronze**: cada execução acrescenta documentos com a sua própria `data_extracao`
  (mesmo instante UTC para toda a carga, com índice nesse campo) e **não apaga nada**; a
  transformação lê só a maior `data_extracao`, então reprocessar não mistura cargas;
- **prata**: `load_neon` faz `INSERT ... ON CONFLICT (chave) DO UPDATE` a partir de uma
  tabela de *staging*, em uma única transação. O `SELECT DISTINCT ON (chave)` do staging
  protege contra duplicatas dentro da própria carga.

- **ouro**: não usa upsert, e sim `TRUNCATE` + `INSERT ... SELECT` em uma transação
  (seção 8.4). Também é idempotente: recalcular a partir das mesmas tabelas da prata dá
  exatamente o mesmo resultado.

Verificado na prática: nesta revisão o pipeline completo foi executado duas vezes, uma
com Spark e outra com pandas. As três tabelas da prata continuaram com 28.710, 9.900 e
534 linhas, e as da ouro com 4.950 e 1.650 — enquanto a bronze ganhou uma carga nova em
cada coleção a cada execução, como deve ser.

---

## 12. Produto de dados: Observatório do mercado de trabalho e dos preços

`dashboard/app.py`, em Streamlit, lê a tabela `pnadc` e as duas tabelas da camada ouro no
NeonDB com a conexão de `src/config.py` (cache de 10 minutos) e **nunca consulta a API do
IBGE**. Se a camada ouro ainda não tiver sido gerada, as duas abas novas mostram um aviso
explicando como gerá-la, em vez de quebrar.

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
| 💰 Renda e gap de gênero | **(camada ouro)** Renda média de homens e mulheres, o gap em R$ e em %, quanto ele mudou desde 2012, a série de renda por sexo e o ranking do gap nas 27 UFs |
| 🛒 Inflação e poder de compra | **(camada ouro)** A mesma renda a preços de hoje e a preços da época, o ganho real contra a inflação acumulada, e a dispersão desocupação × IPCA em 12 meses |
| 🛠️ Caminho do dado | O fluxo API → bronze → prata → produto com números ao vivo: cargas e documentos no Mongo, data da última extração, registros e nulos no Neon, amostra da tabela |

> Os quatro prints abaixo são das abas que já existiam antes da revisão de novembro; as
> duas abas novas ainda não têm print no repositório.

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

E, nas abas da camada ouro, leituras que exigem as duas pesquisas juntas: em Pernambuco,
o rendimento médio é de **R$ 2.778** a preços de hoje, mas era de **R$ 1.135** em reais
de 2012 — um ganho **real** de 10,2% contra uma inflação acumulada de 122,1% no período.
E os homens ganham **R$ 325 a mais** (11,2%) que as mulheres, que por sua vez têm
desocupação de 10,4% contra 6,8% deles.

---

## 13. Segundo produto: servidor MCP sobre o banco

`mcp_server/` expõe o NeonDB do projeto para um app de IA (Claude Desktop, VS Code,
Cursor) via **MCP**, com FastMCP.

Um efeito colateral bem-vindo do desenho: como o servidor descobre o esquema pelo
catálogo do PostgreSQL (`listar_tabelas` e `esquema_completo`), as quatro tabelas novas —
`rendimento`, `ipca`, `poder_de_compra` e `gap_genero` — passaram a estar disponíveis
para o modelo **sem nenhuma mudança no código dele**.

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

**Exercícios da aula 10:** (1) `contar_linhas(tabela)` → 28.710 em `pnadc`, 4.950 em
`poder_de_compra`, 1.650 em `gap_genero`;
(2) modelo lido do `.env` (`MODELO`, padrão `gpt-6-luna`), agora via `src/config.py`;
(3) `BancoComLimite(BancoNeon)`, com `super()` no construtor e em `consultar` — no
servidor, trocar a classe foi suficiente (polimorfismo).

---

## 14. Como executar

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

# 3. pipeline completo: as 3 fontes + a camada ouro (transformação em Spark)
uv run main.py          # ~1 minuto

# 4. testes: os dois engines produzem o mesmo resultado, nas duas frequências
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

## 15. Evidências da última execução (27/11/2026)

```
21:31:25 | INFO | [pnadc] PNAD Contínua: desocupação, ocupação e informalidade (agregado 4093)
21:31:25 | INFO | [pnadc] 1/5 extraindo da API do IBGE
21:31:28 | INFO | [pnadc] 2/5 gravando o bruto na bronze (MongoDB)
          5 documento(s) inseridos na coleção 'PNADC' (data_extracao=2026-11-28T00:31:28.814000+00:00)
21:31:29 | INFO | [pnadc] 3/5 recuperando a carga mais recente da bronze
21:31:30 | INFO | [pnadc] 4/5 transformando (engine: spark)
          Dados transformados com Spark 4.3.0: 28710 registros (5325 sem valor, gravados como nulo)
21:31:36 | INFO | [pnadc] 5/5 gravando na prata (tabela pnadc)
21:31:56 | INFO | [pnadc] OK: 28710 registros na bronze = 28710 na prata
21:31:56 | INFO | [rendimento] PNAD Contínua: rendimento médio mensal real, por sexo (agregado 5436)
          Dados transformados com Spark 4.3.0: 9900 registros (0 sem valor, gravados como nulo)
21:32:08 | INFO | [rendimento] OK: 9900 registros na bronze = 9900 na prata
21:32:08 | INFO | [ipca] IPCA: número-índice e variação de preços ao consumidor (agregado 1737)
          Dados transformados com Spark 4.3.0: 534 registros (0 sem valor, gravados como nulo)
21:32:15 | INFO | [ipca] OK: 534 registros na bronze = 534 na prata
21:32:15 | INFO | Camada ouro: recalculando as tabelas derivadas no NeonDB
          Camada ouro: 4950 linhas na tabela 'poder_de_compra' do NeonDB
          Camada ouro: 1650 linhas na tabela 'gap_genero' do NeonDB
21:32:20 | INFO | Pipeline concluído: pnadc=28710, rendimento=9900, ipca=534 na prata |
                  poder_de_compra=4950, gap_genero=1650 na ouro
```

(O horário do log é local; a `data_extracao` é gravada em UTC, por isso aparece como
28/11 00:31.)

| Verificação | Resultado |
|---|---|
| `pytest tests/test_transform_engines.py` | **9 passed** (Spark ≡ pandas nas duas frequências) |
| `astro dev parse` | ✔ No errors detected in your Dags |
| `astro dev pytest` | ✔ All tests passed — **15 testes** no container, incluindo os de integridade da DAG |
| `main.py` com `TRANSFORM_ENGINE=spark` | 28.710 / 9.900 / 534 na prata; 4.950 / 1.650 na ouro |
| `main.py` com `TRANSFORM_ENGINE=pandas` | exatamente os mesmos números |
| Rodar duas vezes seguidas | as cinco tabelas continuam com as mesmas contagens (idempotente); a bronze ganha uma carga por coleção |
| Camada ouro: trimestre-base | `renda_real` = `renda_corrente` = R$ 3.753 em 2026-T2 (Brasil, Total), como esperado |
| Camada ouro: conferência externa | `renda_corrente` média de 2024 = R$ 3.212 contra R$ 3.209 do nominal publicado pelo IBGE (agregado 4660) |
| Dashboard | abre lendo a carga de 28/11/2026 00:34 UTC; as duas abas novas da camada ouro renderizam com os mesmos números do SQL |
| Servidor MCP | `listar_tabelas` → `['gap_genero', 'ipca', 'pnadc', 'poder_de_compra', 'rendimento', 'teste_neon']`; `contar_linhas('poder_de_compra')` → 4.950; `DELETE` recusado (somente leitura) |

---

## 16. Atendimento às atividades da disciplina

| Data | O que foi pedido | Como está atendido |
|---|---|---|
| **15/08** | Adaptar o código da aula para extrair variáveis e categorias de sexo do agregado 4093, **sem um código por série**; repositório com o nome dos integrantes | `Extract.agregado` é genérico para qualquer agregado; `Extract.pnadc` recebe `variaveis`, `niveis`/`estado` e período, validando contra `VARIAVEIS_PNADC`, `NIVEIS_TERRITORIAIS` e `UFS`. As três variáveis do enunciado (4099, 4096, 12466) estão entre as cinco carregadas, e o sexo vem de `classificacao=2[all]` (Total, Homens, Mulheres). Integrante no README |
| **22/08** | Extract/Transform/Load no padrão da aula, com tipagem, dicionários de classe validados, valores fixos no `__init__`, docstrings, `load_mongo` e `load_sqlite` | As três classes em `src/`, com tipagem nos parâmetros, docstring em todo método público, dicionários de classe validados, URL base/agregado/período/caminhos no `__init__`, `requests.get` + `raise_for_status()`, `Loader.load_mongo` e `Loader.load_sqlite` (este mantido na classe) |
| **19/09** | Fluxo obrigatório **API → MongoDB Atlas → Transformação → NeonDB**, em Python com POO, usando os dois tipos de banco | `main.py` executa exatamente nessa ordem; a transformação **lê do Atlas** (`extract_collection_from_mongo`), não reaproveita o retorno da API; o resultado vai para a tabela `pnadc` do NeonDB |
| **17/10** | Orquestrar a pipeline (Prefect no enunciado; **Airflow** combinado com o professor): etapas como tasks, flow, ordem respeitada, acompanhamento das execuções | DAG `ibge_pnadc_etl` com 6 tasks, dependências explícitas, retries, `@monthly` e acompanhamento pela UI do Airflow (Grid, Graph, Logs) |
| **24/10** | `src/config.py` lido uma vez; conferir se tudo chega ao destino; eliminar índices fixos; ausentes como nulo; `data_extracao` na bronze lendo só a carga mais recente; dashboard Streamlit com filtro, gráfico e `st.metric` | Seções 6.4, 11.1, 11.2, 11.3 e 12. O dashboard tem 3 filtros, 4 abas de gráficos e 5 `st.metric` de indicadores (+ posição no ranking e métricas da aba "Caminho do dado") |
| **14/11 (MCP)** | Servidor MCP apontando para o banco do projeto; `contar_linhas`; modelo no `.env`; classe `BancoComLimite` por herança | Seção 13 — os três exercícios implementados e testados |
| **14/11 (Desafio)** | Produto baseado nos dados, lendo **do banco** e não da API; quanto mais completa a pipeline, melhor (bronze/prata, cargas idempotentes, **Spark**, orquestração, credenciais fora do código) | Dois produtos (dashboard e servidor MCP), ambos lendo só do banco; bronze no Mongo, prata e **ouro** no Neon; cargas idempotentes nas três camadas; **transformação em Spark** (seção 7); orquestração no Airflow; credenciais no `.env` centralizado |
| **Devolutiva do professor** | *"Lá está com a mesma série que foi usada nos exemplos da aula? PNADC - Desemprego. É importante que existam outro tipo de análise no seu projeto."* | Duas fontes novas (rendimento, agregado 5436, e IPCA, agregado 1737 — outra pesquisa, outra periodicidade) e uma **camada ouro** com as análises próprias do projeto: poder de compra e gap de renda entre homens e mulheres (seção 8), com duas abas novas no dashboard |

---

## 17. Decisões técnicas e por quê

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
| Rendimento pelo agregado **5436** | o 4660 (anual, com nominal) ou o 6390 (trimestre móvel, só Brasil) | é o único que tem a **mesma chave** da tabela que já existia: trimestral, por sexo, com Brasil, regiões e as 27 UFs. Cruzar com a PNADC fica sem conversão nenhuma |
| IPCA pelo agregado **1737** | o 7060, que tem regiões metropolitanas e grupos de produto | o 1737 cobre toda a série desde 2012 (o 7060 começa em 2020) e traz o número-índice, que é o que a reconstrução a preços correntes precisa. O 7060 fica como próximo passo, para olhar o custo de vida da RM do Recife |
| Camada ouro em **SQL**, no próprio banco | calcular em pandas/Spark e gravar | o cálculo é um join com agregação — o banco faz isso melhor, sem trafegar as três tabelas pela rede; e o SQL fica legível ao lado do modelo |
| Ouro **reconstruída** a cada execução | upsert, como na prata | ela é uma função das tabelas da prata, e o trimestre-base da deflação se move a cada divulgação: recalcular inteiro é mais simples e mais correto (seção 8.4) |
| Registro `FONTES` em vez de três caminhos de código | um módulo por fonte | as três fontes têm o mesmo formato de resposta; o que muda cabe em cinco campos de uma `dataclass`. Foi o que fez a DAG e o `main.py` não crescerem ao triplicar as fontes |
| `renda_corrente` calculada, e conferida contra o 4660 | publicar só a série real do IBGE | a série real esconde quanto a pessoa recebia na época; reconstruir mostra os dois lados — e a conferência contra o nominal publicado prova que a conta está certa |

---

## 18. Limitações conhecidas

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
- **O IPCA do agregado 1737 só existe para o Brasil.** Ou seja, a inflação usada no
  cálculo do poder de compra é nacional, aplicada igualmente a todas as UFs. Na prática,
  o custo de vida de Recife não é o do país inteiro. O agregado 7060 traz o IPCA por
  região metropolitana (inclusive a do Recife), mas só a partir de 2020 — usá-lo
  encurtaria a série de 2012 para 2020.
- **A relação entre desocupação e inflação é fraca nesta série** (correlação −0,17,
  seção 8.3). O gráfico está no dashboard como exploração, não como conclusão.
- **A `taxa_informalidade` é nula antes de 2015-T4** na camada ouro, porque a variável
  12466 do IBGE começa ali. É limitação da fonte, não do pipeline, mas quem consultar a
  tabela precisa saber.
- **A camada ouro cobre as análises escolhidas**, não um modelo dimensional completo.
  Não há tabela de fatos e dimensões, nem agregados anuais pré-calculados; o dashboard
  ainda agrega em memória o que não está nas duas tabelas.
- **O `data/ibge.db` versionado** é o SQLite da primeira entrega, em formato antigo (só o
  Total, só PE). Está mantido como registro histórico da atividade de 22/08.
- **A janela de período é fixa** (`201201`–`202602` em `src/config.py`). Quando o IBGE
  divulgar trimestres além disso, o fim precisa ser atualizado.

**Próximos passos naturais:** IPCA por região metropolitana (agregado 7060) para medir o
custo de vida do Recife em vez do nacional; agregados anuais por UF e sexo na camada
ouro; cálculo do período final a partir dos metadados do agregado, em vez de fixo no
config; publicação do dashboard (Streamlit Community Cloud); alerta no Airflow quando a
divulgação do IBGE não trouxer trimestre novo.

---

## 19. Checklist final

- [x] Python com orientação a objetos (`Extract`, `Transformer`, `SparkTransformer`, `Loader`, `BancoNeon`, `BancoComLimite`, `AssistenteGPT`)
- [x] Extração de API pública com `requests.get` + `raise_for_status()`, parâmetros tipados e conjuntos fechados validados por dicionários de classe
- [x] Valores fixos da fonte definidos no `__init__`, não soltos nos métodos
- [x] Docstring em todos os métodos públicos
- [x] Fluxo **API → MongoDB Atlas → Transformação → NeonDB**, com a transformação lendo do Atlas
- [x] Camada bronze (NoSQL) com histórico de cargas marcado por `data_extracao`
- [x] Camada prata (relacional em nuvem) com esquema, tipos, chave primária e nulos — uma tabela por fonte
- [x] **Três fontes, de duas pesquisas e duas periodicidades** (agregados 4093, 5436 e 1737), descritas em um único registro `FONTES`
- [x] **Camada ouro** com análise própria do projeto (`poder_de_compra` e `gap_genero`), calculada em SQL sobre a prata e conferida contra dado publicado pelo IBGE
- [x] **Transformação com Apache Spark** como engine padrão, com pandas por herança e teste de equivalência
- [x] Cargas idempotentes nas três camadas, verificadas rodando o pipeline completo mais de uma vez
- [x] Todas as séries chegam ao destino (sem índices fixos), com contagem bronze × prata a cada execução
- [x] Dados ausentes do IBGE gravados como nulo; `-` gravado como zero
- [x] Credenciais centralizadas fora do código (`.env` + `src/config.py`, sem `os.getenv` espalhado)
- [x] Orquestração e agendamento (DAG `ibge_pnadc_etl` no Airflow, `@monthly`, com retries e validação)
- [x] Testes automatizados, rodando local e dentro do container do Airflow
- [x] Produto de dados lendo **do banco**: dashboard Streamlit com 6 abas (filtros, gráficos, `st.metric`) e servidor MCP
- [x] Documentação: `README.md` e este detalhamento (`docs/DETALHAMENTO.md` / `.pdf`)

---

## 20. Referências

- IBGE — API de agregados (SIDRA), v3: <https://servicodados.ibge.gov.br/api/docs/agregados?versao=3>
- IBGE — Tabela 4093 (PNAD Contínua trimestral) e legenda de sinais: <https://sidra.ibge.gov.br/tabela/4093>
- IBGE — Tabela 5436 (rendimento médio real por sexo): <https://sidra.ibge.gov.br/tabela/5436>
- IBGE — Tabela 1737 (IPCA, série histórica): <https://sidra.ibge.gov.br/tabela/1737>
- IBGE — Tabela 4660 (rendimento real e nominal anual), usada para conferir a reconstrução: <https://sidra.ibge.gov.br/tabela/4660>
- Apache Spark — documentação do PySpark: <https://spark.apache.org/docs/latest/api/python/>
- Apache Airflow: <https://airflow.apache.org/> · Astro CLI: <https://www.astronomer.io/docs/astro/cli/overview>
- MongoDB Atlas: <https://www.mongodb.com/atlas> · NeonDB: <https://neon.tech/docs>
- Streamlit: <https://docs.streamlit.io/> · FastMCP: <https://gofastmcp.com/> · Model Context Protocol: <https://modelcontextprotocol.io/>
