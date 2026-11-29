"""
Garante que os dois engines de transformação (pandas e Spark) produzem
exatamente o mesmo DataFrame a partir do mesmo dado bruto da API do IBGE, nas
duas frequências do projeto: a trimestral da PNAD Contínua (com classificação
de sexo) e a mensal do IPCA (do Brasil, sem classificação nenhuma, e da Região
Metropolitana do Recife, que tem classificação de produto mas sai no mesmo
esquema mensal, sem coluna de categoria).

É esse teste que permite trocar `TRANSFORM_ENGINE` entre `spark` e `pandas`
sem mudar o conteúdo das tabelas no NeonDB.

Rodar: `uv run pytest tests/test_transform_engines.py -v`
"""

import copy
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

ROOT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT_DIR))

from src.config import FONTES  # noqa: E402
from src.transform import Transformer  # noqa: E402
from src.transform_spark import SparkTransformer  # noqa: E402

CHAVE = ["variavel_id", "sexo", "nivel", "localidade_id", "periodo"]


@pytest.fixture(scope="module")
def spark_transformer():
    """Cria um `SparkTransformer` para o módulo e encerra a sessão no fim."""
    transformer = SparkTransformer(app_name="teste-engines")
    yield transformer
    transformer.stop()


@pytest.fixture(scope="module")
def bruto_api() -> list[dict]:
    """
    Dado bruto real da API do IBGE (cópia de `data/raw/pnadc.json`), guardado
    dentro de `tests/` para o teste também rodar no container do Airflow, que
    só monta `dags/`, `include/`, `plugins/` e `tests/`.
    """
    with (Path(__file__).parent / "fixtures" / "pnadc_bruto.json").open(encoding="utf-8") as f:
        return json.load(f)


@pytest.fixture(scope="module")
def bruto_completo(bruto_api: list[dict]) -> list[dict]:
    """
    Versão ampliada do dado bruto, para o teste cobrir também o que o arquivo
    salvo não tem: as três categorias de sexo, os três níveis territoriais
    (Brasil, Grande Região e UF), os símbolos de dado ausente do SIDRA
    (`...`, `..`, `X`, vazio), o zero absoluto (`-`) e o `data_extracao` da
    camada bronze.
    """
    variavel = copy.deepcopy(bruto_api[0])
    serie_base = variavel["resultados"][0]["series"][0]
    periodos = sorted(serie_base["serie"])
    ausentes = {
        periodos[0]: "...",
        periodos[1]: "..",
        periodos[2]: "X",
        periodos[3]: "",
        periodos[4]: "-",
    }

    localidades = [
        {"id": "1", "nivel": {"id": "N1", "nome": "Brasil"}, "nome": "Brasil"},
        {"id": "1", "nivel": {"id": "N2", "nome": "Grande Região"}, "nome": "Norte"},
        {"id": "26", "nivel": {"id": "N3", "nome": "Unidade da Federação"}, "nome": "Pernambuco"},
        {"id": "43", "nivel": {"id": "N3", "nome": "Unidade da Federação"}, "nome": "Rio Grande do Sul"},
    ]

    resultados = []
    for codigo, sexo in {"6794": "Total", "4": "Homens", "5": "Mulheres"}.items():
        series = []
        for localidade in localidades:
            serie = dict(serie_base["serie"])
            serie.update(ausentes)
            series.append({"localidade": localidade, "serie": serie})
        resultados.append(
            {
                "classificacoes": [{"id": "2", "nome": "Sexo", "categoria": {codigo: sexo}}],
                "series": series,
            }
        )

    variavel["resultados"] = resultados
    variavel["data_extracao"] = datetime(2026, 11, 27, 12, 0, 0, tzinfo=timezone.utc)
    # a segunda variável mantém a unidade vazia, como a 12466 da API
    sem_unidade = copy.deepcopy(variavel)
    sem_unidade["id"] = "12466"
    sem_unidade["unidade"] = ""
    return [variavel, sem_unidade]


def normalizar(df: pd.DataFrame) -> pd.DataFrame:
    """Ordena linhas e colunas para os dois resultados serem comparáveis."""
    return (
        df.sort_values(CHAVE)
        .reset_index(drop=True)
        .reindex(columns=sorted(df.columns))
    )


@pytest.mark.parametrize("fixture", ["bruto_api", "bruto_completo"])
def test_engines_produzem_o_mesmo_dataframe(fixture, request, spark_transformer):
    """pandas e Spark devolvem as mesmas colunas, linhas e valores."""
    data = request.getfixturevalue(fixture)

    df_pandas = Transformer().transform_pnadc(data)
    df_spark = spark_transformer.transform_pnadc(data)

    assert list(df_spark.columns) == list(df_pandas.columns)
    assert len(df_spark) == len(df_pandas)
    pd.testing.assert_frame_equal(
        normalizar(df_pandas), normalizar(df_spark), check_dtype=False
    )


def contar_simbolos(data: list[dict], simbolos: set[str]) -> int:
    """Conta, no dado bruto, quantos valores são um dos símbolos informados."""
    return sum(
        1
        for variavel in data
        for resultado in variavel["resultados"]
        for serie in resultado["series"]
        for valor in serie["serie"].values()
        if valor.strip() in simbolos
    )


def test_spark_trata_ausentes_e_zero_absoluto(bruto_completo, spark_transformer):
    """`...`, `..`, `X` e vazio viram nulo; `-` vira zero (como no SIDRA)."""
    df = spark_transformer.transform_pnadc(bruto_completo)

    ausentes = contar_simbolos(bruto_completo, Transformer.VALORES_AUSENTES)
    zeros = contar_simbolos(bruto_completo, {Transformer.VALOR_ZERO_ABSOLUTO})

    # cada símbolo de ausente do bruto virou exatamente um nulo na tabela
    assert df["valor"].isna().sum() == ausentes
    # o zero absoluto é um zero de verdade, não um nulo
    assert (df["valor"] == 0).sum() == zeros
    assert ausentes > 0 and zeros > 0
    # a chave primária da tabela final não repete
    assert not df.duplicated(subset=CHAVE).any()


def test_spark_preenche_regiao_por_nivel(bruto_completo, spark_transformer):
    """Brasil fica sem região; a Grande Região é ela mesma; a UF vem do código IBGE."""
    df = spark_transformer.transform_pnadc(bruto_completo)
    regiao_de = df.drop_duplicates("localidade").set_index("localidade")["regiao"]

    assert pd.isna(regiao_de["Brasil"])
    assert regiao_de["Norte"] == "Norte"
    assert regiao_de["Pernambuco"] == "Nordeste"
    assert regiao_de["Rio Grande do Sul"] == "Sul"


# --------------------------------------------------------------- fonte mensal
@pytest.fixture(scope="module")
def bruto_ipca() -> list[dict]:
    """
    Dado bruto real do IPCA (agregado 1737, variáveis 2266 e 2265), a fonte
    mensal do projeto: período no formato AAAAMM e `classificacoes` vazia.
    """
    with (Path(__file__).parent / "fixtures" / "ipca_bruto.json").open(encoding="utf-8") as f:
        return json.load(f)


def test_engines_produzem_o_mesmo_dataframe_no_ipca(bruto_ipca, spark_transformer):
    """pandas e Spark também concordam na série mensal, que não tem classificação."""
    df_pandas = Transformer().transform_ipca(bruto_ipca)
    df_spark = spark_transformer.transform_ipca(bruto_ipca)

    chave = ["variavel_id", "nivel", "localidade_id", "periodo"]
    ordenar = lambda d: (  # noqa: E731
        d.sort_values(chave).reset_index(drop=True).reindex(columns=sorted(d.columns))
    )

    assert list(df_spark.columns) == list(df_pandas.columns)
    pd.testing.assert_frame_equal(
        ordenar(df_pandas), ordenar(df_spark), check_dtype=False
    )


@pytest.mark.parametrize("engine", ["pandas", "spark"])
def test_ipca_sai_no_esquema_mensal(engine, bruto_ipca, spark_transformer):
    """
    A tabela do IPCA tem `mes` em lugar de `tri`, não tem `sexo` (o agregado
    não tem classificação) e o período é o primeiro dia do mês.
    """
    transformer = spark_transformer if engine == "spark" else Transformer()
    df = transformer.transform_ipca(bruto_ipca)

    assert list(df.columns) == Transformer.COLUNAS_MENSAL
    assert "sexo" not in df.columns
    # uma linha por variável e mês, sem perder nenhum período
    assert len(df) == transformer.contar_registros_brutos(bruto_ipca)
    assert (df["periodo"].dt.day == 1).all()
    assert (df["periodo"].dt.month == df["mes"]).all()
    assert not df.duplicated(subset=["variavel_id", "localidade_id", "periodo"]).any()


@pytest.mark.parametrize("engine", ["pandas", "spark"])
def test_transformar_escolhe_o_esquema_pela_fonte(
    engine, bruto_ipca, bruto_completo, spark_transformer
):
    """
    `transformar` usa o registro `FONTES` para decidir o esquema: trimestral
    com sexo para a PNAD Contínua, mensal sem sexo para o IPCA.
    """
    transformer = spark_transformer if engine == "spark" else Transformer()

    mensal = transformer.transformar(FONTES["ipca"], bruto_ipca)
    assert list(mensal.columns) == Transformer.COLUNAS_MENSAL

    # o rendimento (agregado 5436) sai no mesmo esquema da PNADC — é isso que
    # permite cruzar renda com desocupação na camada ouro
    trimestral = transformer.transformar(FONTES["rendimento"], bruto_completo)
    assert list(trimestral.columns) == Transformer.COLUNAS_TRIMESTRAL
    pd.testing.assert_frame_equal(
        trimestral, transformer.transform_pnadc(bruto_completo), check_dtype=False
    )


# ------------------------------------------- fonte mensal com classificação
@pytest.fixture(scope="module")
def bruto_ipca_recife() -> list[dict]:
    """
    Dado bruto real do IPCA da RM do Recife (agregados 1419 e 7060), recortado
    na virada de 2019 para 2020. Tem duas particularidades que nenhuma outra
    fonte do projeto tem: a série vem emendada de dois agregados (quatro itens
    na lista, dois por trecho) e o agregado tem classificação (a árvore de
    produtos do IPCA), apesar de a tabela final ser a mensal, sem categoria.
    """
    with (Path(__file__).parent / "fixtures" / "ipca_recife_bruto.json").open(
        encoding="utf-8"
    ) as f:
        return json.load(f)


def test_engines_concordam_no_ipca_do_recife(bruto_ipca_recife, spark_transformer):
    """
    pandas e Spark também concordam na fonte emendada e com classificação.

    É o caso mais sutil dos dois engines: o `SparkTransformer` decide se
    explode a classificação pelas colunas da frequência, e esta é a única
    fonte em que ter classificação e sair no esquema mensal acontecem juntos.
    """
    df_pandas = Transformer().transform_ipca(bruto_ipca_recife)
    df_spark = spark_transformer.transform_ipca(bruto_ipca_recife)

    chave = ["variavel_id", "nivel", "localidade_id", "periodo"]
    ordenar = lambda d: (  # noqa: E731
        d.sort_values(chave).reset_index(drop=True).reindex(columns=sorted(d.columns))
    )

    assert list(df_spark.columns) == Transformer.COLUNAS_MENSAL
    pd.testing.assert_frame_equal(
        ordenar(df_pandas), ordenar(df_spark), check_dtype=False
    )


@pytest.mark.parametrize("engine", ["pandas", "spark"])
def test_ipca_do_recife_emenda_os_dois_agregados(
    engine, bruto_ipca_recife, spark_transformer
):
    """
    A emenda dos dois agregados não duplica mês nem perde a localidade: cada
    par (variável, mês) aparece uma vez só, e a localidade é a RM do Recife.
    """
    transformer = spark_transformer if engine == "spark" else Transformer()
    df = transformer.transform_ipca(bruto_ipca_recife)

    chave = ["variavel_id", "nivel", "localidade_id", "periodo"]
    assert not df.duplicated(subset=chave).any()
    assert set(df["localidade_id"]) == {2601}
    # os dois trechos estão na mesma tabela: 2019 vem do 1419 e 2020, do 7060
    assert {2019, 2020} <= set(df["ano"])
    # a classificação de produto não virou coluna: o esquema é o mensal
    assert "sexo" not in df.columns
