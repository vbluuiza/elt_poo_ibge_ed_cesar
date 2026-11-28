"""
Observatório do mercado de trabalho e dos preços (IBGE).

Produto de dados do pipeline ETL: lê do NeonDB a tabela da PNAD Contínua
(camada prata) e as duas tabelas derivadas da camada ouro — `poder_de_compra`
(renda, inflação e desocupação no mesmo registro) e `gap_genero` —; na aba
"Caminho do dado", consulta também o MongoDB Atlas (camada bronze). Nada é
lido direto da API do IBGE. As conexões vêm de `src/config.py`. Execute a
partir da raiz do projeto:

    python -m streamlit run dashboard/app.py
"""

import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from sqlalchemy import create_engine

# Garante que `src` seja importável mesmo se o Streamlit for chamado de outra pasta
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config import (  # noqa: E402
    FONTES,
    MONGO_DB,
    MONGODB_URI,
    NEON_TABELA_GAP_GENERO,
    NEON_TABELA_PODER_COMPRA,
    NEON_TABLE,
    NEON_URI,
    require,
)

# variavel_id -> (nome curto, "maior é pior?")
INDICADORES = {
    4099: ("Taxa de desocupação", True),
    4092: ("Pessoas desocupadas", True),
    12466: ("Taxa de informalidade", True),
    4096: ("Taxa de participação", False),
    4097: ("Nível da ocupação", False),
}
ORDEM_SEXO = ["Total", "Homens", "Mulheres"]
CORES_SEXO = {"Total": "#4C5B7A", "Homens": "#2A9D8F", "Mulheres": "#E76F51"}
COR_DESTAQUE = "#E76F51"
COR_REGIAO = "#2A9D8F"
COR_BRASIL = "#4C5B7A"
COR_NEUTRA = "#B8C0CC"


# ------------------------------------------------------------------ dados
@st.cache_resource
def get_engine():
    """Cria (uma única vez) o engine SQLAlchemy do NeonDB."""
    return create_engine(require("NEON_URI", NEON_URI), pool_pre_ping=True)


@st.cache_data(ttl=600)
def carregar_dados() -> pd.DataFrame:
    """Lê a tabela final do pipeline (camada prata) no NeonDB."""
    df = pd.read_sql_table(NEON_TABLE, get_engine())
    df["periodo"] = pd.to_datetime(df["periodo"])
    df["trimestre"] = df["ano"].astype(str) + "-T" + df["tri"].astype(str)
    df["indicador"] = df["variavel_id"].map(lambda v: INDICADORES.get(v, (str(v),))[0])
    return df.sort_values(["variavel_id", "nivel", "localidade", "sexo", "periodo"])


@st.cache_data(ttl=600)
def carregar_ouro(tabela: str) -> pd.DataFrame:
    """
    Lê uma tabela da camada ouro. Devolve um DataFrame vazio se a tabela
    ainda não existir — o pipeline pode ter rodado só até a prata.

    Atributos:
        tabela: nome da tabela no NeonDB (`poder_de_compra` ou `gap_genero`)
    """
    try:
        df = pd.read_sql_table(tabela, get_engine())
    except Exception:  # noqa: BLE001
        return pd.DataFrame()
    df["periodo"] = pd.to_datetime(df["periodo"])
    df["trimestre"] = df["ano"].astype(str) + "-T" + df["tri"].astype(str)
    return df.sort_values("periodo")


@st.cache_data(ttl=600)
def resumo_bronze() -> dict:
    """
    Resume as cargas guardadas no MongoDB Atlas (camada bronze), somando as
    três coleções do pipeline: uma por fonte.
    """
    from pymongo import MongoClient

    client = MongoClient(require("MONGODB_URI", MONGODB_URI), serverSelectionTimeoutMS=8000)
    try:
        documentos = 0
        por_carga: list[dict] = []
        for fonte in FONTES.values():
            colecao = client[MONGO_DB][fonte.colecao]
            documentos += colecao.count_documents({})
            por_carga += [
                {
                    "colecao": fonte.colecao,
                    "data_extracao": c["_id"],
                    "documentos": c["documentos"],
                }
                for c in colecao.aggregate(
                    [
                        {"$match": {"data_extracao": {"$exists": True}}},
                        {"$group": {"_id": "$data_extracao", "documentos": {"$sum": 1}}},
                    ]
                )
            ]
        por_carga.sort(key=lambda c: c["data_extracao"], reverse=True)
        return {"documentos": documentos, "cargas": por_carga}
    finally:
        client.close()


# ------------------------------------------------------------- formatação
UNIDADE_CONTAGEM = "Mil pessoas"


def unidade_de(df: pd.DataFrame, variavel_id: int) -> str:
    """
    Unidade de medida de uma variável. Tudo que não é contagem (Mil pessoas)
    é taxa em %: a API do IBGE devolve a unidade vazia para a informalidade.
    """
    unidade = df.loc[df["variavel_id"] == variavel_id, "unidade"].dropna()
    if not unidade.empty and unidade.iloc[0] == UNIDADE_CONTAGEM:
        return UNIDADE_CONTAGEM
    return "%"


def fmt(valor: float | None, unidade: str) -> str:
    """Formata um valor no padrão brasileiro, conforme a unidade."""
    if valor is None or pd.isna(valor):
        return "—"
    if unidade == "%":
        return f"{valor:.1f}%".replace(".", ",")
    return f"{valor:,.0f} mil".replace(",", ".")


def fmt_reais(valor: float | None, sinal: bool = False) -> str:
    """
    Formata um valor em reais no padrão brasileiro.

    Atributos:
        valor: valor em reais
        sinal: inclui o sinal + nos positivos (para variações)
    """
    if valor is None or pd.isna(valor):
        return "—"
    texto = f"{valor:{'+' if sinal else ''},.0f}".replace(",", ".")
    return f"R$ {texto}"


def fmt_delta(valor: float, unidade: str) -> str:
    """Formata uma variação: pontos percentuais para taxas, mil pessoas para contagens."""
    if unidade == "%":
        return f"{valor:+.1f}".replace(".", ",") + " p.p."
    return f"{valor:+,.0f}".replace(",", ".") + " mil"


def eixo(variavel_id: int, unidade: str) -> str:
    """Rótulo do eixo de valores de um gráfico."""
    nome = INDICADORES[variavel_id][0]
    return f"{nome} (%)" if unidade == "%" else f"{nome} (mil pessoas)"


def sombrear_lacunas(fig: go.Figure, serie: pd.DataFrame) -> None:
    """Destaca no gráfico o intervalo de trimestres sem dado divulgado."""
    lacunas = serie.loc[serie["valor"].isna(), "periodo"]
    if lacunas.empty:
        return
    fig.add_vrect(
        x0=lacunas.min(), x1=lacunas.max(), fillcolor="gray", opacity=0.12,
        line_width=0, annotation_text="sem dado divulgado", annotation_position="top left",
    )


# -------------------------------------------------------------------- app
st.set_page_config(
    page_title="Mercado de trabalho e preços · IBGE", page_icon="📊", layout="wide"
)

try:
    df = carregar_dados()
except Exception as erro:  # noqa: BLE001
    st.error(f"Não foi possível ler a tabela '{NEON_TABLE}' do NeonDB: {erro}")
    st.stop()

localidades = (
    df[["nivel", "localidade", "regiao"]].drop_duplicates()
    .assign(ordem=lambda d: d["nivel"].map({"Brasil": 0, "Grande Região": 1}).fillna(2))
    .sort_values(["ordem", "localidade"])
)

with st.sidebar:
    st.header("Filtros")
    nomes = localidades["localidade"].tolist()
    local = st.selectbox(
        "Localidade", nomes, index=nomes.index("Pernambuco") if "Pernambuco" in nomes else 0
    )
    sexo = st.radio("Sexo", [s for s in ORDEM_SEXO if s in df["sexo"].unique()], horizontal=True)
    ano_min, ano_max = int(df["ano"].min()), int(df["ano"].max())
    anos = st.slider("Período (anos)", ano_min, ano_max, (ano_min, ano_max))
    st.caption(
        "Fontes: IBGE — PNAD Contínua, desocupação e ocupação (agregado 4093), "
        "rendimento médio real (5436) e IPCA (1737). Dados lidos do NeonDB, "
        "carregados pelo pipeline ETL."
    )

info_local = localidades.set_index("localidade").loc[local]
regiao_local = info_local["regiao"] if info_local["nivel"] == "Unidade da Federação" else None
no_periodo = df[df["ano"].between(*anos)]

st.title(f"Mercado de trabalho · {local}")
st.caption(
    f"PNAD Contínua trimestral, pessoas de 14 anos ou mais · sexo: {sexo} · "
    f"{anos[0]}–{anos[1]} · dados extraídos em "
    f"{df['data_extracao'].max():%d/%m/%Y %H:%M} (UTC)"
)

# ------------------------------------------------------------ indicadores
cols = st.columns(len(INDICADORES))
for col, (vid, (nome, maior_e_pior)) in zip(cols, INDICADORES.items()):
    unidade = unidade_de(df, vid)
    serie = no_periodo[
        (no_periodo["variavel_id"] == vid)
        & (no_periodo["localidade"] == local)
        & (no_periodo["sexo"] == sexo)
    ].dropna(subset=["valor"])
    if serie.empty:
        col.metric(nome, "—")
        continue
    ultimo = serie.iloc[-1]
    delta = None
    if len(serie) >= 2:
        delta = fmt_delta(ultimo["valor"] - serie.iloc[-2]["valor"], unidade)
    col.metric(
        f"{nome} ({ultimo['trimestre']})",
        fmt(ultimo["valor"], unidade),
        delta=delta,
        delta_color="inverse" if maior_e_pior else "normal",
        help="Variação em relação ao trimestre anterior.",
    )

(
    aba_evolucao,
    aba_ranking,
    aba_sexo,
    aba_renda,
    aba_precos,
    aba_caminho,
) = st.tabs(
    [
        "📈 Evolução",
        "🏆 Ranking das UFs",
        "⚖️ Homens × Mulheres",
        "💰 Renda e gap de gênero",
        "🛒 Inflação e poder de compra",
        "🛠️ Caminho do dado",
    ]
)

# --------------------------------------------------------------- evolução
with aba_evolucao:
    vid = st.selectbox(
        "Indicador", list(INDICADORES), format_func=lambda v: INDICADORES[v][0], key="ind_evolucao"
    )
    unidade = unidade_de(df, vid)

    comparar = [local]
    if regiao_local:
        comparar.append(regiao_local)
    if local != "Brasil" and unidade == "%":  # contagens de tamanhos diferentes não se comparam
        comparar.append("Brasil")

    serie = no_periodo[
        (no_periodo["variavel_id"] == vid)
        & (no_periodo["sexo"] == sexo)
        & (no_periodo["localidade"].isin(comparar))
    ]
    cores = {local: COR_DESTAQUE, regiao_local: COR_REGIAO, "Brasil": COR_BRASIL}
    fig = px.line(
        serie, x="periodo", y="valor", color="localidade", markers=True,
        category_orders={"localidade": comparar}, color_discrete_map=cores,
        custom_data=["trimestre"],
        labels={"periodo": "", "valor": eixo(vid, unidade), "localidade": ""},
    )
    fig.update_traces(
        connectgaps=False,
        hovertemplate="%{customdata[0]}: %{y:.1f}<extra>%{fullData.name}</extra>",
    )
    fig.update_layout(hovermode="x unified", legend_title_text="", margin=dict(t=10, b=10))
    sombrear_lacunas(fig, serie[serie["localidade"] == local])
    st.plotly_chart(fig, width="stretch")

    if len(comparar) > 1:
        ult = serie.dropna(subset=["valor"])
        ult = ult[ult["periodo"] == ult["periodo"].max()].set_index("localidade")["valor"]
        textos = [
            f"**{outro}**: {fmt(ult.get(outro), unidade)} "
            f"({fmt_delta(ult[local] - ult[outro], unidade)} para {local})"
            for outro in comparar[1:]
            if local in ult and outro in ult
        ]
        if textos:
            st.markdown(f"No trimestre mais recente, {local} tem {fmt(ult.get(local), unidade)}. " + " · ".join(textos))
    st.caption(
        "Trimestres com '...' no IBGE (dado não divulgado) são gravados como nulo e aparecem "
        "como lacuna, nunca como zero."
    )

# ---------------------------------------------------------------- ranking
with aba_ranking:
    c1, c2 = st.columns([2, 1])
    vid_r = c1.selectbox(
        "Indicador", list(INDICADORES), format_func=lambda v: INDICADORES[v][0], key="ind_ranking"
    )
    unidade_r = unidade_de(df, vid_r)
    ufs = no_periodo[
        (no_periodo["variavel_id"] == vid_r)
        & (no_periodo["sexo"] == sexo)
        & (no_periodo["nivel"] == "Unidade da Federação")
    ].dropna(subset=["valor"])

    if ufs.empty:
        st.info("Sem dados de UFs para esse indicador no período escolhido.")
    else:
        trimestres = ufs.sort_values("periodo", ascending=False)["trimestre"].unique().tolist()
        tri_r = c2.selectbox("Trimestre", trimestres, key="tri_ranking")
        ranking = ufs[ufs["trimestre"] == tri_r].sort_values("valor", ascending=True)

        maior_e_pior = INDICADORES[vid_r][1]
        ordem_pos = ranking.sort_values("valor", ascending=not maior_e_pior)["localidade"].tolist()
        if local in ordem_pos:
            pos = ordem_pos.index(local) + 1
            st.metric(
                f"Posição de {local} entre as 27 UFs",
                f"{pos}º",
                help=f"1º = {'maior' if maior_e_pior else 'menor'} valor, ou seja, a pior situação no indicador.",
            )

        cor_barra = ranking["localidade"].map(
            lambda n: COR_DESTAQUE if n == local
            else (COR_REGIAO if n in localidades.loc[localidades["regiao"] == regiao_local, "localidade"].values else COR_NEUTRA)
        )
        fig_r = go.Figure(
            go.Bar(
                x=ranking["valor"], y=ranking["localidade"], orientation="h",
                marker_color=cor_barra,
                text=[fmt(v, unidade_r) for v in ranking["valor"]], textposition="outside",
                hovertemplate="%{y}: %{x:.1f}<extra></extra>",
            )
        )
        if unidade_r == "%":
            br = no_periodo[
                (no_periodo["variavel_id"] == vid_r) & (no_periodo["sexo"] == sexo)
                & (no_periodo["localidade"] == "Brasil") & (no_periodo["trimestre"] == tri_r)
            ]["valor"]
            if not br.empty and pd.notna(br.iloc[0]):
                fig_r.add_vline(
                    x=br.iloc[0], line_dash="dash", line_color=COR_BRASIL,
                    annotation_text=f"Brasil {fmt(br.iloc[0], unidade_r)}", annotation_position="top",
                )
        fig_r.update_layout(
            height=720, margin=dict(t=30, b=10), xaxis_title=eixo(vid_r, unidade_r), yaxis_title="",
        )
        st.plotly_chart(fig_r, width="stretch")
        if regiao_local:
            st.caption(f"Em destaque: {local}; em verde, as demais UFs da região {regiao_local}.")

# ---------------------------------------------------------- homens × mulheres
with aba_sexo:
    vid_s = st.selectbox(
        "Indicador", list(INDICADORES), format_func=lambda v: INDICADORES[v][0], key="ind_sexo"
    )
    unidade_s = unidade_de(df, vid_s)
    por_sexo = no_periodo[
        (no_periodo["variavel_id"] == vid_s)
        & (no_periodo["localidade"] == local)
        & (no_periodo["sexo"].isin(["Homens", "Mulheres"]))
    ]
    larga = por_sexo.pivot(index="periodo", columns="sexo", values="valor").dropna()
    if not larga.empty:
        dif = larga["Mulheres"] - larga["Homens"]
        m1, m2 = st.columns(2)
        m1.metric(
            "Diferença Mulheres − Homens (mais recente)",
            fmt_delta(dif.iloc[-1], unidade_s),
            delta=fmt_delta(dif.iloc[-1] - dif.iloc[0], unidade_s) + f" desde {larga.index[0]:%Y}",
            delta_color="off",
        )
        m2.metric("Diferença média no período", fmt_delta(dif.mean(), unidade_s))

    fig_s = px.line(
        por_sexo, x="periodo", y="valor", color="sexo", markers=True,
        color_discrete_map=CORES_SEXO, custom_data=["trimestre"],
        labels={"periodo": "", "valor": eixo(vid_s, unidade_s), "sexo": ""},
    )
    fig_s.update_traces(
        connectgaps=False,
        hovertemplate="%{customdata[0]}: %{y:.1f}<extra>%{fullData.name}</extra>",
    )
    fig_s.update_layout(hovermode="x unified", legend_title_text="", margin=dict(t=10, b=10))
    sombrear_lacunas(fig_s, por_sexo[por_sexo["sexo"] == "Homens"])
    st.plotly_chart(fig_s, width="stretch")

# --------------------------------------------------- renda e gap de gênero
ouro = carregar_ouro(NEON_TABELA_PODER_COMPRA)
gap = carregar_ouro(NEON_TABELA_GAP_GENERO)
AVISO_OURO = (
    "A camada ouro ainda não foi gerada. Rode o pipeline (`python main.py`) ou a "
    "task `construir_ouro` da DAG para criar as tabelas `poder_de_compra` e `gap_genero`."
)

with aba_renda:
    if ouro.empty or gap.empty:
        st.info(AVISO_OURO)
    else:
        renda_local = ouro[(ouro["localidade"] == local) & ouro["ano"].between(*anos)]
        gap_local = (
            gap[(gap["localidade"] == local) & gap["ano"].between(*anos)]
            .dropna(subset=["gap_reais"])
        )

        if not gap_local.empty:
            ultimo_gap = gap_local.iloc[-1]
            primeiro_gap = gap_local.iloc[0]
            c1, c2, c3 = st.columns(3)
            c1.metric(
                f"Renda média dos homens ({ultimo_gap['trimestre']})",
                fmt_reais(ultimo_gap["renda_homens"]),
            )
            c2.metric(
                f"Renda média das mulheres ({ultimo_gap['trimestre']})",
                fmt_reais(ultimo_gap["renda_mulheres"]),
                delta=fmt_reais(-ultimo_gap["gap_reais"], sinal=True) + " vs. homens",
                delta_color="off",
            )
            c3.metric(
                "Gap de gênero",
                f"{ultimo_gap['gap_percentual']:.1f}%".replace(".", ","),
                delta=f"{ultimo_gap['gap_percentual'] - primeiro_gap['gap_percentual']:+.1f} p.p."
                .replace(".", ",")
                + f" desde {primeiro_gap['trimestre']}",
                delta_color="inverse",
                help="Quanto a renda média das mulheres é menor que a dos homens, "
                "em percentual da renda deles.",
            )

        por_sexo = renda_local[renda_local["sexo"].isin(ORDEM_SEXO)]
        fig_renda = px.line(
            por_sexo, x="periodo", y="renda_real", color="sexo", markers=True,
            category_orders={"sexo": ORDEM_SEXO}, color_discrete_map=CORES_SEXO,
            custom_data=["trimestre"],
            labels={"periodo": "", "renda_real": "Rendimento médio real (R$)", "sexo": ""},
        )
        fig_renda.update_traces(
            connectgaps=False,
            hovertemplate="%{customdata[0]}: R$ %{y:,.0f}<extra>%{fullData.name}</extra>",
        )
        fig_renda.update_layout(hovermode="x unified", legend_title_text="", margin=dict(t=10, b=10))
        st.plotly_chart(fig_renda, width="stretch")
        st.caption(
            "Rendimento médio mensal real, habitualmente recebido em todos os trabalhos "
            "(agregado 5436, variável 5933), a preços do último trimestre da série."
        )

        ufs_gap = gap[
            (gap["nivel"] == "Unidade da Federação") & gap["ano"].between(*anos)
        ].dropna(subset=["gap_percentual"])
        if not ufs_gap.empty:
            tri_gap = ufs_gap.sort_values("periodo").iloc[-1]["trimestre"]
            ranking_gap = ufs_gap[ufs_gap["trimestre"] == tri_gap].sort_values("gap_percentual")
            st.markdown(f"**Gap de gênero nas UFs · {tri_gap}**")
            cor = ranking_gap["localidade"].map(
                lambda n: COR_DESTAQUE if n == local else COR_NEUTRA
            )
            fig_gap = go.Figure(
                go.Bar(
                    x=ranking_gap["gap_percentual"], y=ranking_gap["localidade"],
                    orientation="h", marker_color=cor,
                    text=[f"{v:.1f}%".replace(".", ",") for v in ranking_gap["gap_percentual"]],
                    textposition="outside",
                    hovertemplate="%{y}: %{x:.1f}%<extra></extra>",
                )
            )
            fig_gap.update_layout(
                height=720, margin=dict(t=30, b=10),
                xaxis_title="Quanto a renda das mulheres é menor que a dos homens (%)",
                yaxis_title="",
            )
            st.plotly_chart(fig_gap, width="stretch")
            st.caption(
                "Valores negativos significam o contrário: naquela UF, a renda média "
                "das mulheres ficou acima da dos homens no trimestre."
            )

# -------------------------------------------------- inflação e poder de compra
with aba_precos:
    if ouro.empty:
        st.info(AVISO_OURO)
    else:
        serie_ouro = ouro[
            (ouro["localidade"] == local)
            & (ouro["sexo"] == sexo)
            & ouro["ano"].between(*anos)
        ].dropna(subset=["renda_real"])

        if not serie_ouro.empty:
            ult = serie_ouro.iloc[-1]
            pri = serie_ouro.iloc[0]
            ganho_real = ult["renda_real"] / pri["renda_real"] - 1
            inflacao = (
                ult["ipca_indice"] / pri["ipca_indice"] - 1
                if pd.notna(ult["ipca_indice"]) and pd.notna(pri["ipca_indice"])
                else None
            )
            c1, c2, c3, c4 = st.columns(4)
            c1.metric(
                f"Renda a preços de hoje ({ult['trimestre']})",
                fmt_reais(ult["renda_real"]),
                help="Série real do IBGE, a preços do último trimestre divulgado.",
            )
            c2.metric(
                f"Renda a preços da época ({pri['trimestre']})",
                fmt_reais(pri["renda_corrente"]),
                help="O que a pessoa recebia em reais correntes daquele trimestre: a "
                "série real multiplicada pela razão entre o IPCA do trimestre e o do "
                "trimestre-base. É o cruzamento das duas pesquisas.",
            )
            c3.metric(
                f"Ganho real desde {pri['trimestre']}",
                f"{ganho_real * 100:+.1f}%".replace(".", ","),
                help="Variação da renda já descontada a inflação (as duas pontas "
                "estão a preços do mesmo trimestre).",
            )
            if inflacao is not None:
                c4.metric(
                    "IPCA acumulado no mesmo período",
                    f"{inflacao * 100:+.1f}%".replace(".", ","),
                )

        fig_pc = go.Figure()
        for coluna, nome, cor in (
            ("renda_real", "A preços de hoje (série real do IBGE)", COR_BRASIL),
            ("renda_corrente", "A preços da época (reconstruído com o IPCA)", COR_DESTAQUE),
        ):
            fig_pc.add_trace(
                go.Scatter(
                    x=serie_ouro["periodo"], y=serie_ouro[coluna], name=nome,
                    mode="lines+markers", line=dict(color=cor),
                    hovertemplate="R$ %{y:,.0f}<extra>" + nome + "</extra>",
                )
            )
        fig_pc.update_layout(
            hovermode="x unified", margin=dict(t=10, b=10),
            yaxis_title="Rendimento médio mensal (R$)",
            legend=dict(orientation="h", y=-0.15),
        )
        st.plotly_chart(fig_pc, width="stretch")
        st.caption(
            "A distância entre as duas linhas é a inflação acumulada: a linha de baixo "
            "mostra o salário em reais daquele trimestre, a de cima o mesmo salário "
            "medido em reais de hoje. As duas se encontram no trimestre-base."
        )

        phillips = ouro[
            (ouro["localidade"] == local)
            & (ouro["sexo"] == "Total")
            & ouro["ano"].between(*anos)
        ].dropna(subset=["taxa_desocupacao", "ipca_12m"])
        if not phillips.empty:
            st.markdown("**Desocupação × inflação, trimestre a trimestre**")
            fig_ph = px.scatter(
                phillips, x="taxa_desocupacao", y="ipca_12m", color="ano",
                custom_data=["trimestre"], color_continuous_scale="Teal",
                labels={
                    "taxa_desocupacao": "Taxa de desocupação (%)",
                    "ipca_12m": "IPCA acumulado em 12 meses (%)",
                    "ano": "Ano",
                },
            )
            fig_ph.update_traces(
                marker=dict(size=11),
                hovertemplate="%{customdata[0]}: desocupação %{x:.1f}% · IPCA %{y:.1f}%<extra></extra>",
            )
            fig_ph.update_layout(margin=dict(t=10, b=10))
            st.plotly_chart(fig_ph, width="stretch")
            st.caption(
                "Cada ponto é um trimestre. O IPCA é nacional (o agregado 1737 só "
                "publica o índice para o Brasil), então a inflação é a mesma para todas "
                "as localidades; o que muda de uma para outra é a desocupação."
            )

# --------------------------------------------------------- caminho do dado
with aba_caminho:
    st.markdown(
        """
```
 API do IBGE (SIDRA)        MongoDB Atlas (bronze)      NeonDB (prata)        NeonDB (ouro)      Dashboard
 4093 mercado de trabalho   JSON bruto de cada carga    pnadc                 poder_de_compra    este app
 5436 rendimento real  ──►  + data_extracao        ──►  rendimento       ──►  gap_genero    ──►  (lê só
 1737 IPCA (mensal)         (histórico, nada apaga)     ipca                  (SQL cruzando       do banco)
                            transform lê só a última    upsert por chave      as três)
        └──────────────────── orquestrado pela DAG ibge_pnadc_etl no Airflow (@monthly) ────────────────────┘
```
"""
    )

    b1, b2, b3, b4 = st.columns(4)
    try:
        bronze = resumo_bronze()
        b1.metric(
            "Cargas na bronze (MongoDB)",
            len(bronze["cargas"]),
            help="Somando as três coleções: PNADC, RENDIMENTO e IPCA.",
        )
        b2.metric("Documentos brutos guardados", bronze["documentos"])
        if bronze["cargas"]:
            ultima = bronze["cargas"][0]["data_extracao"]
            b3.metric("Última extração (UTC)", f"{ultima:%d/%m/%Y %H:%M}")
    except Exception as erro:  # noqa: BLE001
        bronze = None
        b1.warning(f"MongoDB indisponível: {erro}")
    b4.metric(
        "Registros na prata · tabela pnadc",
        f"{len(df):,}".replace(",", "."),
        help="Cada linha = indicador × sexo × localidade × trimestre. As tabelas "
        "rendimento e ipca são carregadas pelo mesmo pipeline.",
    )
    if not ouro.empty:
        o1, o2 = st.columns(2)
        o1.metric(
            "Camada ouro · poder_de_compra",
            f"{len(ouro):,}".replace(",", "."),
            help="Renda, inflação e indicadores da PNADC no mesmo registro.",
        )
        o2.metric(
            "Camada ouro · gap_genero",
            f"{len(gap):,}".replace(",", "."),
            help="Diferença de renda entre homens e mulheres, por trimestre e localidade.",
        )

    p1, p2, p3 = st.columns(3)
    p1.metric("Valores nulos (dado não divulgado)", f"{df['valor'].isna().sum():,}".replace(",", "."))
    p2.metric("Localidades", df[["nivel", "localidade"]].drop_duplicates().shape[0])
    p3.metric("Trimestres", df["periodo"].nunique(), help=f"{df['trimestre'].min()} a {df['trimestre'].max()}")

    if bronze and bronze["cargas"]:
        with st.expander("Histórico de cargas na bronze"):
            st.dataframe(pd.DataFrame(bronze["cargas"]), width="stretch", hide_index=True)

    st.markdown("**Amostra da tabela `pnadc` no NeonDB** (localidade e sexo filtrados)")
    st.dataframe(
        df[(df["localidade"] == local) & (df["sexo"] == sexo)]
        .sort_values("periodo", ascending=False)
        [["trimestre", "indicador", "valor", "unidade", "localidade", "nivel", "sexo", "data_extracao"]]
        .head(50),
        width="stretch",
        hide_index=True,
    )
