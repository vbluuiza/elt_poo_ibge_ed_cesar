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

# Paleta. Duas cores de identidade e três cinzas de contexto.
#
# O laranja é o mesmo da apresentação. Ele e o azul são as únicas cores que
# carregam significado: foram validadas para daltonismo (ΔE 30,9 em
# protanopia, bem acima do mínimo de 8). O laranja tem contraste 2,95:1
# contra o branco, pouco abaixo dos 3:1 exigidos — por isso todo gráfico
# traz o valor escrito na ponta da linha e uma tabela em "Ver tabela", que
# é o que torna a cor legível sem depender de enxergá-la bem.
#
# Os três cinzas não são cores: são contexto. Quem lidera o gráfico é a
# localidade escolhida; o resto é régua.
COR_ACENTO = "#ff6002"   # o assunto do painel
COR_AZUL = "#1F6FEB"     # a segunda série, quando há duas
COR_REGIAO = "#8E99AB"   # contexto próximo (a Grande Região)
COR_BRASIL = "#5C6880"   # contexto distante (o Brasil)
COR_NEUTRA = "#C4CBD6"   # as demais barras de um ranking
COR_TINTA = "#16233A"
COR_BOA = "#1C7C4A"      # variação no sentido desejado
COR_RUIM = "#A6361B"     # variação no sentido indesejado

CORES_SEXO = {"Total": COR_BRASIL, "Homens": COR_AZUL, "Mulheres": COR_ACENTO}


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
    coleções do pipeline: uma por fonte.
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


def rotular_pontas(fig: go.Figure, rotulos: list[tuple], unidade: str = "") -> None:
    """
    Escreve o nome e o valor de cada série na ponta direita da linha.

    É o que permite ler o gráfico sem depender só da cor — e o que torna o
    laranja do tema utilizável, já que ele fica pouco abaixo do contraste
    mínimo contra o fundo branco.

    Atributos:
        fig: figura a anotar
        rotulos: lista de (x, y, texto, cor) — um por série
        unidade: sufixo já embutido no texto; fica aqui só por simetria
    """
    for x, y, texto, cor in rotulos:
        if pd.isna(y):
            continue
        fig.add_annotation(
            x=x, y=y, text=f"<b>{texto}</b>", showarrow=False,
            xanchor="left", xshift=10, font=dict(size=13, color=cor),
        )
    # espaço à direita para os rótulos e legenda embaixo, para ela não
    # disputar esse espaço com eles
    fig.update_layout(
        margin=dict(t=10, b=10, l=80, r=170),
        legend=dict(orientation="h", yanchor="bottom", y=-0.22, x=0, title_text=""),
    )


def ver_tabela(dados: pd.DataFrame, rotulo: str = "Ver tabela") -> None:
    """
    Põe embaixo do gráfico a tabela com os mesmos números.

    Todo gráfico tem a sua: é a versão legível para quem não distingue as
    cores, e a que permite conferir um valor exato em vez de estimá-lo no
    eixo.

    Atributos:
        dados: as linhas que o gráfico desenhou
        rotulo: texto do expansor
    """
    with st.expander(rotulo):
        st.dataframe(dados, width="stretch", hide_index=True)


def faisca(serie: pd.Series, cor: str) -> go.Figure:
    """
    Minissérie sem eixo nem rótulo, para acompanhar o número que lidera.

    Atributos:
        serie: valores em ordem cronológica
        cor: cor da linha
    """
    fig = go.Figure(
        go.Scatter(y=list(serie), mode="lines", line=dict(color=cor, width=2), hoverinfo="skip")
    )
    fig.update_layout(
        height=64, margin=dict(t=4, b=4, l=0, r=0), showlegend=False,
        xaxis=dict(visible=False), yaxis=dict(visible=False),
        plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
    )
    return fig


CSS = """
<style>
  /* o número que lidera: um cartão, não mais uma métrica igual às outras */
  .hero { padding: 2px 2px 0; }
  .hero .rotulo { margin: 0; font-size: 13px; font-weight: 600; color: #6B7486; }
  .hero .num { margin: 2px 0 0; font-size: 58px; font-weight: 700; line-height: 1.05;
               letter-spacing: -1.5px; color: #16233A; }
  .hero .delta { margin: 2px 0 0; font-size: 15px; font-weight: 600; }
  /* a linha de filtros não precisa do espaço que o Streamlit reserva */
  div[data-testid="stHorizontalBlock"] div[data-testid="stRadio"] { margin-top: -6px; }
</style>
"""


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

st.markdown(CSS, unsafe_allow_html=True)

# O cabeçalho é escrito depois dos filtros (ele depende da localidade
# escolhida), mas aparece antes deles na página.
cabecalho = st.container()

# Uma linha de filtros no topo, valendo para todas as abas. Na barra
# lateral eles custavam 450px de largura em todas as telas, e quem perdia
# era o gráfico; aqui ocupam 86px de altura e devolvem a página inteira.
with st.container(border=True):
    f1, f2, f3, f4 = st.columns([1.2, 1.3, 1.2, 1.6])
    nomes = localidades["localidade"].tolist()
    local = f1.selectbox(
        "Localidade", nomes, index=nomes.index("Pernambuco") if "Pernambuco" in nomes else 0
    )
    sexo = f2.radio("Sexo", [s for s in ORDEM_SEXO if s in df["sexo"].unique()], horizontal=True)
    vid = f3.selectbox(
        "Indicador", list(INDICADORES), format_func=lambda v: INDICADORES[v][0],
        help="Vale para as abas Evolução, Ranking das UFs e Homens × Mulheres.",
    )
    ano_min, ano_max = int(df["ano"].min()), int(df["ano"].max())
    anos = f4.slider("Período (anos)", ano_min, ano_max, (ano_min, ano_max))

info_local = localidades.set_index("localidade").loc[local]
regiao_local = info_local["regiao"] if info_local["nivel"] == "Unidade da Federação" else None
no_periodo = df[df["ano"].between(*anos)]

with cabecalho:
    st.title(f"Mercado de trabalho · {local}")
    st.caption(
        f"PNAD Contínua trimestral, pessoas de 14 anos ou mais · sexo: {sexo} · "
        f"{anos[0]}–{anos[1]} · dados extraídos em "
        f"{df['data_extracao'].max():%d/%m/%Y %H:%M} (UTC)"
    )

# ------------------------------------------------------------ indicadores
#
# Um número lidera e os outros quatro ficam ao lado, menores. Cinco
# métricas do mesmo tamanho não dizem por onde começar a ler; o indicador
# escolhido no filtro é o que ganha o cartão grande e a minissérie.


def serie_do_indicador(variavel_id: int) -> pd.DataFrame:
    """
    Série da localidade e do sexo escolhidos, sem os trimestres não divulgados.

    Atributos:
        variavel_id: código da variável no IBGE
    """
    return no_periodo[
        (no_periodo["variavel_id"] == variavel_id)
        & (no_periodo["localidade"] == local)
        & (no_periodo["sexo"] == sexo)
    ].dropna(subset=["valor"])


colunas = st.columns([2, 1, 1, 1, 1])
secundarios = [v for v in INDICADORES if v != vid]

serie_hero = serie_do_indicador(vid)
nome_hero, pior_hero = INDICADORES[vid]
unidade_hero = unidade_de(df, vid)
with colunas[0].container(border=True):
    if serie_hero.empty:
        st.markdown(
            f'<div class="hero"><p class="rotulo">{nome_hero}</p>'
            f'<p class="num">—</p><p class="delta">sem dado no período</p></div>',
            unsafe_allow_html=True,
        )
    else:
        ultimo_hero = serie_hero.iloc[-1]
        variacao = (
            ultimo_hero["valor"] - serie_hero.iloc[-2]["valor"] if len(serie_hero) >= 2 else None
        )
        if variacao is None:
            linha_delta = "&nbsp;"
        else:
            subiu = variacao > 0
            bom = subiu != pior_hero
            linha_delta = (
                f'<span style="color:{COR_BOA if bom else COR_RUIM}">'
                f'{"↑" if subiu else "↓"} {fmt_delta(variacao, unidade_hero)} no trimestre</span>'
            )
        st.markdown(
            f'<div class="hero"><p class="rotulo">{nome_hero} · {ultimo_hero["trimestre"]}</p>'
            f'<p class="num">{fmt(ultimo_hero["valor"], unidade_hero)}</p>'
            f'<p class="delta">{linha_delta}</p></div>',
            unsafe_allow_html=True,
        )
        st.plotly_chart(
            faisca(serie_hero["valor"].tail(17), COR_ACENTO),
            width="stretch",
            config={"displayModeBar": False},
        )

for col, vid_sec in zip(colunas[1:], secundarios):
    nome, maior_e_pior = INDICADORES[vid_sec]
    unidade = unidade_de(df, vid_sec)
    serie = serie_do_indicador(vid_sec)
    if serie.empty:
        col.metric(nome, "—")
        continue
    ultimo = serie.iloc[-1]
    delta = fmt_delta(ultimo["valor"] - serie.iloc[-2]["valor"], unidade) if len(serie) >= 2 else None
    col.metric(
        nome,
        fmt(ultimo["valor"], unidade),
        delta=delta,
        delta_color="inverse" if maior_e_pior else "normal",
        help=f"{ultimo['trimestre']}. Variação em relação ao trimestre anterior.",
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
    # A localidade escolhida é o assunto; as outras duas são régua. Por isso
    # uma cor e dois cinzas, em vez de três cores de mesmo peso.
    cores = {local: COR_ACENTO, regiao_local: COR_REGIAO, "Brasil": COR_BRASIL}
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
    for traco in fig.data:
        principal = traco.name == local
        traco.update(
            line=dict(width=3 if principal else 1.6),
            marker=dict(size=6 if principal else 4),
        )
    fig.update_layout(hovermode="x unified", legend_title_text="", margin=dict(t=10, b=10))

    # o nome e o valor na ponta de cada linha: o gráfico se lê sem a legenda
    pontas = []
    for nome_loc in comparar:
        fim_serie = serie[(serie["localidade"] == nome_loc)].dropna(subset=["valor"])
        if fim_serie.empty:
            continue
        ponto = fim_serie.iloc[-1]
        pontas.append(
            (ponto["periodo"], ponto["valor"], f"{nome_loc} {fmt(ponto['valor'], unidade)}",
             COR_ACENTO if nome_loc == local else COR_BRASIL)
        )
    rotular_pontas(fig, pontas)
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
    ver_tabela(
        serie.pivot_table(index="trimestre", columns="localidade", values="valor", sort=False)
        .reset_index()
    )

# ---------------------------------------------------------------- ranking
with aba_ranking:
    unidade_r = unidade_de(df, vid)
    ufs = no_periodo[
        (no_periodo["variavel_id"] == vid)
        & (no_periodo["sexo"] == sexo)
        & (no_periodo["nivel"] == "Unidade da Federação")
    ].dropna(subset=["valor"])

    if ufs.empty:
        st.info("Sem dados de UFs para esse indicador no período escolhido.")
    else:
        trimestres = ufs.sort_values("periodo", ascending=False)["trimestre"].unique().tolist()
        # o trimestre a ordenar é desta aba, não do painel: fica aqui,
        # estreito, em vez de ocupar a linha inteira
        tri_r = st.columns([1, 3])[0].selectbox("Trimestre", trimestres, key="tri_ranking")
        ranking = ufs[ufs["trimestre"] == tri_r].sort_values("valor", ascending=True)

        maior_e_pior = INDICADORES[vid][1]
        # posição com empate tratado: duas UFs com o mesmo valor ocupam a
        # mesma posição. Ordenar e contar a linha daria a uma delas um lugar
        # melhor que a outra por acaso da ordenação.
        posicoes = (
            ranking.set_index("localidade")["valor"]
            .rank(ascending=not maior_e_pior, method="min")
            .astype(int)
        )
        if local in posicoes.index:
            pos = posicoes[local]
            empatadas = int((posicoes == pos).sum()) - 1
            empate = (
                f", empatada com {'outra UF' if empatadas == 1 else f'outras {empatadas} UFs'}"
                if empatadas
                else ""
            )
            st.markdown(
                f"**{local}** está em **{pos}º** entre as 27 UFs neste indicador{empate} "
                f"({'1º = o maior valor' if maior_e_pior else '1º = o menor valor'}, "
                "ou seja, a pior situação)."
            )

        # uma cor para a UF escolhida, um cinza médio para as vizinhas de
        # região e um cinza claro para o resto: o olho acha Pernambuco
        # sem precisar procurar o rótulo
        vizinhas = localidades.loc[localidades["regiao"] == regiao_local, "localidade"].values
        cor_barra = ranking["localidade"].map(
            lambda n: COR_ACENTO if n == local else (COR_REGIAO if n in vizinhas else COR_NEUTRA)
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
                (no_periodo["variavel_id"] == vid) & (no_periodo["sexo"] == sexo)
                & (no_periodo["localidade"] == "Brasil") & (no_periodo["trimestre"] == tri_r)
            ]["valor"]
            if not br.empty and pd.notna(br.iloc[0]):
                fig_r.add_vline(
                    x=br.iloc[0], line_dash="dash", line_color=COR_BRASIL,
                    annotation_text=f"Brasil {fmt(br.iloc[0], unidade_r)}", annotation_position="top",
                )
        fig_r.update_layout(
            height=720, margin=dict(t=30, b=10, r=70),
            xaxis_title=eixo(vid, unidade_r), yaxis_title="",
        )
        st.plotly_chart(fig_r, width="stretch")
        if regiao_local:
            st.caption(
                f"Em laranja, {local}; em cinza médio, as demais UFs da região "
                f"{regiao_local}; em cinza claro, o restante do país."
            )
        ver_tabela(
            ranking[["localidade", "valor", "regiao"]]
            .rename(columns={"localidade": "UF", "valor": INDICADORES[vid][0], "regiao": "Região"})
            .iloc[::-1]
        )

# ---------------------------------------------------------- homens × mulheres
with aba_sexo:
    unidade_s = unidade_de(df, vid)
    por_sexo = no_periodo[
        (no_periodo["variavel_id"] == vid)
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
        labels={"periodo": "", "valor": eixo(vid, unidade_s), "sexo": ""},
    )
    fig_s.update_traces(
        connectgaps=False, line=dict(width=2.5),
        hovertemplate="%{customdata[0]}: %{y:.1f}<extra>%{fullData.name}</extra>",
    )
    fig_s.update_layout(hovermode="x unified", legend_title_text="", margin=dict(t=10, b=10))
    pontas_s = []
    for nome_sexo in ("Homens", "Mulheres"):
        fim_s = por_sexo[por_sexo["sexo"] == nome_sexo].dropna(subset=["valor"])
        if not fim_s.empty:
            ponto = fim_s.iloc[-1]
            pontas_s.append(
                (ponto["periodo"], ponto["valor"],
                 f"{nome_sexo} {fmt(ponto['valor'], unidade_s)}", CORES_SEXO[nome_sexo])
            )
    rotular_pontas(fig_s, pontas_s)
    sombrear_lacunas(fig_s, por_sexo[por_sexo["sexo"] == "Homens"])
    st.plotly_chart(fig_s, width="stretch")
    ver_tabela(
        por_sexo.pivot_table(index="trimestre", columns="sexo", values="valor", sort=False)
        .reset_index()
    )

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
                delta="-" + fmt_reais(ultimo_gap["gap_reais"]) + " vs. homens",
                delta_color="off",
            )
            c3.metric(
                "Gap de gênero",
                f"{ultimo_gap['gap_percentual']:.1f}%".replace(".", ","),
                delta=f"{ultimo_gap['gap_percentual'] - primeiro_gap['gap_percentual']:+.1f}"
                .replace(".", ",")
                + f" p.p. desde {primeiro_gap['trimestre']}",
                delta_color="inverse",
                help="Quanto a renda média das mulheres é menor que a dos homens, "
                "em percentual da renda deles.",
            )

        # Sai a linha "Total": ela é a média das outras duas e não acrescenta
        # informação. No lugar dela, a faixa entre homens e mulheres fica
        # sombreada — o gap deixa de ser uma coisa que se infere comparando
        # duas linhas e passa a ser o objeto desenhado.
        larga_renda = (
            renda_local[renda_local["sexo"].isin(["Homens", "Mulheres"])]
            .pivot_table(index="periodo", columns="sexo", values="renda_real", sort=True)
            .reset_index()
        )
        if not larga_renda.empty and {"Homens", "Mulheres"} <= set(larga_renda.columns):
            larga_renda["trimestre"] = (
                larga_renda["periodo"].dt.year.astype(str)
                + "-T" + larga_renda["periodo"].dt.quarter.astype(str)
            )
            fig_renda = go.Figure()
            fig_renda.add_trace(
                go.Scatter(
                    x=larga_renda["periodo"], y=larga_renda["Mulheres"], name="Mulheres",
                    mode="lines+markers", line=dict(color=COR_ACENTO, width=2.5),
                    marker=dict(size=5), customdata=larga_renda["trimestre"],
                    hovertemplate="%{customdata}: R$ %{y:,.0f}<extra>Mulheres</extra>",
                )
            )
            fig_renda.add_trace(
                go.Scatter(
                    x=larga_renda["periodo"], y=larga_renda["Homens"], name="Homens",
                    mode="lines+markers", line=dict(color=COR_AZUL, width=2.5),
                    marker=dict(size=5), fill="tonexty", fillcolor="rgba(255,96,2,0.12)",
                    customdata=larga_renda["trimestre"],
                    hovertemplate="%{customdata}: R$ %{y:,.0f}<extra>Homens</extra>",
                )
            )
            fig_renda.update_layout(
                hovermode="x unified", legend_title_text="", margin=dict(t=10, b=10),
                yaxis_title="Rendimento médio real (R$)", xaxis_title="",
            )
            ultimo_ponto = larga_renda.dropna(subset=["Homens", "Mulheres"]).iloc[-1]
            rotular_pontas(
                fig_renda,
                [
                    (ultimo_ponto["periodo"], ultimo_ponto["Homens"],
                     f"Homens {fmt_reais(ultimo_ponto['Homens'])}", COR_AZUL),
                    (ultimo_ponto["periodo"], ultimo_ponto["Mulheres"],
                     f"Mulheres {fmt_reais(ultimo_ponto['Mulheres'])}", COR_ACENTO),
                ],
            )
            st.plotly_chart(fig_renda, width="stretch")
            st.caption(
                "A faixa sombreada é o gap. Rendimento médio mensal real, habitualmente "
                "recebido em todos os trabalhos (agregado 5436, variável 5933), a preços "
                "do último trimestre da série. A linha \"Total\" não entra no gráfico: "
                "ela é a média das outras duas."
            )
            ver_tabela(
                larga_renda.assign(
                    Diferença=lambda d: d["Homens"] - d["Mulheres"]
                )[["trimestre", "Homens", "Mulheres", "Diferença"]].round(0)
            )

        ufs_gap = gap[
            (gap["nivel"] == "Unidade da Federação") & gap["ano"].between(*anos)
        ].dropna(subset=["gap_percentual"])
        if not ufs_gap.empty:
            tri_gap = ufs_gap.sort_values("periodo").iloc[-1]["trimestre"]
            ranking_gap = ufs_gap[ufs_gap["trimestre"] == tri_gap].sort_values("gap_percentual")
            st.markdown(f"**Gap de gênero nas UFs · {tri_gap}**")
            cor = ranking_gap["localidade"].map(
                lambda n: COR_ACENTO if n == local else COR_NEUTRA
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
            # a marca do zero importa: há UF onde as mulheres ganham mais
            fig_gap.add_vline(x=0, line_width=1, line_color=COR_BRASIL)
            fig_gap.update_layout(
                height=720, margin=dict(t=30, b=10, r=70),
                xaxis_title="Quanto a renda das mulheres é menor que a dos homens (%)",
                yaxis_title="",
            )
            st.plotly_chart(fig_gap, width="stretch")
            st.caption(
                "Valores negativos significam o contrário: naquela UF, a renda média "
                "das mulheres ficou acima da dos homens no trimestre."
            )
            ver_tabela(
                ranking_gap[["localidade", "renda_homens", "renda_mulheres", "gap_reais",
                             "gap_percentual"]]
                .rename(columns={
                    "localidade": "UF", "renda_homens": "Homens",
                    "renda_mulheres": "Mulheres", "gap_reais": "Diferença (R$)",
                    "gap_percentual": "Diferença (%)",
                })
                .round(1)
                .iloc[::-1]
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
            # a renda deflacionada pelo IPCA da RM do Recife só existe em
            # Pernambuco, a única UF que esse índice representa
            tem_local = bool(
                pd.notna(ult.get("renda_real_local"))
                and pd.notna(pri.get("renda_real_local"))
                and pri.get("renda_real_local")
            )
            ganho_local = (
                ult["renda_real_local"] / pri["renda_real_local"] - 1 if tem_local else None
            )
            colunas = st.columns(5 if tem_local else 4)
            c1, c2, c3, c4 = colunas[:4]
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
            if tem_local:
                colunas[4].metric(
                    "Ganho real pela inflação do Recife",
                    f"{ganho_local * 100:+.1f}%".replace(".", ","),
                    delta=f"{(ganho_local - ganho_real) * 100:+.1f}".replace(".", ",")
                    + " p.p. vs. IPCA do Brasil",
                    help="A mesma renda nominal trazida a preços de hoje pelo IPCA da "
                    "Região Metropolitana do Recife, em vez do IPCA do Brasil que o "
                    "IBGE usa. É a inflação do lugar onde o dinheiro é gasto.",
                )

        linhas_pc = [
            ("renda_real", "A preços de hoje (série real do IBGE)", COR_BRASIL, 2),
            ("renda_corrente", "A preços da época (reconstruído com o IPCA)", COR_ACENTO, 2.5),
        ]
        if serie_ouro["renda_real_local"].notna().any():
            linhas_pc.append(
                ("renda_real_local", "A preços de hoje, pela inflação da RM do Recife",
                 COR_AZUL, 2)
            )

        fig_pc = go.Figure()
        for coluna, nome, cor, espessura in linhas_pc:
            fig_pc.add_trace(
                go.Scatter(
                    x=serie_ouro["periodo"], y=serie_ouro[coluna], name=nome,
                    mode="lines+markers", line=dict(color=cor, width=espessura),
                    marker=dict(size=5),
                    hovertemplate="R$ %{y:,.0f}<extra>" + nome + "</extra>",
                )
            )
        fig_pc.update_layout(
            hovermode="x unified", margin=dict(t=10, b=10),
            yaxis_title="Rendimento médio mensal (R$)",
            legend=dict(orientation="h", y=-0.15),
        )
        # sem rótulo na ponta aqui: as três linhas se encontram no
        # trimestre-base, e três rótulos com o mesmo valor no mesmo ponto
        # só se sobrepõem. A legenda e a tabela cumprem o papel.
        fig_pc.update_layout(margin=dict(t=10, b=10, l=80, r=40))
        st.plotly_chart(fig_pc, width="stretch")
        st.caption(
            "A distância entre as duas linhas é a inflação acumulada: a linha de baixo "
            "mostra o salário em reais daquele trimestre, a de cima o mesmo salário "
            "medido em reais de hoje. As duas se encontram no trimestre-base."
            + (
                " A terceira linha repete a conta de cima com o IPCA da Região "
                "Metropolitana do Recife: onde ela fica acima da série do IBGE, a "
                "inflação daqui correu acima da do país."
                if serie_ouro["renda_real_local"].notna().any()
                else ""
            )
        )
        ver_tabela(
            serie_ouro[["trimestre", "renda_real", "renda_corrente", "renda_real_local",
                        "ipca_indice", "ipca_12m"]]
            .rename(columns={
                "trimestre": "Trimestre", "renda_real": "A preços de hoje",
                "renda_corrente": "A preços da época",
                "renda_real_local": "A preços de hoje (RM do Recife)",
                "ipca_indice": "IPCA (número-índice)", "ipca_12m": "IPCA 12 meses (%)",
            })
            .round(1)
            .iloc[::-1]
        )

        phillips = ouro[
            (ouro["localidade"] == local)
            & (ouro["sexo"] == "Total")
            & ouro["ano"].between(*anos)
        ].copy()
        # em Pernambuco a inflação do próprio estado existe (RM do Recife);
        # nas outras localidades só há o IPCA nacional
        phillips["ipca_grafico"] = phillips["ipca_12m_local"].fillna(phillips["ipca_12m"])
        local_proprio = phillips["ipca_12m_local"].notna().any()
        phillips = phillips.dropna(subset=["taxa_desocupacao", "ipca_grafico"])
        if not phillips.empty:
            st.markdown("**Desocupação × inflação, trimestre a trimestre**")
            fig_ph = px.scatter(
                phillips, x="taxa_desocupacao", y="ipca_grafico", color="ano",
                custom_data=["trimestre"], color_continuous_scale="Oranges",
                labels={
                    "taxa_desocupacao": "Taxa de desocupação (%)",
                    "ipca_grafico": "IPCA acumulado em 12 meses (%)",
                    "ano": "Ano",
                },
            )
            fig_ph.update_traces(
                marker=dict(size=11),
                hovertemplate="%{customdata[0]}: desocupação %{x:.1f}% · IPCA %{y:.1f}%<extra></extra>",
            )
            fig_ph.update_layout(margin=dict(t=10, b=10))
            st.plotly_chart(fig_ph, width="stretch")
            ver_tabela(
                phillips[["trimestre", "taxa_desocupacao", "ipca_grafico"]]
                .rename(columns={
                    "trimestre": "Trimestre",
                    "taxa_desocupacao": "Desocupação (%)",
                    "ipca_grafico": "IPCA em 12 meses (%)",
                })
                .round(1)
                .iloc[::-1]
            )
            st.caption(
                "Cada ponto é um trimestre. Em Pernambuco a inflação é a da Região "
                "Metropolitana do Recife (agregados 1419 e 7060); nas outras "
                "localidades é a do Brasil, porque o IBGE não publica IPCA para elas."
                if local_proprio
                else "Cada ponto é um trimestre. A inflação aqui é a do Brasil: o IBGE "
                "publica IPCA por região metropolitana, e das localidades do projeto "
                "só Pernambuco tem uma (a RM do Recife)."
            )

# --------------------------------------------------------- caminho do dado
with aba_caminho:
    st.markdown(
        """
```
 API do IBGE (SIDRA)        MongoDB Atlas (bronze)      NeonDB (prata)        NeonDB (ouro)      Dashboard
 4093 mercado de trabalho   JSON bruto de cada carga    pnadc                 poder_de_compra    este app
 5436 rendimento real  ──►  + data_extracao        ──►  rendimento       ──►  gap_genero    ──►  (lê só
 1737 IPCA do Brasil        (histórico, nada apaga)     ipca                  (SQL cruzando       do banco)
 1419+7060 IPCA do Recife   transform lê só a última    ipca_recife           as quatro)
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
            help="Somando as quatro coleções: PNADC, RENDIMENTO, IPCA e IPCA_RECIFE.",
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

st.divider()
st.caption(
    "Fontes: IBGE — PNAD Contínua, desocupação e ocupação (agregado 4093), rendimento "
    "médio real (5436), IPCA do Brasil (1737) e IPCA da Região Metropolitana do Recife "
    "(1419 e 7060). Dados lidos do NeonDB, carregados pelo pipeline ETL. Todo gráfico "
    "tem a sua tabela em \"Ver tabela\"."
)
