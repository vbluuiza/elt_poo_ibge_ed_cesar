"""
Configuração central do projeto.

Lê o arquivo `.env` uma única vez, no primeiro import deste módulo, e expõe
as variáveis de ambiente como constantes. Os demais arquivos importam daqui
em vez de chamar `os.getenv` por conta própria.

Aqui também fica o registro das fontes do pipeline (`FONTES`): cada fonte
descreve um agregado do IBGE, as variáveis que o pipeline extrai dele, a
coleção da camada bronze, a tabela da camada prata e a frequência da série.
Uma fonte pode ainda ser emendada de dois agregados (`segmentos`), que é o
caso do IPCA da Região Metropolitana do Recife: o IBGE partiu a série em
2020 e publica cada metade em uma tabela diferente.
`main.py`, a DAG do Airflow, o Extract e o Transformer leem esse registro,
então acrescentar uma fonte nova é mexer em um lugar só.
"""

import os
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent

load_dotenv(ROOT_DIR / ".env")

MONGODB_URI = os.getenv("MONGODB_URI")
NEON_URI = os.getenv("NEON_URI")

# Servidor MCP (aula 10): chave e modelo do assistente
GPT = os.getenv("GPT")
MODELO = os.getenv("MODELO", "gpt-6-luna")

# Engine da etapa de transformação: "spark" (padrão) ou "pandas"
TRANSFORM_ENGINE = os.getenv("TRANSFORM_ENGINE", "spark").strip().lower()
# UI do Spark (http://localhost:4040). Desligada por padrão: o Jetty que a
# serve não consegue ler os arquivos estáticos quando o caminho do projeto
# tem espaços ou acentos, e enche o log de stack trace sem afetar o cálculo.
SPARK_UI = os.getenv("SPARK_UI", "false").strip().lower() in {"1", "true", "sim"}

MONGO_DB = "IBGE"


@dataclass(frozen=True)
class Fonte:
    """
    Uma fonte de dados do pipeline: um agregado do IBGE e para onde ele vai.

    Atributos:
        nome: identificador curto, usado nos logs e nos ids das tasks do Airflow
        descricao: o que a fonte mede, para as mensagens de log e a documentação
        agregado: código do agregado (tabela) na API do IBGE
        variaveis: códigos das variáveis extraídas do agregado
        colecao: coleção do MongoDB Atlas que guarda o bruto (camada bronze)
        tabela: tabela do NeonDB que recebe o tratado (camada prata)
        frequencia: "trimestral" (período AAAATT) ou "mensal" (período AAAAMM)
        niveis: níveis territoriais pedidos à API (ex.: ["N1", "N2", "N3"])
        classificacao: filtro de classificação da API, ou None se o agregado
            não tiver classificação (caso do IPCA do agregado 1737)
        periodo_inicio: início da série, no formato AAAAMM
        localidade: filtro de localidades já pronto (ex.: "N7[2601]"), para
            quando a fonte quer uma localidade específica em vez de todas as
            de um nível. Tem precedência sobre `niveis`.
        segmentos: trechos (agregado, início, fim) que, emendados, formam uma
            série só. Vazio na maioria das fontes, que cabem em um agregado.
    """

    nome: str
    descricao: str
    agregado: int
    variaveis: list[int]
    colecao: str
    tabela: str
    frequencia: str
    niveis: list[str] = field(default_factory=lambda: ["N1", "N2", "N3"])
    classificacao: str | None = "2[all]"
    periodo_inicio: str = "201201"
    localidade: str | None = None
    segmentos: tuple[tuple[int, str, str], ...] = ()

    @property
    def localidades(self) -> str:
        """Filtro de localidades no formato que a API do IBGE espera."""
        if self.localidade is not None:
            return self.localidade
        return "|".join(f"{nivel}[all]" for nivel in self.niveis)


# Fonte 1: a série de desemprego e ocupação, do agregado 4093 (PNAD Contínua
# trimestral). Era a única fonte do projeto até a revisão de novembro.
PNADC_VARIAVEIS = [
    4099,   # Taxa de desocupação (%)
    4092,   # Pessoas desocupadas (mil pessoas)
    4096,   # Taxa de participação na força de trabalho (%)
    4097,   # Nível da ocupação (%)
    12466,  # Taxa de informalidade das pessoas ocupadas (%)
]
# N1 = Brasil, N2 = Grandes Regiões, N3 = Unidades da Federação
PNADC_NIVEIS = ["N1", "N2", "N3"]

# Fonte 2: rendimento médio mensal real, do agregado 5436 (PNAD Contínua
# trimestral). Mesma periodicidade, mesmas localidades e a mesma
# classificação de sexo da fonte 1, o que permite cruzar as duas.
RENDIMENTO_VARIAVEIS = [
    5933,  # Rendimento médio real, habitual, em todos os trabalhos (R$)
    5932,  # Rendimento médio real, habitual, no trabalho principal (R$)
]
# Variável usada como "a" renda nas análises derivadas (camada ouro)
RENDIMENTO_VARIAVEL_PRINCIPAL = 5933

# Fonte 3: IPCA, do agregado 1737. Outra pesquisa, com outra periodicidade
# (mensal) e sem classificação — é ela que permite falar de preços.
IPCA_VARIAVEIS = [
    2266,  # Número-índice (base: dezembro de 1993 = 100)
    63,    # Variação mensal (%)
    2265,  # Variação acumulada em 12 meses (%)
]
IPCA_VARIAVEL_INDICE = 2266
IPCA_VARIAVEL_12_MESES = 2265

# Fonte 4: IPCA da Região Metropolitana do Recife. Resolve a limitação da
# fonte 3 — o agregado 1737 só existe para o Brasil, então até aqui a renda
# de Pernambuco era deflacionada pela inflação do país inteiro.
#
# A série regional vem partida em dois agregados, porque o IBGE trocou a
# estrutura de regiões metropolitanas em 2020, e nenhum dos dois publica o
# número-índice: só a variação. O índice é reconstruído na camada ouro,
# encadeando as variações mês a mês.
IPCA_LOCAL_VARIAVEIS = [
    63,    # Variação mensal (%)
    2265,  # Variação acumulada em 12 meses (%)
]
IPCA_LOCAL_VARIAVEL_MENSAL = 63
IPCA_LOCAL_VARIAVEL_12_MESES = 2265
# A classificação 315 é a árvore de produtos do IPCA (464 subitens);
# a categoria 7169 é o índice geral, o único nível que o projeto usa.
IPCA_LOCAL_CLASSIFICACAO = "315[7169]"
# N7 = Região Metropolitana; 2601 = Recife (PE)
IPCA_LOCAL_LOCALIDADE = "N7[2601]"
# (agregado, início, fim): 1419 cobre 2012-01 a 2019-12 e 7060, de 2020-01
# em diante. Os períodos não se sobrepõem, então a emenda não duplica mês.
IPCA_LOCAL_SEGMENTOS = (
    (1419, "201201", "201912"),
    (7060, "202001", "202612"),
)
# UF cujos preços o índice da RM do Recife representa, na camada ouro
IPCA_LOCAL_UF = 26  # Pernambuco

FONTES: dict[str, Fonte] = {
    "pnadc": Fonte(
        nome="pnadc",
        descricao="PNAD Contínua: desocupação, ocupação e informalidade",
        agregado=4093,
        variaveis=PNADC_VARIAVEIS,
        colecao="PNADC",
        tabela="pnadc",
        frequencia="trimestral",
        niveis=PNADC_NIVEIS,
    ),
    "rendimento": Fonte(
        nome="rendimento",
        descricao="PNAD Contínua: rendimento médio mensal real, por sexo",
        agregado=5436,
        variaveis=RENDIMENTO_VARIAVEIS,
        colecao="RENDIMENTO",
        tabela="rendimento",
        frequencia="trimestral",
        niveis=PNADC_NIVEIS,
    ),
    "ipca": Fonte(
        nome="ipca",
        descricao="IPCA: número-índice e variação de preços ao consumidor",
        agregado=1737,
        variaveis=IPCA_VARIAVEIS,
        colecao="IPCA",
        tabela="ipca",
        frequencia="mensal",
        niveis=["N1"],
        classificacao=None,
    ),
    "ipca_recife": Fonte(
        nome="ipca_recife",
        descricao="IPCA da Região Metropolitana do Recife (agregados 1419 e 7060)",
        agregado=7060,
        variaveis=IPCA_LOCAL_VARIAVEIS,
        colecao="IPCA_RECIFE",
        tabela="ipca_recife",
        frequencia="mensal",
        niveis=["N7"],
        classificacao=IPCA_LOCAL_CLASSIFICACAO,
        localidade=IPCA_LOCAL_LOCALIDADE,
        segmentos=IPCA_LOCAL_SEGMENTOS,
    ),
}

# Nomes antigos, mantidos porque o dashboard e o restante do projeto já os
# usavam quando a PNADC era a única fonte.
MONGO_COLLECTION = FONTES["pnadc"].colecao
NEON_TABLE = FONTES["pnadc"].tabela

# Tabelas da camada ouro, derivadas por SQL das três tabelas da prata
NEON_TABELA_PODER_COMPRA = "poder_de_compra"
NEON_TABELA_GAP_GENERO = "gap_genero"


def require(nome: str, valor: str | None) -> str:
    """
    Garante que uma variável de configuração obrigatória foi definida.

    Atributos:
        nome: nome da variável no `.env` (usado na mensagem de erro)
        valor: valor lido do ambiente
    """
    if not valor:
        raise ValueError(f"Variável {nome} não definida no .env")
    return valor


def get_fonte(nome: str) -> Fonte:
    """
    Devolve a fonte registrada em `FONTES`.

    Atributos:
        nome: chave da fonte (ex.: "pnadc", "rendimento", "ipca")
    """
    if nome not in FONTES:
        raise ValueError(f"Fonte desconhecida: '{nome}' (use uma de {list(FONTES)})")
    return FONTES[nome]


def get_transformer():
    """
    Devolve o transformador do engine configurado em `TRANSFORM_ENGINE`:
    `SparkTransformer` (padrão) ou `Transformer` (pandas). Os dois têm o
    mesmo contrato público (`transformar`, `transform_pnadc`,
    `transform_rendimento`, `transform_ipca`), então quem chama não muda. O
    import é feito aqui dentro para quem usa pandas não pagar o custo de
    carregar o PySpark.
    """
    if TRANSFORM_ENGINE == "spark":
        from src.transform_spark import SparkTransformer

        return SparkTransformer()
    if TRANSFORM_ENGINE == "pandas":
        from src.transform import Transformer

        return Transformer()
    raise ValueError(
        f"TRANSFORM_ENGINE inválido: '{TRANSFORM_ENGINE}' (use 'spark' ou 'pandas')"
    )
