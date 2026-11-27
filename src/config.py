"""
Configuração central do projeto.

Lê o arquivo `.env` uma única vez, no primeiro import deste módulo, e expõe
as variáveis de ambiente como constantes. Os demais arquivos importam daqui
em vez de chamar `os.getenv` por conta própria.
"""

import os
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
MONGO_COLLECTION = "PNADC"
NEON_TABLE = "pnadc"

# O que o pipeline extrai do agregado 4093 (PNAD Contínua), usado por
# `main.py` e pela DAG do Airflow.
PNADC_VARIAVEIS = [
    4099,   # Taxa de desocupação (%)
    4092,   # Pessoas desocupadas (mil pessoas)
    4096,   # Taxa de participação na força de trabalho (%)
    4097,   # Nível da ocupação (%)
    12466,  # Taxa de informalidade das pessoas ocupadas (%)
]
# N1 = Brasil, N2 = Grandes Regiões, N3 = Unidades da Federação
PNADC_NIVEIS = ["N1", "N2", "N3"]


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


def get_transformer():
    """
    Devolve o transformador do engine configurado em `TRANSFORM_ENGINE`:
    `SparkTransformer` (padrão) ou `Transformer` (pandas). Os dois têm o
    mesmo método `transform_pnadc(data) -> DataFrame`, então quem chama não
    muda. O import é feito aqui dentro para quem usa pandas não pagar o
    custo de carregar o PySpark.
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
