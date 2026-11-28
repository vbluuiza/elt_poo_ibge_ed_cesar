"""
Pipeline ETL de mercado de trabalho e preços (IBGE).

Para cada fonte registrada em `src/config.py` — PNAD Contínua (desocupação,
ocupação e informalidade), rendimento médio real e IPCA —, extrai a série
histórica da API de agregados do IBGE, acrescenta o resultado bruto ao
MongoDB Atlas (camada bronze, marcado com `data_extracao`), transforma a
carga mais recente em um DataFrame (com Spark ou pandas, conforme
`TRANSFORM_ENGINE`) e grava com upsert em uma tabela do NeonDB (camada
prata).

No fim, recalcula em SQL a camada ouro: `poder_de_compra`, que põe renda,
inflação e desocupação no mesmo registro, e `gap_genero`, com a diferença
de renda entre homens e mulheres.
"""

import logging

from src.config import FONTES, MONGO_DB, TRANSFORM_ENGINE, Fonte, get_transformer
from src.extract import Extract
from src.load import TABELAS_PRATA, Loader

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)


def executar_fonte(
    fonte: Fonte, extract: Extract, transformer, loader: Loader
) -> dict[str, int]:
    """
    Roda o ETL de uma fonte: extrai da API, grava o bruto na bronze, lê a
    carga mais recente de volta, transforma e grava na prata com upsert.
    Confere se a prata recebeu a mesma quantidade de registros da bronze e
    devolve os dois números.

    Atributos:
        fonte: fonte a processar (do registro `FONTES`)
        extract: instância de `Extract` já conectada ao MongoDB
        transformer: transformador do engine configurado (Spark ou pandas)
        loader: instância de `Loader` já conectada ao MongoDB
    """
    tabela = TABELAS_PRATA[fonte.nome]
    logger.info("[%s] %s (agregado %s)", fonte.nome, fonte.descricao, fonte.agregado)

    logger.info("[%s] 1/5 extraindo da API do IBGE", fonte.nome)
    raw = extract.por_fonte(fonte)

    logger.info("[%s] 2/5 gravando o bruto na bronze (MongoDB)", fonte.nome)
    loader.load_mongo(raw, MONGO_DB, fonte.colecao)

    logger.info("[%s] 3/5 recuperando a carga mais recente da bronze", fonte.nome)
    data = extract.extract_collection_from_mongo(MONGO_DB, fonte.colecao)

    logger.info("[%s] 4/5 transformando (engine: %s)", fonte.nome, TRANSFORM_ENGINE)
    df = transformer.transformar(fonte, data)

    logger.info("[%s] 5/5 gravando na prata (tabela %s)", fonte.nome, tabela.nome)
    loader.load_neon(df, tabela)

    bronze = transformer.contar_registros_brutos(data)
    prata = loader.count_neon(data_extracao=df["data_extracao"].iloc[0], tabela=tabela)
    if bronze != prata:
        raise ValueError(
            f"[{fonte.nome}] bronze tem {bronze} registros, "
            f"mas '{tabela.nome}' tem {prata} desta carga"
        )
    logger.info("[%s] OK: %d registros na bronze = %d na prata", fonte.nome, bronze, prata)
    return {"bronze": bronze, "prata": prata}


def main() -> None:
    """Executa o ETL de todas as fontes e, no fim, recalcula a camada ouro."""
    extract = Extract()
    transformer = get_transformer()
    loader = Loader()

    try:
        totais = {
            nome: executar_fonte(fonte, extract, transformer, loader)
            for nome, fonte in FONTES.items()
        }

        logger.info("Camada ouro: recalculando as tabelas derivadas no NeonDB")
        ouro = loader.load_ouro()

        logger.info(
            "Pipeline concluído: %s na prata | %s na ouro",
            ", ".join(f"{nome}={t['prata']}" for nome, t in totais.items()),
            ", ".join(f"{nome}={total}" for nome, total in ouro.items()),
        )
    except Exception:
        logger.exception("Falha na execução do pipeline")
        raise
    finally:
        extract.close()
        loader.close()
        # só o SparkTransformer tem sessão para encerrar
        if hasattr(transformer, "stop"):
            transformer.stop()


if __name__ == "__main__":
    main()
