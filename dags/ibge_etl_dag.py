"""
DAG do pipeline ETL de mercado de trabalho e preços (IBGE).

Orquestra no Airflow as mesmas etapas do `main.py`, cada uma como uma task:
extrai da API do IBGE, grava o dado bruto no MongoDB Atlas, recupera do
Atlas, transforma em DataFrame (Spark ou pandas), grava no NeonDB e valida
a carga.

As tasks são genéricas e recebem o nome da fonte: o laço do fim do arquivo
as instancia uma vez para cada fonte registrada em `FONTES`
(`src/config.py`), usando `.override(task_id=...)` para dar nome próprio a
cada task no grafo. Quando as três fontes terminam, uma última task
recalcula a camada ouro, que depende de todas.
"""

from datetime import datetime, timedelta

from airflow.sdk import chain, dag, task

from src.config import FONTES


@dag(
    dag_id="ibge_pnadc_etl",
    description="ETL PNAD Contínua (desocupação e renda) + IPCA, com camada ouro derivada",
    schedule="@monthly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={
        "owner": "maria-luiza",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["ibge", "etl", "pnadc", "ipca", "ouro"],
)
def ibge_pnadc_etl():
    @task
    def extrair_api(fonte: str) -> list[dict]:
        """Extrai da API do IBGE a série da fonte configurada em `src/config.py`."""
        from src.extract import Extract

        extract = Extract()
        try:
            return extract.por_fonte(fonte)
        finally:
            extract.close()

    @task
    def carregar_mongo(fonte: str, raw: list[dict]) -> None:
        """Acrescenta o resultado bruto da API ao MongoDB Atlas, com `data_extracao`."""
        from src.config import MONGO_DB, get_fonte
        from src.load import Loader

        loader = Loader()
        try:
            loader.load_mongo(raw, MONGO_DB, get_fonte(fonte).colecao)
        finally:
            loader.close()

    @task
    def extrair_mongo(fonte: str) -> list[dict]:
        """Recupera do MongoDB Atlas os documentos da carga mais recente."""
        from src.config import MONGO_DB, get_fonte
        from src.extract import Extract

        extract = Extract()
        try:
            docs = extract.extract_collection_from_mongo(
                MONGO_DB, get_fonte(fonte).colecao
            )
        finally:
            extract.close()
        # datetime -> texto ISO, para trafegar pelo XCom como JSON simples
        return [{**doc, "data_extracao": doc["data_extracao"].isoformat()} for doc in docs]

    @task
    def transformar(fonte: str, data: list[dict]) -> dict:
        """
        Transforma os documentos brutos em DataFrame, com o engine configurado
        em `TRANSFORM_ENGINE` (Spark por padrão), e serializa em JSON para o XCom.
        """
        from src.config import get_fonte, get_transformer

        transformer = get_transformer()
        try:
            df = transformer.transformar(get_fonte(fonte), data)
            return {
                "df_json": df.to_json(orient="records", date_format="iso"),
                "registros_bronze": transformer.contar_registros_brutos(data),
                "data_extracao": df["data_extracao"].iloc[0].isoformat(),
            }
        finally:
            if hasattr(transformer, "stop"):
                transformer.stop()

    @task
    def carregar_neon(fonte: str, transformado: dict) -> dict:
        """Reconstrói o DataFrame e grava na prata (upsert), repassando os dados para a validação."""
        from io import StringIO

        import pandas as pd

        from src.load import TABELAS_PRATA, Loader

        df = pd.read_json(StringIO(transformado["df_json"]), orient="records")
        df["periodo"] = pd.to_datetime(df["periodo"])
        df["data_extracao"] = pd.to_datetime(df["data_extracao"], utc=True)

        loader = Loader()
        try:
            loader.load_neon(df, TABELAS_PRATA[fonte])
        finally:
            loader.close()
        return {
            "registros_bronze": transformado["registros_bronze"],
            "data_extracao": transformado["data_extracao"],
        }

    @task
    def validar_neon(fonte: str, carga: dict) -> None:
        """Confere se a tabela da prata tem, desta carga, a mesma quantidade de registros da bronze."""
        from src.load import TABELAS_PRATA, Loader

        tabela = TABELAS_PRATA[fonte]
        registros_bronze = carga["registros_bronze"]
        loader = Loader()
        try:
            total = loader.count_neon(data_extracao=carga["data_extracao"], tabela=tabela)
        finally:
            loader.close()

        if total != registros_bronze:
            raise ValueError(
                f"Tabela '{tabela.nome}' tem {total} registros, "
                f"mas a carga mais recente da bronze tem {registros_bronze}"
            )
        print(
            f"Validação OK: {total} registros na tabela '{tabela.nome}' do NeonDB "
            f"= {registros_bronze} na bronze"
        )

    @task
    def construir_ouro() -> dict:
        """
        Recalcula em SQL a camada ouro (`poder_de_compra` e `gap_genero`) a
        partir das três tabelas da prata. Depende de todas as fontes, por isso
        é a última task do grafo.
        """
        from src.load import Loader

        loader = Loader()
        try:
            return loader.load_ouro()
        finally:
            loader.close()

    validacoes = []
    for nome in FONTES:
        raw = extrair_api.override(task_id=f"extrair_api_{nome}")(nome)
        gravou_bronze = carregar_mongo.override(task_id=f"carregar_mongo_{nome}")(nome, raw)
        data = extrair_mongo.override(task_id=f"extrair_mongo_{nome}")(nome)
        # a leitura só pode acontecer depois da gravação da mesma carga
        gravou_bronze >> data

        transformado = transformar.override(task_id=f"transformar_{nome}")(nome, data)
        carga = carregar_neon.override(task_id=f"carregar_neon_{nome}")(nome, transformado)
        validacoes.append(validar_neon.override(task_id=f"validar_neon_{nome}")(nome, carga))

    chain(validacoes, construir_ouro())


ibge_pnadc_etl()
