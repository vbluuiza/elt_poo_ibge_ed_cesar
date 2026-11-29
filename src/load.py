"""
Cargas do pipeline: camada bronze (MongoDB Atlas), camada prata (NeonDB) e
camada ouro (tabelas derivadas, calculadas em SQL a partir da prata).

As tabelas da prata têm esquemas diferentes — as duas séries trimestrais da
PNAD Contínua têm `sexo` e `tri`, as duas séries mensais do IPCA têm `mes` e
não têm `sexo` —, então cada uma é descrita por um objeto `TabelaPrata` e o
mesmo `load_neon` carrega qualquer uma delas.
"""

import json
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
from pymongo import MongoClient
from pymongo.server_api import ServerApi
from sqlalchemy import create_engine, text

from src.config import (
    FONTES,
    IPCA_LOCAL_UF,
    IPCA_LOCAL_VARIAVEL_12_MESES,
    IPCA_LOCAL_VARIAVEL_MENSAL,
    IPCA_VARIAVEL_12_MESES,
    IPCA_VARIAVEL_INDICE,
    MONGODB_URI,
    NEON_TABELA_GAP_GENERO,
    NEON_TABELA_PODER_COMPRA,
    NEON_TABLE,
    NEON_URI,
    RENDIMENTO_VARIAVEL_PRINCIPAL,
    require,
)


@dataclass(frozen=True)
class TabelaPrata:
    """
    Descreve uma tabela da camada prata no NeonDB.

    Atributos:
        nome: nome da tabela no banco
        colunas: coluna -> tipo SQL, na ordem em que a tabela é criada
        chave: colunas que formam a chave primária (e o conflito do upsert)
    """

    nome: str
    colunas: dict[str, str]
    chave: list[str]

    @property
    def definicao(self) -> str:
        """Lista `coluna tipo` do CREATE TABLE."""
        return ",\n    ".join(f"{c} {t}" for c, t in self.colunas.items())

    @property
    def chave_sql(self) -> str:
        """Colunas da chave primária separadas por vírgula."""
        return ", ".join(self.chave)


# Esquema das séries trimestrais da PNAD Contínua (desocupação e rendimento).
# A chave primária identifica um valor único: variável x sexo x nível x
# localidade x trimestre. `nivel` entra na chave porque o IBGE reusa códigos
# entre níveis (ex.: Brasil e a região Norte têm, ambos, o código 1).
COLUNAS_TRIMESTRAL = {
    "periodo": "DATE NOT NULL",
    "ano": "INTEGER NOT NULL",
    "tri": "INTEGER NOT NULL",
    "variavel_id": "INTEGER NOT NULL",
    "variavel": "TEXT NOT NULL",
    "unidade": "TEXT",
    "sexo": "TEXT NOT NULL",
    "nivel": "TEXT NOT NULL",
    "localidade_id": "INTEGER NOT NULL",
    "localidade": "TEXT NOT NULL",
    "regiao": "TEXT",
    "valor": "DOUBLE PRECISION",
    "data_extracao": "TIMESTAMPTZ NOT NULL",
}
CHAVE_TRIMESTRAL = ["variavel_id", "sexo", "nivel", "localidade_id", "periodo"]

# Esquema da série mensal do IPCA: sem sexo, com mês em lugar de trimestre
COLUNAS_MENSAL = {
    "periodo": "DATE NOT NULL",
    "ano": "INTEGER NOT NULL",
    "mes": "INTEGER NOT NULL",
    "variavel_id": "INTEGER NOT NULL",
    "variavel": "TEXT NOT NULL",
    "unidade": "TEXT",
    "nivel": "TEXT NOT NULL",
    "localidade_id": "INTEGER NOT NULL",
    "localidade": "TEXT NOT NULL",
    "valor": "DOUBLE PRECISION",
    "data_extracao": "TIMESTAMPTZ NOT NULL",
}
CHAVE_MENSAL = ["variavel_id", "nivel", "localidade_id", "periodo"]

TABELAS_PRATA = {
    fonte.nome: TabelaPrata(
        nome=fonte.tabela,
        colunas=COLUNAS_TRIMESTRAL if fonte.frequencia == "trimestral" else COLUNAS_MENSAL,
        chave=CHAVE_TRIMESTRAL if fonte.frequencia == "trimestral" else CHAVE_MENSAL,
    )
    for fonte in FONTES.values()
}
TABELA_PNADC = TABELAS_PRATA["pnadc"]


class Loader:
    """
    Responsável por persistir os dados: o dado bruto no MongoDB (camada
    bronze), o DataFrame tratado no NeonDB (camada prata, ou em SQLite/JSON
    local) e as tabelas derivadas em SQL (camada ouro).
    """

    def __init__(self):
        self.mongo_uri = require("MONGODB_URI", MONGODB_URI)
        self.client = MongoClient(self.mongo_uri, server_api=ServerApi("1"))
        self.sqlite_path = "data/ibge.db"
        self.sqlite_table = "pnadc"
        self.neon_uri = NEON_URI
        self.neon_table = NEON_TABLE

    def close(self) -> None:
        """Encerra a conexão com o MongoDB."""
        self.client.close()

    def load_json(self, path: str, data: Any) -> None:
        """
        Salva os dados em um arquivo JSON local, criando as pastas
        necessárias.

        Atributos:
            path: caminho do arquivo JSON de destino
            data: dados a serem gravados (qualquer estrutura serializável)
        """
        file_path = Path(path)
        file_path.parent.mkdir(parents=True, exist_ok=True)

        with file_path.open("w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=4)

    def load_mongo(
        self, data: list[dict], db_name: str, collection_name: str
    ) -> datetime:
        """
        Acrescenta o resultado da extração à coleção do MongoDB (camada
        bronze), marcando todos os documentos desta carga com o mesmo
        campo `data_extracao` (UTC). Cargas anteriores não são apagadas.
        Retorna a `data_extracao` usada.

        Atributos:
            data: lista de dicionários retornada pela API do IBGE
            db_name: nome do banco de dados no MongoDB
            collection_name: nome da coleção onde os documentos serão inseridos
        """
        if not data:
            raise ValueError("Nenhum dado para gravar no MongoDB")

        collection = self.client[db_name][collection_name]
        collection.create_index("data_extracao")

        # Precisão de milissegundos, que é a que o MongoDB armazena
        agora = datetime.now(timezone.utc)
        data_extracao = agora.replace(microsecond=agora.microsecond // 1000 * 1000)
        documentos = [{**doc, "data_extracao": data_extracao} for doc in data]
        collection.insert_many(documentos)

        print(
            f"{len(documentos)} documento(s) inseridos na coleção '{collection_name}' "
            f"(data_extracao={data_extracao.isoformat()})"
        )
        return data_extracao

    def load_sqlite(self, df: pd.DataFrame) -> None:
        """
        Salva o DataFrame transformado em uma tabela de um banco SQLite,
        substituindo a tabela caso ela já exista.

        Atributos:
            df: DataFrame já limpo e organizado (saída do Transformer)
        """
        Path(self.sqlite_path).parent.mkdir(parents=True, exist_ok=True)

        with sqlite3.connect(self.sqlite_path) as conn:
            df.to_sql(self.sqlite_table, conn, if_exists="replace", index=False)

        print(f"Dados salvos com sucesso na tabela '{self.sqlite_table}' do SQLite!")

    def _engine(self):
        """Cria um engine SQLAlchemy do NeonDB (quem chama dá `dispose`)."""
        return create_engine(require("NEON_URI", self.neon_uri))

    def load_neon(self, df: pd.DataFrame, tabela: TabelaPrata | None = None) -> int:
        """
        Grava o DataFrame transformado em uma tabela do NeonDB (PostgreSQL em
        nuvem) com carga idempotente (upsert): cria a tabela com chave
        primária se ela não existir, sobe os dados para uma tabela de
        staging e faz `INSERT ... ON CONFLICT DO UPDATE`. Rodar de novo
        atualiza as linhas existentes, sem duplicar. Retorna a quantidade
        de linhas gravadas.

        Atributos:
            df: DataFrame já limpo e organizado (saída do Transformer)
            tabela: tabela de destino (padrão: a tabela da PNADC, `pnadc`)
        """
        tabela = tabela or TABELA_PNADC
        colunas = list(tabela.colunas)
        faltando = set(colunas) - set(df.columns)
        if faltando:
            raise ValueError(f"DataFrame sem as colunas esperadas: {sorted(faltando)}")

        staging = f"{tabela.nome}_staging"
        chave = tabela.chave_sql
        lista = ", ".join(colunas)
        selecao = ", ".join(
            f"{c}::{tabela.colunas[c].replace(' NOT NULL', '')}" for c in colunas
        )
        atualizacao = ", ".join(
            f"{c} = EXCLUDED.{c}" for c in colunas if c not in tabela.chave
        )

        engine = self._engine()
        try:
            with engine.begin() as conn:  # tudo numa transação só
                conn.execute(
                    text(
                        f"CREATE TABLE IF NOT EXISTS {tabela.nome} (\n    {tabela.definicao},\n"
                        f"    PRIMARY KEY ({chave})\n)"
                    )
                )
                df[colunas].to_sql(
                    staging, conn, if_exists="replace", index=False,
                    method="multi", chunksize=1000,
                )
                conn.execute(
                    text(
                        f"INSERT INTO {tabela.nome} ({lista}) "
                        f"SELECT DISTINCT ON ({chave}) {selecao} FROM {staging} "
                        f"ON CONFLICT ({chave}) DO UPDATE SET {atualizacao}"
                    )
                )
                conn.execute(text(f"DROP TABLE {staging}"))
        finally:
            engine.dispose()

        print(f"{len(df)} registros gravados (upsert) na tabela '{tabela.nome}' do NeonDB!")
        return len(df)

    def count_neon(
        self, data_extracao: Any = None, tabela: TabelaPrata | str | None = None
    ) -> int:
        """
        Retorna a quantidade de registros de uma tabela no NeonDB. Se
        `data_extracao` for informada, conta só as linhas daquela carga.

        Atributos:
            data_extracao: instante da carga (datetime ou texto ISO), opcional
            tabela: tabela a contar, como `TabelaPrata` ou nome (padrão: `pnadc`)
        """
        nome = tabela.nome if isinstance(tabela, TabelaPrata) else (tabela or self.neon_table)
        sql = f"SELECT COUNT(*) FROM {nome}"
        params = {}
        if data_extracao is not None:
            sql += " WHERE data_extracao = :data_extracao"
            params["data_extracao"] = pd.Timestamp(data_extracao).to_pydatetime()

        engine = self._engine()
        try:
            with engine.connect() as conn:
                return conn.execute(text(sql), params).scalar_one()
        finally:
            engine.dispose()

    # ------------------------------------------------------------ camada ouro
    #
    # As duas tabelas abaixo não vêm da API: são calculadas em SQL a partir
    # das três tabelas da prata, e é nelas que está a análise do projeto.
    #
    #   poder_de_compra  renda real + inflação + desocupação e informalidade,
    #                    no mesmo registro (trimestre x localidade x sexo),
    #                    e, em Pernambuco, a renda real recalculada com a
    #                    inflação da RM do Recife em vez da do Brasil
    #   gap_genero       a diferença entre homens e mulheres, em R$ e em %,
    #                    derivada da tabela acima
    #
    # Ao contrário da prata, a ouro é reconstruída inteira a cada execução
    # (TRUNCATE + INSERT na mesma transação): ela é uma função das outras
    # tabelas, então recalcular é mais simples — e mais correto — do que
    # tentar atualizar linha por linha.

    OURO_PODER_COMPRA = {
        "periodo": "DATE NOT NULL",
        "ano": "INTEGER NOT NULL",
        "tri": "INTEGER NOT NULL",
        "nivel": "TEXT NOT NULL",
        "localidade_id": "INTEGER NOT NULL",
        "localidade": "TEXT NOT NULL",
        "regiao": "TEXT",
        "sexo": "TEXT NOT NULL",
        "renda_real": "DOUBLE PRECISION",
        "renda_corrente": "DOUBLE PRECISION",
        "ipca_indice": "DOUBLE PRECISION",
        "ipca_12m": "DOUBLE PRECISION",
        "renda_real_local": "DOUBLE PRECISION",
        "ipca_indice_local": "DOUBLE PRECISION",
        "ipca_12m_local": "DOUBLE PRECISION",
        "taxa_desocupacao": "DOUBLE PRECISION",
        "taxa_informalidade": "DOUBLE PRECISION",
        "atualizado_em": "TIMESTAMPTZ NOT NULL DEFAULT now()",
    }
    OURO_PODER_COMPRA_CHAVE = ["nivel", "localidade_id", "sexo", "periodo"]

    OURO_GAP_GENERO = {
        "periodo": "DATE NOT NULL",
        "ano": "INTEGER NOT NULL",
        "tri": "INTEGER NOT NULL",
        "nivel": "TEXT NOT NULL",
        "localidade_id": "INTEGER NOT NULL",
        "localidade": "TEXT NOT NULL",
        "regiao": "TEXT",
        "renda_homens": "DOUBLE PRECISION",
        "renda_mulheres": "DOUBLE PRECISION",
        "gap_reais": "DOUBLE PRECISION",
        "gap_percentual": "DOUBLE PRECISION",
        "desocupacao_homens": "DOUBLE PRECISION",
        "desocupacao_mulheres": "DOUBLE PRECISION",
        "informalidade_homens": "DOUBLE PRECISION",
        "informalidade_mulheres": "DOUBLE PRECISION",
        "atualizado_em": "TIMESTAMPTZ NOT NULL DEFAULT now()",
    }
    OURO_GAP_GENERO_CHAVE = ["nivel", "localidade_id", "periodo"]

    def _alteracoes(self, nome: str, colunas: dict[str, str]) -> list[str]:
        """
        Monta os ALTER TABLE que acrescentam colunas novas a uma tabela da
        ouro que já existe. O CREATE TABLE IF NOT EXISTS não altera tabela
        existente, então sem isto uma coluna nova (como as do IPCA local)
        só apareceria em banco novo.

        Atributos:
            nome: nome da tabela
            colunas: coluna -> tipo SQL
        """
        return [
            f"ALTER TABLE {nome} ADD COLUMN IF NOT EXISTS {coluna} "
            f"{tipo.replace(' NOT NULL', '')}"
            for coluna, tipo in colunas.items()
        ]

    def _ddl(self, nome: str, colunas: dict[str, str], chave: list[str]) -> str:
        """
        Monta o CREATE TABLE IF NOT EXISTS de uma tabela da camada ouro.

        Atributos:
            nome: nome da tabela
            colunas: coluna -> tipo SQL
            chave: colunas da chave primária
        """
        definicao = ",\n    ".join(f"{c} {t}" for c, t in colunas.items())
        return (
            f"CREATE TABLE IF NOT EXISTS {nome} (\n    {definicao},\n"
            f"    PRIMARY KEY ({', '.join(chave)})\n)"
        )

    # Renda e inflação no mesmo trimestre. O IPCA é mensal: o índice do
    # trimestre é a média dos três meses (só trimestres completos entram) e a
    # variação em 12 meses é a do último mês do trimestre.
    #
    # `renda_corrente` desfaz a deflação do IBGE: a série 5933 é publicada a
    # preços do fim da série, então multiplicá-la pela razão entre o índice do
    # trimestre e o índice do trimestre-base devolve o valor a preços
    # correntes da época — quanto a pessoa realmente recebia naquele
    # trimestre. É o cruzamento que exige as duas pesquisas juntas.
    #
    # `renda_real_local` responde "e se a conta fosse feita com a inflação
    # daqui?": pega a renda nominal reconstruída acima e a traz para os
    # preços do trimestre-base pelo IPCA da Região Metropolitana do Recife,
    # em vez do IPCA do Brasil que o IBGE usa. É preenchida só nas linhas de
    # Pernambuco, as únicas que esse índice representa. Comparar as duas
    # colunas mostra quanto do ganho real do estado a inflação local come.
    # Como os agregados regionais não publicam o número-índice, ele é
    # reconstruído aqui encadeando as variações mensais —
    # indice(t) = 100 x produto de (1 + variacao/100) até t —, o que em SQL
    # vira exp(soma dos logaritmos) sobre uma janela acumulada. Se faltar um
    # mês, o índice fica nulo dali para frente, em vez de tratar o mês que
    # falta como inflação zero e errar o resto da série em silêncio.
    SQL_PODER_COMPRA = """
        WITH ipca_mes AS (
            SELECT ano, mes,
                   MAX(valor) FILTER (WHERE variavel_id = :var_indice) AS indice,
                   MAX(valor) FILTER (WHERE variavel_id = :var_12m) AS var_12m
            FROM ipca
            GROUP BY ano, mes
        ),
        ipca_tri AS (
            SELECT ano,
                   (mes - 1) / 3 + 1 AS tri,
                   AVG(indice) AS ipca_indice,
                   MAX(var_12m) FILTER (WHERE mod(mes, 3) = 0) AS ipca_12m
            FROM ipca_mes
            GROUP BY ano, (mes - 1) / 3 + 1
            HAVING COUNT(indice) = 3
        ),
        -- IPCA da RM do Recife: só variação, sem número-índice publicado
        ipca_local_mes AS (
            SELECT ano, mes,
                   MAX(valor) FILTER (WHERE variavel_id = :var_local_mensal) AS var_mes,
                   MAX(valor) FILTER (WHERE variavel_id = :var_local_12m) AS var_12m
            FROM ipca_recife
            GROUP BY ano, mes
        ),
        ipca_local_indice AS (
            SELECT ano, mes, var_12m,
                   CASE WHEN COUNT(var_mes) OVER janela = COUNT(*) OVER janela
                        THEN 100 * exp(SUM(ln(1 + var_mes / 100)) OVER janela)
                   END AS indice
            FROM ipca_local_mes
            WINDOW janela AS (ORDER BY ano, mes)
        ),
        ipca_local_tri AS (
            SELECT ano,
                   (mes - 1) / 3 + 1 AS tri,
                   AVG(indice) AS ipca_indice,
                   MAX(var_12m) FILTER (WHERE mod(mes, 3) = 0) AS ipca_12m
            FROM ipca_local_indice
            GROUP BY ano, (mes - 1) / 3 + 1
            HAVING COUNT(indice) = 3
        ),
        renda AS (
            SELECT periodo, ano, tri, nivel, localidade_id, localidade, regiao,
                   sexo, valor AS renda_real
            FROM rendimento
            WHERE variavel_id = :var_renda
        ),
        -- trimestre a cujos preços a série real do IBGE está expressa:
        -- o último trimestre com renda divulgada
        trimestre_base AS (
            SELECT r.ano, r.tri FROM renda r
            WHERE r.renda_real IS NOT NULL
            ORDER BY r.periodo DESC LIMIT 1
        ),
        base_precos AS (
            SELECT t.ipca_indice FROM ipca_tri t
            WHERE (t.ano, t.tri) = (SELECT ano, tri FROM trimestre_base)
        ),
        base_precos_local AS (
            SELECT t.ipca_indice FROM ipca_local_tri t
            WHERE (t.ano, t.tri) = (SELECT ano, tri FROM trimestre_base)
        ),
        indicadores AS (
            SELECT periodo, nivel, localidade_id, sexo,
                   MAX(valor) FILTER (WHERE variavel_id = :var_desocupacao) AS taxa_desocupacao,
                   MAX(valor) FILTER (WHERE variavel_id = :var_informalidade) AS taxa_informalidade
            FROM pnadc
            GROUP BY periodo, nivel, localidade_id, sexo
        )
        INSERT INTO {tabela} (
            periodo, ano, tri, nivel, localidade_id, localidade, regiao, sexo,
            renda_real, renda_corrente, ipca_indice, ipca_12m,
            renda_real_local, ipca_indice_local, ipca_12m_local,
            taxa_desocupacao, taxa_informalidade
        )
        SELECT r.periodo, r.ano, r.tri, r.nivel, r.localidade_id, r.localidade,
               r.regiao, r.sexo,
               r.renda_real,
               r.renda_real * t.ipca_indice / (SELECT ipca_indice FROM base_precos),
               t.ipca_indice, t.ipca_12m,
               -- renda nominal (acima) trazida para os preços do
               -- trimestre-base pelo índice da RM do Recife
               CASE WHEN r.localidade_id = :uf_local AND r.nivel = :nivel_local
                    THEN r.renda_real
                         * t.ipca_indice / (SELECT ipca_indice FROM base_precos)
                         * (SELECT ipca_indice FROM base_precos_local) / l.ipca_indice
               END,
               CASE WHEN r.localidade_id = :uf_local AND r.nivel = :nivel_local
                    THEN l.ipca_indice END,
               CASE WHEN r.localidade_id = :uf_local AND r.nivel = :nivel_local
                    THEN l.ipca_12m END,
               i.taxa_desocupacao, i.taxa_informalidade
        FROM renda r
        LEFT JOIN ipca_tri t ON t.ano = r.ano AND t.tri = r.tri
        LEFT JOIN ipca_local_tri l ON l.ano = r.ano AND l.tri = r.tri
        LEFT JOIN indicadores i
               ON i.periodo = r.periodo AND i.nivel = r.nivel
              AND i.localidade_id = r.localidade_id AND i.sexo = r.sexo
    """

    # A diferença entre homens e mulheres, derivada da tabela anterior: em
    # reais, em percentual da renda dos homens e nas duas taxas da PNADC.
    SQL_GAP_GENERO = """
        WITH por_sexo AS (
            SELECT periodo, ano, tri, nivel, localidade_id, localidade, regiao,
                   MAX(renda_real) FILTER (WHERE sexo = 'Homens') AS renda_homens,
                   MAX(renda_real) FILTER (WHERE sexo = 'Mulheres') AS renda_mulheres,
                   MAX(taxa_desocupacao) FILTER (WHERE sexo = 'Homens') AS desocupacao_homens,
                   MAX(taxa_desocupacao) FILTER (WHERE sexo = 'Mulheres') AS desocupacao_mulheres,
                   MAX(taxa_informalidade) FILTER (WHERE sexo = 'Homens') AS informalidade_homens,
                   MAX(taxa_informalidade) FILTER (WHERE sexo = 'Mulheres') AS informalidade_mulheres
            FROM {origem}
            GROUP BY periodo, ano, tri, nivel, localidade_id, localidade, regiao
        )
        INSERT INTO {tabela} (
            periodo, ano, tri, nivel, localidade_id, localidade, regiao,
            renda_homens, renda_mulheres, gap_reais, gap_percentual,
            desocupacao_homens, desocupacao_mulheres,
            informalidade_homens, informalidade_mulheres
        )
        SELECT periodo, ano, tri, nivel, localidade_id, localidade, regiao,
               renda_homens, renda_mulheres,
               renda_homens - renda_mulheres,
               CASE WHEN renda_homens > 0
                    THEN (renda_homens - renda_mulheres) / renda_homens * 100
               END,
               desocupacao_homens, desocupacao_mulheres,
               informalidade_homens, informalidade_mulheres
        FROM por_sexo
    """

    def load_ouro(self) -> dict[str, int]:
        """
        Reconstrói a camada ouro no NeonDB a partir das quatro tabelas da
        prata e devolve quantas linhas cada tabela ficou com.

        Roda tudo em uma transação só: as tabelas são criadas se não
        existirem, esvaziadas e recalculadas pelas consultas
        `SQL_PODER_COMPRA` e `SQL_GAP_GENERO`. Como a segunda lê a primeira,
        a ordem importa.
        """
        poder = NEON_TABELA_PODER_COMPRA
        gap = NEON_TABELA_GAP_GENERO
        parametros = {
            "var_renda": RENDIMENTO_VARIAVEL_PRINCIPAL,
            "var_indice": IPCA_VARIAVEL_INDICE,
            "var_12m": IPCA_VARIAVEL_12_MESES,
            "var_local_mensal": IPCA_LOCAL_VARIAVEL_MENSAL,
            "var_local_12m": IPCA_LOCAL_VARIAVEL_12_MESES,
            "uf_local": IPCA_LOCAL_UF,
            # o nome do nível vem da própria API e é o que está gravado na prata
            "nivel_local": "Unidade da Federação",
            "var_desocupacao": 4099,
            "var_informalidade": 12466,
        }

        engine = self._engine()
        try:
            with engine.begin() as conn:
                conn.execute(text(self._ddl(poder, self.OURO_PODER_COMPRA, self.OURO_PODER_COMPRA_CHAVE)))
                conn.execute(text(self._ddl(gap, self.OURO_GAP_GENERO, self.OURO_GAP_GENERO_CHAVE)))
                for alteracao in (
                    self._alteracoes(poder, self.OURO_PODER_COMPRA)
                    + self._alteracoes(gap, self.OURO_GAP_GENERO)
                ):
                    conn.execute(text(alteracao))

                conn.execute(text(f"TRUNCATE {poder}"))
                conn.execute(text(self.SQL_PODER_COMPRA.format(tabela=poder)), parametros)

                conn.execute(text(f"TRUNCATE {gap}"))
                conn.execute(text(self.SQL_GAP_GENERO.format(tabela=gap, origem=poder)))

                totais = {
                    nome: conn.execute(text(f"SELECT COUNT(*) FROM {nome}")).scalar_one()
                    for nome in (poder, gap)
                }
        finally:
            engine.dispose()

        for nome, total in totais.items():
            print(f"Camada ouro: {total} linhas na tabela '{nome}' do NeonDB")
        return totais
