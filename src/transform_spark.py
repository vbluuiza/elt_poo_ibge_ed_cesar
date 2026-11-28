"""
Transformação dos dados do IBGE com Apache Spark (PySpark).

`SparkTransformer` herda de `Transformer` (`src/transform.py`) e reaproveita
dele as regras de negócio que não dependem do motor de cálculo (símbolos de
dado ausente do SIDRA, mapa de Grandes Regiões, colunas de cada frequência e
a contagem de registros brutos usada na validação), sobrescrevendo apenas o
método interno `_transformar`. Como os atalhos públicos (`transform_pnadc`,
`transform_rendimento`, `transform_ipca` e `transformar`) chamam esse método,
as três fontes do projeto passam a rodar em Spark sem nenhum código a mais.

O contrato público é o mesmo do `Transformer`: recebe o JSON bruto da API do
IBGE (o mesmo que está na camada bronze do MongoDB) e devolve um DataFrame
pandas pronto para `Loader.load_neon`. Assim, trocar o engine não exige
mudança nenhuma no Extract, no Load, no `main.py` ou na DAG do Airflow.
"""

import os
import sys

import pandas as pd
from pyspark.sql import Column
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.config import SPARK_UI
from src.transform import Transformer


class SparkTransformer(Transformer):
    """
    Versão em Spark da transformação: faz o mesmo trabalho do `Transformer`
    em pandas, mas com DataFrames distribuídos (`explode` das listas e dos
    mapas aninhados do JSON do IBGE, em vez de laços em Python).
    """

    # Esquema explícito do JSON do IBGE. É declarado em vez de inferido
    # porque `serie` (período -> valor) e `categoria` (código -> nome) são
    # mapas de chaves dinâmicas: a inferência os leria como structs e
    # perderia períodos/categorias que não aparecem no primeiro documento.
    ESQUEMA_IBGE = StructType(
        [
            StructField("id", StringType()),
            StructField("variavel", StringType()),
            StructField("unidade", StringType()),
            StructField(
                "resultados",
                ArrayType(
                    StructType(
                        [
                            StructField(
                                "classificacoes",
                                ArrayType(
                                    StructType(
                                        [
                                            StructField("id", StringType()),
                                            StructField("nome", StringType()),
                                            StructField(
                                                "categoria",
                                                MapType(StringType(), StringType()),
                                            ),
                                        ]
                                    )
                                ),
                            ),
                            StructField(
                                "series",
                                ArrayType(
                                    StructType(
                                        [
                                            StructField(
                                                "localidade",
                                                StructType(
                                                    [
                                                        StructField("id", StringType()),
                                                        StructField(
                                                            "nivel",
                                                            StructType(
                                                                [
                                                                    StructField("id", StringType()),
                                                                    StructField("nome", StringType()),
                                                                ]
                                                            ),
                                                        ),
                                                        StructField("nome", StringType()),
                                                    ]
                                                ),
                                            ),
                                            StructField(
                                                "serie",
                                                MapType(StringType(), StringType()),
                                            ),
                                        ]
                                    )
                                ),
                            ),
                        ]
                    )
                ),
            ),
            StructField("data_extracao", TimestampType()),
        ]
    )

    def __init__(
        self,
        app_name: str = "ibge-pnadc-transform",
        master: str = "local[*]",
        shuffle_partitions: int = 8,
    ):
        """
        Guarda a configuração da sessão Spark, sem abri-la ainda.

        Atributos:
            app_name: nome da aplicação que aparece na UI do Spark
            master: cluster de execução (`local[*]` usa todos os núcleos da máquina)
            shuffle_partitions: partições de shuffle (o padrão do Spark, 200, é
                exagerado para o volume desta série e só gera overhead)
        """
        self.app_name = app_name
        self.master = master
        self.shuffle_partitions = shuffle_partitions
        self.time_zone = "UTC"
        self.log_level = "WARN"
        self.ui_enabled = SPARK_UI
        self._spark: SparkSession | None = None

    @property
    def spark(self) -> SparkSession:
        """Sessão Spark do transformador, criada na primeira vez que é usada."""
        if self._spark is None:
            # O worker do Spark tem de usar o mesmo Python do driver (o do
            # ambiente virtual do projeto), senão a sessão falha com
            # PYTHON_VERSION_MISMATCH.
            os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
            os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

            self._spark = (
                SparkSession.builder.appName(self.app_name)
                .master(self.master)
                .config("spark.sql.shuffle.partitions", self.shuffle_partitions)
                .config("spark.sql.session.timeZone", self.time_zone)
                .config("spark.ui.enabled", self.ui_enabled)
                .getOrCreate()
            )
            self._spark.sparkContext.setLogLevel(self.log_level)
        return self._spark

    def stop(self) -> None:
        """Encerra a sessão Spark, se ela tiver sido aberta."""
        if self._spark is not None:
            self._spark.stop()
            self._spark = None

    def _ler_bruto(self, data: list[dict]) -> SparkDataFrame:
        """
        Cria o DataFrame Spark do dado bruto, usando `ESQUEMA_IBGE`.

        Atributos:
            data: lista de dicionários no formato retornado pela API do IBGE
                (com ou sem o campo `data_extracao` da camada bronze)
        """
        campos = [campo.name for campo in self.ESQUEMA_IBGE.fields]
        registros = [{campo: doc.get(campo) for campo in campos} for doc in data]
        return self.spark.createDataFrame(registros, schema=self.ESQUEMA_IBGE)

    def _coluna_valor(self, valor: Column) -> Column:
        """
        Expressão que converte o valor textual do SIDRA em número: símbolos de
        dado ausente viram nulo e `-` (zero absoluto) vira 0.

        Atributos:
            valor: coluna com o valor como veio da API (ex.: "8.3", "...", "-")
        """
        limpo = F.trim(valor)
        return (
            F.when(limpo.isNull() | limpo.isin(*self.VALORES_AUSENTES), F.lit(None))
            .when(limpo == self.VALOR_ZERO_ABSOLUTO, F.lit(0.0))
            .otherwise(limpo.cast("double"))
        )

    def _coluna_regiao(self, nivel_id: Column, nome: Column, localidade_id: Column) -> Column:
        """
        Expressão que devolve a Grande Região de uma localidade: o próprio nome,
        se ela já for uma região; a região da UF, pelo primeiro dígito do código
        IBGE; ou nulo (Brasil).

        Atributos:
            nivel_id: coluna com o id do nível territorial (N1, N2, N3)
            nome: coluna com o nome da localidade
            localidade_id: coluna com o código IBGE da localidade
        """
        mapa = F.create_map(
            *[item for par in self.REGIOES.items() for item in (F.lit(par[0]), F.lit(par[1]))]
        )
        return (
            F.when(nivel_id == "N2", nome)
            .when(nivel_id == "N3", mapa[F.substring(localidade_id, 1, 1)])
            .otherwise(F.lit(None).cast(StringType()))
        )

    def _longo(self, bruto: SparkDataFrame, com_classificacao: bool) -> SparkDataFrame:
        """
        Achata o JSON aninhado do IBGE em formato longo, só com `explode`.

        Explode `resultados`, as `classificacoes`, os valores do mapa
        `categoria`, as `series` e o mapa `serie` — sem nenhum índice fixo,
        para que nenhuma categoria da classificação (Total, Homens,
        Mulheres), nenhuma localidade e nenhum período seja descartado.

        Atributos:
            bruto: DataFrame Spark do dado bruto (saída de `_ler_bruto`)
            com_classificacao: se o agregado tem classificação a explodir
                (a PNADC tem Sexo; o IPCA não tem nenhuma)
        """
        base = bruto.select(
            F.col("id").cast("int").alias("variavel_id"),
            "variavel",
            # a API devolve unidade vazia em algumas variáveis (ex.: 12466)
            F.when(F.length(F.trim(F.col("unidade"))) == 0, F.lit(None))
            .otherwise(F.col("unidade"))
            .alias("unidade"),
            "data_extracao",
            F.explode("resultados").alias("resultado"),
        )

        if com_classificacao:
            base = base.select(
                "*", F.explode("resultado.classificacoes").alias("classificacao")
            # explode (e não o primeiro valor do mapa): se uma classificação
            # trouxer mais de uma categoria, as linhas se multiplicam e a
            # validação de contagem no fim acusa, em vez de descartar dado
            ).select(
                "*", F.explode(F.map_values("classificacao.categoria")).alias("sexo")
            )

        return base.select(
            "*", F.explode("resultado.series").alias("serie_obj")
        ).select(
            "*", F.explode("serie_obj.serie").alias("periodo_bruto", "valor_bruto")
        )

    def _transformar(self, data: list[dict], frequencia: str) -> pd.DataFrame:
        """
        Versão em Spark de `Transformer._transformar`: mesma entrada (o JSON
        bruto da API, como está na camada bronze), mesmas colunas e mesma
        validação de contagem, mas com DataFrames distribuídos em lugar de
        laços em Python.

        Por sobrescrever só este método, os atalhos herdados do
        `Transformer` (`transform_pnadc`, `transform_rendimento`,
        `transform_ipca` e `transformar`) já passam a rodar em Spark.

        Atributos:
            data: lista de dicionários no formato retornado pela API do
                IBGE (o mesmo salvo por `Loader.load_mongo`)
            frequencia: "trimestral" (período AAAATT) ou "mensal" (AAAAMM)
        """
        colunas = self.colunas_de(frequencia)
        trimestral = frequencia == "trimestral"

        # sem classificação não há coluna `sexo` a explodir (caso do IPCA)
        longo = self._longo(self._ler_bruto(data), com_classificacao="sexo" in colunas)

        # AAAATT -> primeiro mês do trimestre; AAAAMM -> o próprio mês
        unidade_periodo = "tri" if trimestral else "mes"
        mes = (
            (F.col("tri") - 1) * 3 + 1 if trimestral else F.col("mes")
        )

        final = (
            longo.withColumn("ano", F.col("periodo_bruto").substr(1, 4).cast("int"))
            .withColumn(unidade_periodo, F.col("periodo_bruto").substr(5, 2).cast("int"))
            .withColumn("periodo", F.make_date(F.col("ano"), mes, F.lit(1)))
            .withColumn("nivel", F.col("serie_obj.localidade.nivel.nome"))
            .withColumn("localidade_id", F.col("serie_obj.localidade.id").cast("int"))
            .withColumn("localidade", F.col("serie_obj.localidade.nome"))
            .withColumn(
                "regiao",
                self._coluna_regiao(
                    F.col("serie_obj.localidade.nivel.id"),
                    F.col("serie_obj.localidade.nome"),
                    F.col("serie_obj.localidade.id"),
                ),
            )
            .withColumn("valor", self._coluna_valor(F.col("valor_bruto")))
            .select(*colunas)
        )

        df = final.toPandas()
        df["periodo"] = pd.to_datetime(df["periodo"])
        df["data_extracao"] = pd.to_datetime(df["data_extracao"], utc=True)

        esperado = self.contar_registros_brutos(data)
        if len(df) != esperado:
            raise ValueError(
                f"Transformação gerou {len(df)} linhas, mas o dado bruto tem {esperado}"
            )

        print(
            f"Dados transformados com Spark {self.spark.version}: {len(df)} registros "
            f"({df['valor'].isna().sum()} sem valor, gravados como nulo)"
        )
        return df
