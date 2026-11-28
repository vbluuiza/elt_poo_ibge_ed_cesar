"""
Transformação dos dados extraídos da API do IBGE, com pandas.

`Transformer` trata as três fontes do projeto. A travessia do JSON é a mesma
para todas (é o formato da API, não da pesquisa); o que muda é a frequência
da série — trimestral na PNAD Contínua (período AAAATT) e mensal no IPCA
(período AAAAMM) — e o fato de o IPCA não ter classificação, o que faz a
tabela dele não ter a coluna `sexo`.
"""

import numpy as np
import pandas as pd


class Transformer:
    """
    Responsável por transformar os dados extraídos, deixando-os prontos
    para carga em um banco relacional (NeonDB).
    """

    # Símbolos especiais do SIDRA/IBGE que indicam ausência de valor numérico:
    #   ".."  -> não se aplica
    #   "..." -> dado não disponível
    #   "X"   -> dado omitido para evitar identificação do informante
    # O símbolo "-" NÃO entra aqui: no SIDRA ele significa zero absoluto
    # (não resultante de arredondamento), então é convertido para 0.
    VALORES_AUSENTES = {"", "..", "...", "X"}
    VALOR_ZERO_ABSOLUTO = "-"

    # O primeiro dígito do código IBGE de uma UF indica a Grande Região
    REGIOES = {
        "1": "Norte",
        "2": "Nordeste",
        "3": "Sudeste",
        "4": "Sul",
        "5": "Centro-Oeste",
    }

    # Colunas (e a ordem delas) de cada tipo de série. A trimestral é a das
    # duas fontes da PNAD Contínua; a mensal é a do IPCA, que não tem
    # classificação de sexo e cobre só o Brasil.
    COLUNAS_TRIMESTRAL = [
        "periodo",
        "variavel_id",
        "variavel",
        "unidade",
        "sexo",
        "nivel",
        "localidade_id",
        "localidade",
        "regiao",
        "valor",
        "data_extracao",
        "ano",
        "tri",
    ]
    COLUNAS_MENSAL = [
        "periodo",
        "variavel_id",
        "variavel",
        "unidade",
        "nivel",
        "localidade_id",
        "localidade",
        "valor",
        "data_extracao",
        "ano",
        "mes",
    ]
    FREQUENCIAS = {"trimestral": COLUNAS_TRIMESTRAL, "mensal": COLUNAS_MENSAL}

    def colunas_de(self, frequencia: str) -> list[str]:
        """
        Devolve as colunas da tabela final de uma frequência.

        Atributos:
            frequencia: "trimestral" ou "mensal"
        """
        if frequencia not in self.FREQUENCIAS:
            raise ValueError(
                f"Frequência inválida: '{frequencia}' (use {list(self.FREQUENCIAS)})"
            )
        return self.FREQUENCIAS[frequencia]

    def contar_registros_brutos(self, data: list[dict]) -> int:
        """
        Conta quantos pares (série, período) existem no dado bruto, para
        comparar com a quantidade de linhas da tabela final.

        Atributos:
            data: lista de dicionários no formato retornado pela API do IBGE
        """
        return sum(
            len(serie["serie"])
            for variavel in data
            for resultado in variavel["resultados"]
            for serie in resultado["series"]
        )

    def _converter_valor(self, valor: str | None) -> float:
        """
        Converte um valor textual do SIDRA em float, devolvendo NaN para os
        símbolos de dado ausente.

        Atributos:
            valor: valor como veio da API (ex.: "8.3", "...", "-")
        """
        if valor is None or valor.strip() in self.VALORES_AUSENTES:
            return np.nan
        if valor.strip() == self.VALOR_ZERO_ABSOLUTO:
            return 0.0
        return float(valor)

    def _regiao(self, localidade: dict) -> str | None:
        """
        Devolve a Grande Região de uma localidade: o próprio nome, se ela já
        for uma região; a região da UF, pelo código IBGE; ou None (Brasil).

        Atributos:
            localidade: dicionário `localidade` de uma série da API
        """
        nivel = localidade["nivel"]["id"]
        if nivel == "N2":
            return localidade["nome"]
        if nivel == "N3":
            return self.REGIOES.get(str(localidade["id"])[0])
        return None

    def _linhas(self, data: list[dict]) -> list[dict]:
        """
        Achata o JSON da API em uma lista de linhas (formato longo).

        Percorre todos os itens das listas `data`, `resultados` e `series`
        (sem índices fixos), para que nenhuma categoria da classificação
        (ex.: Total, Homens e Mulheres) seja descartada. Agregados sem
        classificação, como o do IPCA, simplesmente não geram a coluna.

        Atributos:
            data: lista de dicionários no formato retornado pela API do IBGE
        """
        linhas = []
        for variavel in data:
            for resultado in variavel["resultados"]:
                categorias = {
                    classificacao["nome"].lower(): nome_categoria
                    for classificacao in resultado["classificacoes"]
                    for nome_categoria in classificacao["categoria"].values()
                }
                for serie in resultado["series"]:
                    localidade = serie["localidade"]
                    regiao = self._regiao(localidade)
                    for periodo, valor in serie["serie"].items():
                        linhas.append(
                            {
                                "periodo": periodo,
                                "variavel_id": int(variavel["id"]),
                                "variavel": variavel["variavel"],
                                # a API devolve unidade vazia em algumas variáveis (ex.: 12466)
                                "unidade": variavel.get("unidade") or None,
                                **categorias,
                                "nivel": localidade["nivel"]["nome"],
                                "localidade_id": int(localidade["id"]),
                                "localidade": localidade["nome"],
                                "regiao": regiao,
                                "valor": self._converter_valor(valor),
                                "data_extracao": variavel.get("data_extracao"),
                            }
                        )
        return linhas

    def _transformar(self, data: list[dict], frequencia: str) -> pd.DataFrame:
        """
        Converte o resultado bruto da API em um DataFrame com uma linha por
        variável, categoria, localidade e período, pronto para carga no
        NeonDB, e confere a quantidade de linhas contra o dado bruto.

        Atributos:
            data: lista de dicionários no formato retornado pela API do
                IBGE (o mesmo salvo por `Loader.load_mongo`)
            frequencia: "trimestral" (período AAAATT) ou "mensal" (AAAAMM)
        """
        colunas = self.colunas_de(frequencia)
        df = pd.DataFrame(self._linhas(data))

        df["ano"] = df["periodo"].str[:4].astype(int)
        if frequencia == "trimestral":
            df["tri"] = df["periodo"].str[4:6].astype(int)
            df["periodo"] = pd.PeriodIndex.from_fields(
                year=df["ano"], quarter=df["tri"], freq="Q"
            ).to_timestamp()
        else:
            df["mes"] = df["periodo"].str[4:6].astype(int)
            df["periodo"] = pd.to_datetime(
                dict(year=df["ano"], month=df["mes"], day=1)
            )
        df["data_extracao"] = pd.to_datetime(df["data_extracao"], utc=True)
        df = df[colunas]

        esperado = self.contar_registros_brutos(data)
        if len(df) != esperado:
            raise ValueError(
                f"Transformação gerou {len(df)} linhas, mas o dado bruto tem {esperado}"
            )

        print(
            f"Dados transformados com sucesso: {len(df)} registros "
            f"({df['valor'].isna().sum()} sem valor, gravados como nulo)"
        )
        return df

    def transform_pnadc(self, data: list[dict]) -> pd.DataFrame:
        """
        Transforma o bruto do agregado 4093 (desocupação, ocupação e
        informalidade, por sexo e localidade, trimestral).

        Atributos:
            data: lista de dicionários no formato retornado pela API do IBGE
        """
        return self._transformar(data, "trimestral")

    def transform_rendimento(self, data: list[dict]) -> pd.DataFrame:
        """
        Transforma o bruto do agregado 5436 (rendimento médio mensal real,
        por sexo e localidade, trimestral).

        O formato de saída é o mesmo do `transform_pnadc` — mesma chave e
        mesmas colunas —, porque é o que permite cruzar renda e desocupação
        na camada ouro.

        Atributos:
            data: lista de dicionários no formato retornado pela API do IBGE
        """
        return self._transformar(data, "trimestral")

    def transform_ipca(self, data: list[dict]) -> pd.DataFrame:
        """
        Transforma o bruto do agregado 1737 (IPCA, mensal, Brasil).

        Diferente das outras duas fontes, o período vem no formato AAAAMM e
        o agregado não tem classificação: a tabela sai com a coluna `mes`
        em lugar de `tri` e sem a coluna `sexo`.

        Atributos:
            data: lista de dicionários no formato retornado pela API do IBGE
        """
        return self._transformar(data, "mensal")

    def transformar(self, fonte, data: list[dict]) -> pd.DataFrame:
        """
        Transforma o bruto de uma fonte do registro `FONTES`, escolhendo o
        método pela frequência dela. É o que permite ao `main.py` e à DAG
        tratarem as três fontes no mesmo laço.

        Atributos:
            fonte: objeto `Fonte` de `src/config.py`
            data: lista de dicionários no formato retornado pela API do IBGE
        """
        if fonte.frequencia == "mensal":
            return self.transform_ipca(data)
        return self._transformar(data, "trimestral")
