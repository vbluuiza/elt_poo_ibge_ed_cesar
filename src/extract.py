import requests
from pymongo import DESCENDING, MongoClient
from pymongo.server_api import ServerApi

from src.config import (
    IPCA_LOCAL_CLASSIFICACAO,
    IPCA_LOCAL_LOCALIDADE,
    IPCA_LOCAL_SEGMENTOS,
    MONGODB_URI,
    Fonte,
    get_fonte,
    require,
)


class Extract:
    """
    Responsável por extrair dados de agregados da API de agregados do
    IBGE (SIDRA). O método `agregado` é genérico e serve para qualquer
    agregado; `pnadc`, `rendimento` e `ipca` são atalhos já configurados
    para as três fontes do projeto, e `por_fonte` escolhe entre eles a
    partir do registro `FONTES` de `src/config.py`.
    """

    UFS = {
        11: "Rondônia",
        12: "Acre",
        13: "Amazonas",
        14: "Roraima",
        15: "Pará",
        16: "Amapá",
        17: "Tocantins",
        21: "Maranhão",
        22: "Piauí",
        23: "Ceará",
        24: "Rio Grande do Norte",
        25: "Paraíba",
        26: "Pernambuco",
        27: "Alagoas",
        28: "Sergipe",
        29: "Bahia",
        31: "Minas Gerais",
        32: "Espírito Santo",
        33: "Rio de Janeiro",
        35: "São Paulo",
        41: "Paraná",
        42: "Santa Catarina",
        43: "Rio Grande do Sul",
        50: "Mato Grosso do Sul",
        51: "Mato Grosso",
        52: "Goiás",
        53: "Distrito Federal",
    }

    VARIAVEIS_PNADC = {
        1641: "Pessoas de 14 anos ou mais de idade",
        4087: "Coeficiente de variação - Pessoas de 14 anos ou mais de idade",
        4104: "Distribuição percentual das pessoas de 14 anos ou mais de idade",
        4105: "Coeficiente de variação - Distribuição percentual das pessoas de 14 anos ou mais de idade",
        4088: "Pessoas de 14 anos ou mais de idade, na força de trabalho, na semana de referência",
        4089: "Coeficiente de variação - Pessoas de 14 anos ou mais de idade, na força de trabalho",
        4106: "Distribuição percentual das pessoas de 14 anos ou mais de idade, na força de trabalho",
        4107: "Coeficiente de variação - Distribuição percentual das pessoas de 14 anos ou mais de idade, na força de trabalho",
        4090: "Pessoas de 14 anos ou mais de idade ocupadas na semana de referência",
        4091: "Coeficiente de variação - Pessoas de 14 anos ou mais de idade ocupadas",
        4108: "Distribuição percentual das pessoas de 14 anos ou mais de idade ocupadas",
        4109: "Coeficiente de variação - Distribuição percentual das pessoas de 14 anos ou mais de idade ocupadas",
        4092: "Pessoas de 14 anos ou mais de idade, desocupadas na semana de referência",
        4093: "Coeficiente de variação - Pessoas de 14 anos ou mais de idade, desocupadas",
        4110: "Distribuição percentual das pessoas de 14 anos ou mais de idade, desocupadas",
        4111: "Coeficiente de variação - Distribuição percentual das pessoas de 14 anos ou mais de idade, desocupadas",
        4094: "Pessoas de 14 anos ou mais de idade, fora da força de trabalho",
        4095: "Coeficiente de variação - Pessoas de 14 anos ou mais de idade, fora da força de trabalho",
        4112: "Distribuição percentual das pessoas de 14 anos ou mais de idade, fora da força de trabalho",
        4113: "Coeficiente de variação - Distribuição percentual das pessoas de 14 anos ou mais de idade, fora da força de trabalho",
        4096: "Taxa de participação na força de trabalho",
        4100: "Coeficiente de variação - Taxa de participação na força de trabalho",
        4097: "Nível da ocupação",
        4101: "Coeficiente de variação - Nível da ocupação",
        4098: "Nível da desocupação",
        4102: "Coeficiente de variação - Nível de desocupação",
        4099: "Taxa de desocupação",
        4103: "Coeficiente de variação - Taxa de desocupação",
        12466: "Taxa de informalidade das pessoas de 14 anos ou mais de idade ocupadas",
        12467: "Coeficiente de variação - Taxa de informalidade das pessoas ocupadas",
        4723: "Pessoas de 14 anos ou mais de idade ocupadas, em situação de informalidade",
        4724: "Coeficiente de variação - Pessoas de 14 anos ou mais de idade ocupadas, em situação de informalidade",
        4726: "Distribuição percentual das pessoas de 14 anos ou mais de idade ocupadas, em situação de informalidade",
        4774: "Coeficiente de variação - Distribuição percentual das pessoas ocupadas, em situação de informalidade",
    }

    # Agregado 5436: rendimento médio mensal real, por sexo (fonte 2)
    VARIAVEIS_RENDIMENTO = {
        5932: "Rendimento médio real, habitualmente recebido no trabalho principal",
        5940: "Coeficiente de variação - Rendimento real habitual no trabalho principal",
        5933: "Rendimento médio real, habitualmente recebido em todos os trabalhos",
        5941: "Coeficiente de variação - Rendimento real habitual em todos os trabalhos",
        5934: "Rendimento médio real, efetivamente recebido no trabalho principal",
        5942: "Coeficiente de variação - Rendimento real efetivo no trabalho principal",
        5935: "Rendimento médio real, efetivamente recebido em todos os trabalhos",
        5943: "Coeficiente de variação - Rendimento real efetivo em todos os trabalhos",
    }

    # Agregado 1737: IPCA (fonte 3). Mensal, só Brasil e sem classificação.
    VARIAVEIS_IPCA = {
        2266: "IPCA - Número-índice (base: dezembro de 1993 = 100)",
        63: "IPCA - Variação mensal",
        2263: "IPCA - Variação acumulada em 3 meses",
        2264: "IPCA - Variação acumulada em 6 meses",
        69: "IPCA - Variação acumulada no ano",
        2265: "IPCA - Variação acumulada em 12 meses",
    }

    # Agregados 1419 e 7060: IPCA por região metropolitana (fonte 4). Os
    # dois têm os mesmos códigos de variável; o que muda é o período
    # coberto. Nenhum dos dois publica o número-índice.
    VARIAVEIS_IPCA_LOCAL = {
        63: "IPCA - Variação mensal",
        69: "IPCA - Variação acumulada no ano",
        2265: "IPCA - Variação acumulada em 12 meses",
        66: "IPCA - Peso mensal",
    }

    NIVEIS_TERRITORIAIS = {
        "N1": "Brasil",
        "N2": "Grande Região",
        "N3": "Unidade da Federação",
        "N6": "Município",
        "N7": "Região Metropolitana",
    }

    def __init__(self):
        self.base_url = "https://servicodados.ibge.gov.br/api/v3/agregados"
        self.agregado_pnadc = 4093
        self.agregado_rendimento = 5436
        self.agregado_ipca = 1737
        self.segmentos_ipca_local = IPCA_LOCAL_SEGMENTOS
        self.periodo_inicio_padrao = "201201"
        self.periodo_fim_padrao = "202602"
        # Fim da série mensal do IPCA: vai além do último trimestre fechado
        # da PNADC, porque o IPCA é divulgado todo mês
        self.periodo_fim_mensal_padrao = "202612"
        self.classificacao_padrao = "2[all]"
        self.mongo_uri = require("MONGODB_URI", MONGODB_URI)
        self.client = MongoClient(self.mongo_uri, server_api=ServerApi("1"))

    def _validar_variaveis(
        self, variaveis: list[int], catalogo: dict[int, str], agregado_id: int
    ) -> None:
        """
        Confere se os códigos pedidos existem no agregado, para o erro
        aparecer aqui e não como uma resposta vazia da API.

        Atributos:
            variaveis: códigos pedidos pelo chamador
            catalogo: códigos conhecidos do agregado (ex.: `VARIAVEIS_PNADC`)
            agregado_id: código do agregado, usado na mensagem de erro
        """
        invalidas = [v for v in variaveis if v not in catalogo]
        if invalidas:
            raise ValueError(
                f"Código(s) de variável inválido(s) para o agregado {agregado_id}: {invalidas}"
            )

    def _localidades(self, niveis: list[str]) -> str:
        """
        Monta o filtro de localidades da API a partir dos níveis territoriais.

        Atributos:
            niveis: níveis territoriais (ex.: ["N1", "N2", "N3"])
        """
        invalidos = [n for n in niveis if n not in self.NIVEIS_TERRITORIAIS]
        if invalidos:
            raise ValueError(f"Nível territorial inválido: {invalidos}")
        return "|".join(f"{n}[all]" for n in niveis)

    def close(self) -> None:
        """Encerra a conexão com o MongoDB."""
        self.client.close()

    def extract_collection_from_mongo(
        self, db_name: str, collection_name: str
    ) -> list[dict]:
        """
        Recupera do MongoDB Atlas os documentos brutos da carga mais
        recente (maior `data_extracao`), para servirem de entrada da
        transformação. Cargas anteriores continuam gravadas na coleção
        (camada bronze), mas não são lidas.

        Atributos:
            db_name: nome do banco de dados no MongoDB
            collection_name: nome da coleção a ser lida
        """
        collection = self.client[db_name][collection_name]

        mais_recente = collection.find_one(
            {"data_extracao": {"$exists": True}},
            {"data_extracao": 1},
            sort=[("data_extracao", DESCENDING)],
        )
        if mais_recente is None:
            raise ValueError(
                f"Nenhuma carga com 'data_extracao' na coleção '{collection_name}'"
            )

        return list(
            collection.find(
                {"data_extracao": mais_recente["data_extracao"]}, {"_id": 0}
            )
        )

    def agregado(
        self,
        agregado_id: int,
        variaveis: list[int],
        localidades: str,
        periodo_inicio: str,
        periodo_fim: str,
        classificacao: str | None = None,
    ) -> list[dict]:
        """
        Busca, na API de agregados do IBGE, a série histórica de uma ou
        mais variáveis de um agregado (tabela) qualquer.

        Atributos:
            agregado_id: código do agregado (tabela) do IBGE
            variaveis: códigos das variáveis do agregado
            localidades: filtro de localidades da API (ex.: "N1[all]|N3[26]")
            periodo_inicio: início do período da série, no formato AAAAMM
            periodo_fim: fim do período da série, no formato AAAAMM
            classificacao: classificação/categoria da consulta (ex.: "2[all]"
                para todas as categorias de sexo). `None` consulta o agregado
                sem classificação, como exige o IPCA, que não tem nenhuma.
        """
        codigos = "|".join(str(v) for v in variaveis)
        params = {"localidades": localidades}
        if classificacao is not None:
            params["classificacao"] = classificacao

        url = f"{self.base_url}/{agregado_id}/periodos/{periodo_inicio}-{periodo_fim}/variaveis/{codigos}"
        response = requests.get(url, params=params, timeout=120)
        response.raise_for_status()

        return response.json()

    def pnadc(
        self,
        variaveis: list[int],
        niveis: list[str] | None = None,
        estado: int | None = None,
        periodo_inicio: str | None = None,
        periodo_fim: str | None = None,
    ) -> list[dict]:
        """
        Busca, no agregado da PNAD Contínua, a série histórica de uma ou
        mais variáveis, por sexo, em um período (por padrão, o definido em
        `self.periodo_inicio_padrao` e `self.periodo_fim_padrao`).

        Atributos:
            variaveis: códigos das variáveis do agregado (ver `Extract.VARIAVEIS_PNADC`)
            niveis: níveis territoriais com todas as localidades
                (ex.: ["N1", "N2", "N3"] = Brasil, Grandes Regiões e UFs)
            estado: alternativa a `niveis`; código IBGE de uma única UF (ver `Extract.UFS`)
            periodo_inicio: início do período da série, no formato AAAAMM
            periodo_fim: fim do período da série, no formato AAAAMM
        """
        self._validar_variaveis(variaveis, self.VARIAVEIS_PNADC, self.agregado_pnadc)

        if estado is not None:
            if estado not in self.UFS:
                raise ValueError(f"Código de UF inválido: {estado}")
            localidades = f"N3[{estado}]"
        else:
            localidades = self._localidades(niveis or ["N3"])

        return self.agregado(
            agregado_id=self.agregado_pnadc,
            variaveis=variaveis,
            localidades=localidades,
            periodo_inicio=periodo_inicio or self.periodo_inicio_padrao,
            periodo_fim=periodo_fim or self.periodo_fim_padrao,
            classificacao=self.classificacao_padrao,
        )

    def rendimento(
        self,
        variaveis: list[int],
        niveis: list[str] | None = None,
        periodo_inicio: str | None = None,
        periodo_fim: str | None = None,
    ) -> list[dict]:
        """
        Busca, no agregado 5436 da PNAD Contínua, a série histórica do
        rendimento médio mensal real, por sexo.

        O agregado tem a mesma periodicidade (trimestral), as mesmas
        localidades e a mesma classificação de sexo do agregado 4093, o que
        permite cruzar renda com desocupação e informalidade sem nenhuma
        conversão de chave.

        Atributos:
            variaveis: códigos das variáveis (ver `Extract.VARIAVEIS_RENDIMENTO`)
            niveis: níveis territoriais com todas as localidades
            periodo_inicio: início do período da série, no formato AAAAMM
            periodo_fim: fim do período da série, no formato AAAAMM
        """
        self._validar_variaveis(
            variaveis, self.VARIAVEIS_RENDIMENTO, self.agregado_rendimento
        )

        return self.agregado(
            agregado_id=self.agregado_rendimento,
            variaveis=variaveis,
            localidades=self._localidades(niveis or ["N1", "N2", "N3"]),
            periodo_inicio=periodo_inicio or self.periodo_inicio_padrao,
            periodo_fim=periodo_fim or self.periodo_fim_padrao,
            classificacao=self.classificacao_padrao,
        )

    def ipca(
        self,
        variaveis: list[int],
        periodo_inicio: str | None = None,
        periodo_fim: str | None = None,
    ) -> list[dict]:
        """
        Busca, no agregado 1737, a série mensal do IPCA para o Brasil.

        É a fonte de preços do projeto, e a única com periodicidade mensal:
        o período vem no formato AAAAMM e o agregado não tem classificação,
        então a consulta é feita sem o parâmetro `classificacao`.

        Atributos:
            variaveis: códigos das variáveis (ver `Extract.VARIAVEIS_IPCA`)
            periodo_inicio: início do período da série, no formato AAAAMM
            periodo_fim: fim do período da série, no formato AAAAMM
        """
        self._validar_variaveis(variaveis, self.VARIAVEIS_IPCA, self.agregado_ipca)

        return self.agregado(
            agregado_id=self.agregado_ipca,
            variaveis=variaveis,
            localidades=self._localidades(["N1"]),
            periodo_inicio=periodo_inicio or self.periodo_inicio_padrao,
            periodo_fim=periodo_fim or self.periodo_fim_mensal_padrao,
            classificacao=None,
        )

    def ipca_recife(
        self,
        variaveis: list[int],
        segmentos: tuple[tuple[int, str, str], ...] | None = None,
        localidade: str = IPCA_LOCAL_LOCALIDADE,
        classificacao: str = IPCA_LOCAL_CLASSIFICACAO,
    ) -> list[dict]:
        """
        Busca a série mensal do IPCA de uma região metropolitana, emendando
        os agregados que a cobrem.

        Diferente das outras fontes, esta não cabe em um agregado só: o IBGE
        reorganizou as regiões metropolitanas em 2020 e partiu a série em
        duas tabelas (1419 até 2019-12, 7060 de 2020-01 em diante). Os
        períodos pedidos não se sobrepõem, então as respostas podem ser
        concatenadas: cada trecho vira um item da lista, do mesmo jeito que
        cada variável vira um item quando se pede mais de uma.

        A consulta também exige o parâmetro `classificacao`: esses agregados
        abrem o IPCA em 464 subitens de produto, e sem escolher a categoria
        do índice geral a API devolve resposta vazia.

        Atributos:
            variaveis: códigos das variáveis (ver `Extract.VARIAVEIS_IPCA_LOCAL`)
            segmentos: trechos (agregado, início, fim) a emendar
            localidade: filtro de localidade da API (ex.: "N7[2601]", Recife)
            classificacao: categoria da árvore de produtos do IPCA
        """
        dados = []
        for agregado_id, inicio, fim in segmentos or self.segmentos_ipca_local:
            self._validar_variaveis(variaveis, self.VARIAVEIS_IPCA_LOCAL, agregado_id)
            dados.extend(
                self.agregado(
                    agregado_id=agregado_id,
                    variaveis=variaveis,
                    localidades=localidade,
                    periodo_inicio=inicio,
                    periodo_fim=fim,
                    classificacao=classificacao,
                )
            )
        return dados

    def por_fonte(self, fonte: str | Fonte) -> list[dict]:
        """
        Extrai a fonte descrita no registro `FONTES` de `src/config.py`,
        chamando o método certo para o agregado dela. É o que permite ao
        `main.py` e à DAG tratarem as quatro fontes no mesmo laço.

        Atributos:
            fonte: nome da fonte (ex.: "ipca") ou o próprio objeto `Fonte`
        """
        fonte = fonte if isinstance(fonte, Fonte) else get_fonte(fonte)

        if fonte.segmentos:
            return self.ipca_recife(
                variaveis=fonte.variaveis,
                segmentos=fonte.segmentos,
                localidade=fonte.localidades,
                classificacao=fonte.classificacao or IPCA_LOCAL_CLASSIFICACAO,
            )
        if fonte.frequencia == "mensal":
            return self.ipca(
                variaveis=fonte.variaveis, periodo_inicio=fonte.periodo_inicio
            )
        if fonte.agregado == self.agregado_rendimento:
            return self.rendimento(
                variaveis=fonte.variaveis,
                niveis=fonte.niveis,
                periodo_inicio=fonte.periodo_inicio,
            )
        return self.pnadc(
            variaveis=fonte.variaveis,
            niveis=fonte.niveis,
            periodo_inicio=fonte.periodo_inicio,
        )
