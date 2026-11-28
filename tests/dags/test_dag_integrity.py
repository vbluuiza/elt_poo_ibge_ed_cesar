"""
Testes de integridade da DAG do pipeline ETL do IBGE.

A DAG instancia a mesma sequência de seis tasks para cada fonte registrada
em `FONTES` (`src/config.py`), com o nome da fonte no fim do `task_id`, e
termina em uma task única que recalcula a camada ouro depois que todas as
fontes foram validadas.

Rodar no container do Airflow: `astro dev pytest`.
"""

import pytest
from airflow.models import DagBag

from src.config import FONTES

DAG_ID = "ibge_pnadc_etl"
ETAPAS = [
    "extrair_api",
    "carregar_mongo",
    "extrair_mongo",
    "transformar",
    "carregar_neon",
    "validar_neon",
]
TASK_OURO = "construir_ouro"


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(include_examples=False)


@pytest.fixture(scope="module")
def dag(dagbag: DagBag):
    dag = dagbag.dags.get(DAG_ID)
    assert dag is not None, f"DAG '{DAG_ID}' não encontrada"
    return dag


def test_sem_erros_de_import(dagbag: DagBag) -> None:
    assert not dagbag.import_errors, f"Erros de import: {dagbag.import_errors}"


def test_dag_tem_as_tasks_de_todas_as_fontes(dag) -> None:
    """Cada fonte tem as seis etapas, e existe uma única task da camada ouro."""
    esperadas = {
        f"{etapa}_{fonte}" for fonte in FONTES for etapa in ETAPAS
    } | {TASK_OURO}
    assert set(dag.task_ids) == esperadas


@pytest.mark.parametrize("fonte", list(FONTES))
def test_etapas_de_cada_fonte_em_sequencia(dag, fonte: str) -> None:
    """Dentro de uma fonte, cada etapa depende exatamente da anterior."""
    for anterior, proxima in zip(ETAPAS, ETAPAS[1:]):
        assert dag.get_task(f"{proxima}_{fonte}").upstream_task_ids == {
            f"{anterior}_{fonte}"
        }


def test_ouro_depende_da_validacao_de_todas_as_fontes(dag) -> None:
    """
    A camada ouro cruza as três tabelas da prata, então só pode rodar depois
    que todas as fontes foram carregadas e validadas.
    """
    assert dag.get_task(TASK_OURO).upstream_task_ids == {
        f"validar_neon_{fonte}" for fonte in FONTES
    }
