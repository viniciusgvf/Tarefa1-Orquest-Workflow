import statistics
from datetime import timedelta
from airflow.providers.postgres.hooks.postgres import PostgresHook

import pendulum
import requests

from airflow.decorators import dag, task
from airflow.utils.task_group import TaskGroup


# ==========================================================
# CALLBACKS
# ==========================================================

def on_failure(context):
    print(f"[FAILURE] {context['task_instance'].task_id}")


def on_retry(context):
    print(f"[RETRY] {context['task_instance'].task_id}")


def on_success(context):
    print(f"[SUCCESS] {context['task_instance'].task_id}")


# ==========================================================
# DAG
# ==========================================================

@dag(
    dag_id="ecommerce_pipeline",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(
        2026,
        1,
        1,
        tz="America/Sao_Paulo",
    ),
    catchup=False,
    tags=["atividade", "airflow"],
)

def ecommerce_pipeline():

    # ======================================================
    # INGESTÃO
    # ======================================================

    with TaskGroup(group_id="ingestao"):

        @task(
            retries=3,
            retry_delay=timedelta(seconds=15),
            retry_exponential_backoff=True,
            on_failure_callback=on_failure,
            on_retry_callback=on_retry,
            on_success_callback=on_success,
        )
        def buscar_produtos():

            try:

                response = requests.get(
                    "https://fakestoreapi.com/products",
                    timeout=30,
                )

                response.raise_for_status()

                return response.json()

            except Exception as e:
                print(e)
                raise

        @task
        def preparar_parametros(produtos):

            categorias = sorted(
                {
                    produto["category"]
                    for produto in produtos
                }
            )

            parametros = []

            for categoria in categorias:

                parametros.append(
                    {
                        "categoria": categoria,
                        "produtos": produtos,
                    }
                )

            return parametros

    # ======================================================
    # FAN OUT
    # ======================================================

    @task(pool="ecommerce_pool")
    def calcular_metricas(categoria, produtos):

        produtos_categoria = [
            produto
            for produto in produtos
            if produto["category"] == categoria
        ]

        precos = [
            produto["price"]
            for produto in produtos_categoria
        ]

        return {

            "category": categoria,

            "avg_price": statistics.mean(precos),

            "min_price": min(precos),

            "max_price": max(precos),

            "total_products": len(produtos_categoria),

        }

    # ======================================================
    # FAN IN
    # ======================================================

    @task
    def consolidar(metricas):

        return metricas

    # ======================================================
    # PERSISTÊNCIA
    # ======================================================

    with TaskGroup(group_id="persistencia"):

        @task
        def salvar(resultado):

            hook = PostgresHook(postgres_conn_id="postgres_default")

            conn = hook.get_conn()

            cursor = conn.cursor()

            execution_date = pendulum.now("America/Sao_Paulo").date()

            for item in resultado:

                cursor.execute(
                    """
                    INSERT INTO category_metrics
                    (
                        execution_date,
                        category,
                        avg_price,
                        min_price,
                        max_price,
                        total_products
                    )
                    VALUES
                    (
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s
                    )
                    ON CONFLICT (execution_date, category)
                    DO UPDATE SET

                        avg_price = EXCLUDED.avg_price,

                        min_price = EXCLUDED.min_price,

                        max_price = EXCLUDED.max_price,

                        total_products = EXCLUDED.total_products;
                    """,
                    (
                        execution_date,
                        item["category"],
                        item["avg_price"],
                        item["min_price"],
                        item["max_price"],
                        item["total_products"],
                    ),
                )

            conn.commit()

            cursor.close()

            conn.close()

    # ======================================================
    # ORQUESTRAÇÃO
    # ======================================================

    produtos = buscar_produtos()

    parametros = preparar_parametros(produtos)

    metricas = calcular_metricas.expand_kwargs(parametros)

    consolidado = consolidar(metricas)

    salvar(consolidado)


dag = ecommerce_pipeline()