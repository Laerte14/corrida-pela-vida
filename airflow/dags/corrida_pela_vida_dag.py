import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
import etl_corrida as etl

with DAG(
    dag_id="corrida_pela_vida_medallion",
    description="Bronze, Silver, Gold e mineração da Corrida Pela Vida",
    start_date=datetime.datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": datetime.timedelta(minutes=1)},
    tags=["bi", "medallion", "corrida"],
) as dag:
    verificar_planilhas = PythonOperator(task_id="verificar_planilhas", python_callable=etl.verificar_planilhas)
    bronze = PythonOperator(task_id="carregar_bronze", python_callable=etl.carregar_bronze)
    silver = PythonOperator(task_id="construir_silver", python_callable=etl.construir_silver)
    gold = PythonOperator(task_id="construir_gold", python_callable=etl.construir_gold)
    validar = PythonOperator(task_id="validar_gold", python_callable=etl.validar_gold)
    minerar = PythonOperator(task_id="minerar_dados", python_callable=etl.minerar_dados)
    exportar = PythonOperator(task_id="exportar_csv", python_callable=etl.exportar_csv)

    verificar_planilhas >> bronze >> silver >> gold >> validar >> minerar >> exportar
