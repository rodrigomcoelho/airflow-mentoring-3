from datetime import datetime
from random import randrange
from time import sleep

from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor

from resources.utils.date import TIMEZONE


def sleep_in(index: int) -> None:
    random_number = randrange(start=20 - index, stop=40 + index)

    print(f"Sleeping for {random_number} seconds.")
    sleep(random_number)


TABLES = {
    "ingestion.trusted.pokeapi": {
        "tasks": ["table_002", "table_003"],
    },
    "ingestion.trusted.scoobydb": {
        "tasks": ["table_001", "table_005"],
    },
    "ingestion.trusted.spreadsheets": {
        "tasks": ["sheet_002", "sheet_003"],
        "timedelta": lambda x: datetime(
            year=x.year, month=x.month, day=1, hour=x.hour, tzinfo=x.tzinfo
        ),
    },
}

with DAG(
    dag_id="modeling.refined",
    start_date=datetime(2023, 11, 1, tzinfo=TIMEZONE),
    default_args={
        "owner": "rodrigo",
        "depends_on_past": True,
    },
    schedule="@daily",
    tags=["refined"],
    catchup=True,
    max_active_runs=1,
) as dag:
    tasks = {
        "start": EmptyOperator(task_id="start"),
        "stop": EmptyOperator(task_id="stop"),
        "modeling": PythonOperator(
            task_id="modeling",
            python_callable=lambda: sleep(10),
        ),
    }

    for dag, options in TABLES.items():
        dag_tasks = options.get("tasks", [])
        execution_fn = options.get("timedelta", lambda x: x)

        tasks[dag] = ExternalTaskSensor(
            task_id=dag,
            external_dag_id=dag,
            external_task_ids=dag_tasks,
            poke_interval=10,
            execution_date_fn=execution_fn,
            timeout=60 * 5,
            check_existence=True,
        )

        tasks["start"].set_downstream(tasks[dag])
        tasks[dag].set_downstream(tasks["modeling"])

    tasks["modeling"].set_downstream(tasks["stop"])
