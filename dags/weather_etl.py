import os
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator
from airflow.operators.bash import BashOperator
from airflow.hooks.base import BaseHook
import json

weather_forecast_conn = BaseHook.get_connection("weather_cast").extra_dejson

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WEATHER_SCRIPT_PATH = os.path.join(BASE_DIR,"dags/scripts","meteo_forecast.py")
LOAD_TO_POSTGRES = os.path.join(BASE_DIR,"dags/scripts","load_to_postgres.py")

@dag(
    dag_id="weather_etl",
    description="Extract weather data from Open-Meteo and load it into PostgreSQL",
    schedule="@hourly",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["weather", "etl", "postgres"],
    default_args=default_args,
)
def weather_pipeline():
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    weather_forecast = BashOperator(
        task_id="weather_forecast",
        bash_command=f"python {WEATHER_SCRIPT_PATH} {weather_forecast_conn.get('latitude')}  {weather_forecast_conn.get('longitude')} {weather_forecast_conn.get('location')}",
        do_xcom_push=True,
    )
    @task
    def postgres_load(raw: str):
        from scripts.load_to_postgres import load_to_postgres
        load_to_postgres(json.loads(raw))

    start >> weather_forecast >> postgres_load(weather_forecast.output) >> end


weather_pipeline()
