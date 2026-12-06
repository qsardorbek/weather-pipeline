# Weather Pipeline

An Apache Airflow 3 ETL pipeline that pulls current weather data from the
[Open-Meteo](https://open-meteo.com/) API every hour and loads it into PostgreSQL.

## How it works

DAG `weather_etl` (`dags/weather_etl.py`, schedule `@hourly`):

```
start >> weather_forecast >> postgres_load >> end
```

1. **weather_forecast** (`BashOperator`) runs `dags/scripts/meteo_forecast.py` with the
   latitude, longitude and location name taken from the `weather_cast` Airflow connection.
   It prints the current conditions as JSON, which is passed on through XCom.
2. **postgres_load** (`@task`) runs `dags/scripts/load_to_postgres.py`. It creates the
   `weather_observations` table if needed and upserts the row on `(location, observed_at)`.

Collected fields: temperature, apparent temperature, humidity, is_day, precipitation,
weather code and wind speed.

A second DAG, `print_current_time`, is a small sample/test DAG.

## Project layout

```
dags/                     Airflow DAGs
  weather_etl.py          Main ETL DAG
  scripts/
    meteo_forecast.py     Extract: calls the Open-Meteo API
    load_to_postgres.py   Load: upserts into PostgreSQL
config/airflow.cfg        Airflow configuration
Dockerfile                Extends apache/airflow:3.4.0 with requirements.txt
docker-compose.yaml       CeleryExecutor stack (Postgres, Redis, API server, scheduler, ...)
requirements.txt          Extra Python dependencies
```

## Setup

Requirements: Docker and Docker Compose.

1. Create a `.env` file in the project root (it is git-ignored), for example:
   ```
   AIRFLOW_UID=50000
   ```
2. Build and start the stack:
   ```bash
   docker compose up airflow-init
   docker compose up -d --build
   ```
3. Open the Airflow UI at <http://localhost:8080>.
4. Create two connections (Admin -> Connections):
   - `weather_cast` (any type): in **Extra**, set
     `{"latitude": "41.31", "longitude": "69.24", "location": "Tashkent"}`
     (use your own coordinates and place name).
   - `postgres_weather` (Postgres): the database that will hold `weather_observations`.
5. Unpause the `weather_etl` DAG, or trigger it manually.

## Notes

- `requirements.txt` must list any extra packages the scripts need (e.g. `requests`).
- Data is written to the `weather_observations` table; re-running for the same
  `(location, observed_at)` updates the existing row.
