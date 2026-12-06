
from airflow.providers.postgres.hooks.postgres import PostgresHook
import sys
import json

POSTGRES_CONN_ID = "postgres_weather"

def load_to_postgres(weather_data):
    print("Starting load to postgres");
    postgres = PostgresHook(
        postgres_conn_id=POSTGRES_CONN_ID
    )

    create_table_sql = """
        CREATE TABLE IF NOT EXISTS weather_observations (
            id BIGSERIAL PRIMARY KEY,
            location VARCHAR(100) NOT NULL,
            observed_at TIMESTAMPTZ NOT NULL,
            temperature DOUBLE PRECISION,
            humidity INTEGER,
            apparent_temperature DOUBLE PRECISION,
            is_day BOOLEAN,
            precipitation DOUBLE PRECISION,
            weather_code INTEGER,
            wind_speed DOUBLE PRECISION,
            ingested_at TIMESTAMPTZ DEFAULT NOW(),

            UNIQUE (location, observed_at)
        );
    """

    insert_sql = """
        INSERT INTO weather_observations (
            location,
            observed_at,
            temperature,
            humidity,
            apparent_temperature,
            is_day,
            precipitation,
            weather_code,
            wind_speed
        )
        VALUES (
            %(location)s,
            %(observed_at)s,
            %(temperature)s,
            %(humidity)s,
            %(apparent_temperature)s,
            %(is_day)s,
            %(precipitation)s,
            %(weather_code)s,
            %(wind_speed)s
        )
        ON CONFLICT (location, observed_at)
        DO UPDATE SET
            temperature = EXCLUDED.temperature,
            humidity = EXCLUDED.humidity,
            apparent_temperature = EXCLUDED.apparent_temperature,
            is_day = EXCLUDED.is_day,
            precipitation = EXCLUDED.precipitation,
            weather_code = EXCLUDED.weather_code,
            wind_speed = EXCLUDED.wind_speed;
    """

    conn = postgres.get_conn()
    weather_data.update({'is_day': bool(weather_data['is_day'])})
    try:
        with conn.cursor() as cursor:
            cursor.execute(create_table_sql)
            cursor.execute(insert_sql, weather_data)

        conn.commit()

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()

    print(
        f"Weather data successfully loaded for "
        f"{weather_data['location']}"
    )
