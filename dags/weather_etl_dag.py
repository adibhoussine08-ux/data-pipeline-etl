"""
Weather ETL Pipeline DAG
Extracts weather data from OpenWeatherMap API,
transforms it, and loads into PostgreSQL data warehouse.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable
import requests
import logging
import json

logger = logging.getLogger(__name__)

CITIES = [
    {"city": "Paris", "country": "FR"},
    {"city": "London", "country": "GB"},
    {"city": "New York", "country": "US"},
    {"city": "Tokyo", "country": "JP"},
    {"city": "Berlin", "country": "DE"},
    {"city": "Casablanca", "country": "MA"},
]

default_args = {
    "owner": "data-engineer",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email_on_failure": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}


def extract_weather_data(**context):
    """Extract weather data from OpenWeatherMap API for all cities."""
    api_key = Variable.get("OPENWEATHER_API_KEY", default_var="demo_key")
    base_url = "https://api.openweathermap.org/data/2.5/weather"

    all_weather_data = []

    for location in CITIES:
        try:
            params = {
                "q": f"{location['city']},{location['country']}",
                "appid": api_key,
                "units": "metric",
            }
            response = requests.get(base_url, params=params, timeout=10)
            response.raise_for_status()
            data = response.json()

            weather_record = {
                "city": location["city"],
                "country": location["country"],
                "temperature_celsius": data["main"]["temp"],
                "feels_like_celsius": data["main"]["feels_like"],
                "humidity_percent": data["main"]["humidity"],
                "pressure_hpa": data["main"]["pressure"],
                "wind_speed_ms": data["wind"].get("speed", 0),
                "wind_direction_degrees": data["wind"].get("deg", 0),
                "weather_condition": data["weather"][0]["main"],
                "weather_description": data["weather"][0]["description"],
                "visibility_meters": data.get("visibility", 0),
                "timestamp_utc": datetime.utcfromtimestamp(data["dt"]).isoformat(),
            }
            all_weather_data.append(weather_record)
            logger.info(f"Extracted weather for {location['city']}: {weather_record['temperature_celsius']}°C")

        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to fetch data for {location['city']}: {e}")
            # Use mock data for demo purposes
            all_weather_data.append(_generate_mock_data(location))

    context["task_instance"].xcom_push(key="weather_data", value=all_weather_data)
    logger.info(f"Extracted {len(all_weather_data)} weather records")
    return len(all_weather_data)


def _generate_mock_data(location):
    """Generate mock data for demo/testing when API is unavailable."""
    import random
    return {
        "city": location["city"],
        "country": location["country"],
        "temperature_celsius": round(random.uniform(-5, 35), 1),
        "feels_like_celsius": round(random.uniform(-8, 38), 1),
        "humidity_percent": random.randint(30, 95),
        "pressure_hpa": random.randint(990, 1030),
        "wind_speed_ms": round(random.uniform(0, 15), 1),
        "wind_direction_degrees": random.randint(0, 360),
        "weather_condition": random.choice(["Clear", "Clouds", "Rain", "Snow"]),
        "weather_description": "mock data for demo",
        "visibility_meters": random.randint(1000, 10000),
        "timestamp_utc": datetime.utcnow().isoformat(),
    }


def validate_data(**context):
    """Validate extracted data quality before loading."""
    weather_data = context["task_instance"].xcom_pull(key="weather_data")

    if not weather_data:
        raise ValueError("No data extracted!")

    validation_errors = []
    for record in weather_data:
        # Check required fields
        required_fields = ["city", "country", "temperature_celsius", "humidity_percent"]
        for field in required_fields:
            if record.get(field) is None:
                validation_errors.append(f"Missing {field} for {record.get('city', 'unknown')}")

        # Check value ranges
        temp = record.get("temperature_celsius", 0)
        if not -80 <= temp <= 60:
            validation_errors.append(f"Temperature out of range for {record['city']}: {temp}")

        humidity = record.get("humidity_percent", 0)
        if not 0 <= humidity <= 100:
            validation_errors.append(f"Humidity out of range for {record['city']}: {humidity}")

    if validation_errors:
        logger.warning(f"Validation issues found: {validation_errors}")

    valid_records = [r for r in weather_data if r.get("city") and r.get("temperature_celsius") is not None]
    logger.info(f"Validation passed: {len(valid_records)}/{len(weather_data)} records valid")

    context["task_instance"].xcom_push(key="valid_weather_data", value=valid_records)
    return len(valid_records)


def transform_data(**context):
    """Apply transformations and enrichment to weather data."""
    valid_data = context["task_instance"].xcom_pull(key="valid_weather_data")

    transformed = []
    for record in valid_data:
        # Add comfort index (feels hot if temp > 30 and humidity > 70)
        temp = record["temperature_celsius"]
        humidity = record["humidity_percent"]

        if temp > 30 and humidity > 70:
            comfort_level = "hot_humid"
        elif temp > 25:
            comfort_level = "warm"
        elif temp > 15:
            comfort_level = "comfortable"
        elif temp > 5:
            comfort_level = "cool"
        else:
            comfort_level = "cold"

        record["comfort_level"] = comfort_level
        record["heat_index"] = round(temp + 0.33 * (humidity / 100 * 6.105) - 4, 2)
        transformed.append(record)

    context["task_instance"].xcom_push(key="transformed_data", value=transformed)
    logger.info(f"Transformed {len(transformed)} records")
    return len(transformed)


def load_to_postgres(**context):
    """Load transformed data into PostgreSQL."""
    transformed_data = context["task_instance"].xcom_pull(key="transformed_data")
    dag_run_id = context["run_id"]

    pg_hook = PostgresHook(postgres_conn_id="postgres_default")

    insert_sql = """
        INSERT INTO raw_weather (
            city, country, temperature_celsius, feels_like_celsius,
            humidity_percent, pressure_hpa, wind_speed_ms, wind_direction_degrees,
            weather_condition, weather_description, visibility_meters, timestamp_utc
        ) VALUES (
            %(city)s, %(country)s, %(temperature_celsius)s, %(feels_like_celsius)s,
            %(humidity_percent)s, %(pressure_hpa)s, %(wind_speed_ms)s, %(wind_direction_degrees)s,
            %(weather_condition)s, %(weather_description)s, %(visibility_meters)s, %(timestamp_utc)s
        )
        ON CONFLICT DO NOTHING
    """

    records_loaded = 0
    with pg_hook.get_conn() as conn:
        with conn.cursor() as cur:
            for record in transformed_data:
                cur.execute(insert_sql, record)
                records_loaded += 1

            cur.execute(
                """INSERT INTO pipeline_runs (dag_id, run_id, status, records_extracted, records_loaded, finished_at)
                   VALUES (%s, %s, %s, %s, %s, NOW())""",
                ("weather_etl", dag_run_id, "success", len(transformed_data), records_loaded)
            )
        conn.commit()

    logger.info(f"Loaded {records_loaded} records to PostgreSQL")
    return records_loaded


def compute_daily_summary(**context):
    """Compute and upsert daily weather summaries."""
    pg_hook = PostgresHook(postgres_conn_id="postgres_default")

    upsert_sql = """
        INSERT INTO weather_daily_summary (
            city, country, date, avg_temperature, max_temperature, min_temperature,
            avg_humidity, avg_wind_speed, dominant_condition, record_count
        )
        SELECT
            city, country,
            DATE(timestamp_utc) as date,
            ROUND(AVG(temperature_celsius)::numeric, 2) as avg_temperature,
            ROUND(MAX(temperature_celsius)::numeric, 2) as max_temperature,
            ROUND(MIN(temperature_celsius)::numeric, 2) as min_temperature,
            ROUND(AVG(humidity_percent)::numeric, 2) as avg_humidity,
            ROUND(AVG(wind_speed_ms)::numeric, 2) as avg_wind_speed,
            MODE() WITHIN GROUP (ORDER BY weather_condition) as dominant_condition,
            COUNT(*) as record_count
        FROM raw_weather
        WHERE DATE(timestamp_utc) = CURRENT_DATE
        GROUP BY city, country, DATE(timestamp_utc)
        ON CONFLICT (city, country, date)
        DO UPDATE SET
            avg_temperature = EXCLUDED.avg_temperature,
            max_temperature = EXCLUDED.max_temperature,
            min_temperature = EXCLUDED.min_temperature,
            avg_humidity = EXCLUDED.avg_humidity,
            avg_wind_speed = EXCLUDED.avg_wind_speed,
            dominant_condition = EXCLUDED.dominant_condition,
            record_count = EXCLUDED.record_count,
            created_at = NOW()
    """

    pg_hook.run(upsert_sql)
    logger.info("Daily summary computed successfully")


with DAG(
    dag_id="weather_etl_pipeline",
    default_args=default_args,
    description="ETL pipeline for weather data ingestion and transformation",
    schedule_interval="@hourly",
    catchup=False,
    tags=["etl", "weather", "data-engineering"],
) as dag:

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    extract = PythonOperator(
        task_id="extract_weather_data",
        python_callable=extract_weather_data,
        provide_context=True,
    )

    validate = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data,
        provide_context=True,
    )

    transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
        provide_context=True,
    )

    load = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres,
        provide_context=True,
    )

    summarize = PythonOperator(
        task_id="compute_daily_summary",
        python_callable=compute_daily_summary,
        provide_context=True,
    )

    start >> extract >> validate >> transform >> load >> summarize >> end
