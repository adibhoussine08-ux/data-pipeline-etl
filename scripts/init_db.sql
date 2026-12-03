-- Weather data warehouse schema
CREATE DATABASE IF NOT EXISTS weather_dw;

\c airflow;

CREATE TABLE IF NOT EXISTS raw_weather (
    id SERIAL PRIMARY KEY,
    city VARCHAR(100) NOT NULL,
    country VARCHAR(10) NOT NULL,
    temperature_celsius FLOAT,
    feels_like_celsius FLOAT,
    humidity_percent INTEGER,
    pressure_hpa INTEGER,
    wind_speed_ms FLOAT,
    wind_direction_degrees INTEGER,
    weather_condition VARCHAR(100),
    weather_description VARCHAR(200),
    visibility_meters INTEGER,
    timestamp_utc TIMESTAMP WITH TIME ZONE NOT NULL,
    ingested_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS weather_daily_summary (
    id SERIAL PRIMARY KEY,
    city VARCHAR(100) NOT NULL,
    country VARCHAR(10) NOT NULL,
    date DATE NOT NULL,
    avg_temperature FLOAT,
    max_temperature FLOAT,
    min_temperature FLOAT,
    avg_humidity FLOAT,
    avg_wind_speed FLOAT,
    dominant_condition VARCHAR(100),
    record_count INTEGER,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    UNIQUE(city, country, date)
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    id SERIAL PRIMARY KEY,
    dag_id VARCHAR(200),
    run_id VARCHAR(200),
    status VARCHAR(50),
    records_extracted INTEGER DEFAULT 0,
    records_loaded INTEGER DEFAULT 0,
    started_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    finished_at TIMESTAMP WITH TIME ZONE
);

CREATE INDEX idx_raw_weather_city_ts ON raw_weather(city, timestamp_utc);
CREATE INDEX idx_weather_daily_city_date ON weather_daily_summary(city, date);
