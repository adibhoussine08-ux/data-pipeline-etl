"""Unit tests for the weather ETL DAG."""
import pytest
from unittest.mock import patch, MagicMock
from datetime import datetime


def test_mock_data_generation():
    from dags.weather_etl_dag import _generate_mock_data

    location = {"city": "Paris", "country": "FR"}
    result = _generate_mock_data(location)

    assert result["city"] == "Paris"
    assert result["country"] == "FR"
    assert -80 <= result["temperature_celsius"] <= 60
    assert 0 <= result["humidity_percent"] <= 100
    assert 0 <= result["pressure_hpa"] <= 1100


def test_validate_data_empty_raises():
    from dags.weather_etl_dag import validate_data

    mock_ti = MagicMock()
    mock_ti.xcom_pull.return_value = []

    with pytest.raises(ValueError, match="No data extracted"):
        validate_data(task_instance=mock_ti)


def test_transform_adds_comfort_level():
    from dags.weather_etl_dag import transform_data

    sample = [{
        "city": "Dubai",
        "country": "AE",
        "temperature_celsius": 38,
        "humidity_percent": 80,
        "weather_condition": "Clear",
    }]

    mock_ti = MagicMock()
    mock_ti.xcom_pull.return_value = sample

    transform_data(task_instance=mock_ti)

    pushed = mock_ti.xcom_push.call_args[1]["value"]
    assert pushed[0]["comfort_level"] == "hot_humid"


def test_dag_structure():
    from dags.weather_etl_dag import dag

    task_ids = [t.task_id for t in dag.tasks]
    assert "extract_weather_data" in task_ids
    assert "validate_data" in task_ids
    assert "transform_data" in task_ids
    assert "load_to_postgres" in task_ids
    assert "compute_daily_summary" in task_ids
