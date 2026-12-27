from unittest.mock import patch

import requests

from ingestion.kafka_ingestion import get_arrivals, get_disruptions_for_line


@patch("ingestion.kafka_ingestion.session.get")
def test_get_arrivals_returns_data(mock_get):
    mock_get.return_value.json.return_value = [{"id": "1"}]

    result = get_arrivals("940GZZLUEUS")

    assert result == [{"id": "1"}]

@patch("ingestion.kafka_ingestion.session.get")
def test_get_arrivals_returns_none_when_network_is_down(mock_get):
    mock_get.side_effect = requests.ConnectionError

    result = get_arrivals("940GZZLUEUS")

    assert result is None


@patch("ingestion.kafka_ingestion.session.get")
def test_get_arrivals_returns_none_on_http_error(mock_get):
    mock_get.return_value.raise_for_status.side_effect = requests.HTTPError

    result = get_arrivals("wrong-stop")

    assert result is None


@patch("ingestion.kafka_ingestion.session.get")
def test_get_disruptions_returns_none_on_timeout(mock_get):
    mock_get.side_effect = requests.Timeout

    result = get_disruptions_for_line("victoria")

    assert result is None


@patch("ingestion.kafka_ingestion.session.get")
def test_get_disruptions_returns_empty_list(mock_get):
    mock_get.return_value.json.return_value = []

    result = get_disruptions_for_line("victoria")

    assert result == []
