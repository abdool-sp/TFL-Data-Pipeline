import os
from pathlib import Path

import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

env_path = Path(__file__).resolve().parent.parent / '.env'
load_dotenv(dotenv_path=env_path)

BASE_URL = os.environ["BASE_URL"].rstrip("/")
TIMEOUT_SECONDS = 15


session = requests.Session()
session.headers["app_key"] = os.environ["APP_KEY"]
session.mount(
    "https://",
    HTTPAdapter(
        max_retries=Retry(
            total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504]
        )
    ),
)


def fetch_json(path):
    response = session.get(f"{BASE_URL}/{path}", timeout=TIMEOUT_SECONDS)
    response.raise_for_status()
    return response.json()


def get_arrivals(naptan_id):
    try:
        return fetch_json(f"StopPoint/{naptan_id}/Arrivals")
    except requests.RequestException as e:
        print(f"Error fetching arrivals for stop {naptan_id}: {e}")
        return None


def get_disruptions_for_line(line_id):
    try:
        return fetch_json(f"Line/{line_id}/Disruption")
    except requests.RequestException as e:
        print(f"Error fetching disruptions for line {line_id}: {e}")
        return None
