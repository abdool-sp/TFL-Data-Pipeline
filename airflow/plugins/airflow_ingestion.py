import logging
import os

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BASE_URL = os.environ["BASE_URL"].rstrip("/")
TIMEOUT_SECONDS = 30

# The key goes in a header, not the URL, so it never ends up in the task logs.
session = requests.Session()
session.headers["app_key"] = os.environ["APP_KEY"]
session.mount(
    "https://",
    HTTPAdapter(
        max_retries=Retry(
            total=4, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504]
        )
    ),
)


def fetch_json(path):
    response = session.get(f"{BASE_URL}/{path.lstrip('/')}", timeout=TIMEOUT_SECONDS)
    response.raise_for_status()
    return response.json()


def find_stop(stop_point, naptan_id):
    """Search a stop point and its children for the stop with this id."""
    if stop_point.get("id") == naptan_id:
        return stop_point
    for child in stop_point.get("children", []):
        match = find_stop(child, naptan_id)
        if match:
            return match
    return None


def get_timetable(line_id, stop_point):
    """Return a list of timetables: one per direction if TfL needs one chosen."""
    try:
        data = fetch_json(f"Line/{line_id}/Timetable/{stop_point}")
        if "disambiguation" in data:
            options = data["disambiguation"]["disambiguationOptions"]
            return [fetch_json(option["uri"]) for option in options]
        return [data]
    except (requests.RequestException, KeyError) as e:
        logging.error("Error fetching timetable for line %s, stop %s: %s", line_id, stop_point, e)
        return []


def get_stop_point_metadata(naptan_id):
    try:
        data = fetch_json(f"StopPoint/{naptan_id}")
    except requests.RequestException as e:
        logging.error("Error fetching metadata for stop %s: %s", naptan_id, e)
        return None
    # For a tube station TfL returns the parent hub (e.g. HUBBRX), but arrivals
    # and timetables use the station's own id, so pick that one out.
    stop = find_stop(data, naptan_id)
    if stop is None:
        logging.error("Stop %s is missing from its own TfL response", naptan_id)
    return stop
