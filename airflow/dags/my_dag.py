import hashlib
import json
import logging
import os
from contextlib import closing
from datetime import datetime, timedelta

import pytz
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

from airflow_ingestion import get_stop_point_metadata, get_timetable

BUCKET_NAME = os.environ["BUCKET_NAME"]

path = os.path.join(os.environ["AIRFLOW_HOME"], "plugins", "line_stop.json")
with open(path, "r") as f:
    line_json = json.load(f)

line_ids = []
naptan_ids = []
for lines in line_json.values():
    for line_id, stops in lines.items():
        line_ids.append(line_id)
        naptan_ids.append(stops)

default_args = {
    "owner": "abdulsalam",
    "retries": 5,
    "retry_delay": timedelta(minutes=1)
}


class DateTimeEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, datetime):
            return obj.isoformat()
        return super().default(obj)


def get_hash(data) -> str:
    # A timetable's "stops" and "stations" carry a live disruption flag that flips
    # between calls, so they would make an unchanged timetable look new.
    content = {k: v for k, v in data.items() if k not in ("stops", "stations")}
    json_str = json.dumps(content, sort_keys=True)
    return hashlib.sha256(json_str.encode()).hexdigest()


def save_new_json(s3_hook, data, category: str):
    """Save a raw snapshot and return its key.

    A hash file next to the snapshots holds the key of the snapshot with that
    content. Unchanged data returns the existing key instead of a new copy.
    """
    prefix = f"data/raw/{category}/"
    hash_key = f"{prefix}hash_{get_hash(data)}.json"
    if s3_hook.check_for_key(hash_key, bucket_name=BUCKET_NAME):
        existing_key = s3_hook.read_key(hash_key, bucket_name=BUCKET_NAME)
        if existing_key:
            logging.info("[SKIP] Unchanged %s, already saved as %s", category, existing_key)
            return existing_key

    timestamp = datetime.now(pytz.timezone("Europe/London")).strftime("%Y%m%d_%H%M%S_%f")[:21]
    key = f"{prefix}snapshot_{timestamp}.json"
    s3_hook.load_string(json.dumps(data, indent=2), key=key, bucket_name=BUCKET_NAME, replace=True)
    # Written last, so a hash file never points at a snapshot that failed to upload.
    s3_hook.load_string(key, key=hash_key, bucket_name=BUCKET_NAME, replace=True)
    logging.info("Uploaded s3://%s/%s", BUCKET_NAME, key)
    return key


def save_cleaned_data(s3_hook, data, raw_key):
    key = raw_key.replace("raw", "cleaned")
    s3_hook.load_string(
        json.dumps(data, indent=2, cls=DateTimeEncoder), key=key, bucket_name=BUCKET_NAME, replace=True
    )
    logging.info("Uploaded s3://%s/%s", BUCKET_NAME, key)
    return key


def get_api_data(ti):
    s3_hook = S3Hook(aws_conn_id="minio_conn")
    sp_keys = []
    tt_keys = []
    for line_id, stops in zip(line_ids, naptan_ids):
        for naptan_id in stops:
            stop_point = get_stop_point_metadata(naptan_id)
            if stop_point:
                sp_keys.append(save_new_json(s3_hook, stop_point, category="stop_points"))
            for timetable in get_timetable(line_id, naptan_id):
                tt_keys.append(save_new_json(s3_hook, timetable, category="timetables"))

    if not sp_keys or not tt_keys:
        raise AirflowException(
            f"TfL API returned {len(sp_keys)} stop points and {len(tt_keys)} timetables"
        )
    ti.xcom_push(key="sp-keys", value=sp_keys)
    ti.xcom_push(key="tt-keys", value=tt_keys)


def clean_stop_point(data):
    return {
        "naptan_id": data.get("naptanId"),
        "stop_point_id": data.get("id"),
        "common_name": data.get("commonName"),
        "lat": data.get("lat"),
        "lon": data.get("lon"),
        "indicator": data.get("indicator"),
        "zone": data.get("zone"),
        "borough": data.get("borough"),
        "modes": data.get("modes", []),
        "stop_type": data.get("stopType"),
        "snapshot_hash": get_hash(data)
    }


def clean_timetable(data, key):
    route = data["timetable"]["routes"][0]
    station_intervals = {si["id"]: si["intervals"] for si in route["stationIntervals"]}
    # Some journeys stop short of the terminus, so the longest one is the full route.
    full_route = max(station_intervals.values(), key=len)

    retrieved_date_str = key.split("/")[-1].split(".")[0].replace("snapshot_", "")
    retrieved_at = datetime.strptime(retrieved_date_str, "%Y%m%d_%H%M%S_%f").strftime("%Y-%m-%d %H:%M:%S")

    schedules = {}
    for schedule in route["schedules"]:
        departure_times = []
        time_intervals = []
        for journey in schedule["knownJourneys"]:
            # TfL counts past midnight: 24 is 00:00 and 25 is 01:00 the next day.
            h = int(journey["hour"]) % 24
            m = journey["minute"]
            departure_times.append(datetime.strptime(f"{h}:{m}", "%H:%M"))
            intervals = station_intervals[str(journey["intervalId"])]
            time_intervals.append([int(i["timeToArrival"]) for i in intervals])
        schedules[schedule["name"]] = {
            "schedule_time": departure_times,
            "time_intervals": time_intervals
        }

    return {
        "direction": data["direction"],
        "line_id": data["lineId"],
        "from_stop_id": data["timetable"]["departureStopId"],
        "retrieved_at": retrieved_at,
        "stop_point_sequence": [interval["stopId"] for interval in full_route],
        "schedules": schedules,
        "snapshot_hash": get_hash(data)
    }


def transform_data(ti):
    s3_hook = S3Hook(aws_conn_id="minio_conn")
    sp_keys = ti.xcom_pull(task_ids="api_call_static_data", key="sp-keys")
    tt_keys = ti.xcom_pull(task_ids="api_call_static_data", key="tt-keys")
    new_sp_keys = []
    new_tt_keys = []

    for key in sp_keys:
        data = json.loads(s3_hook.read_key(key=key, bucket_name=BUCKET_NAME))
        new_sp_keys.append(save_cleaned_data(s3_hook, clean_stop_point(data), key))

    for key in tt_keys:
        data = json.loads(s3_hook.read_key(key=key, bucket_name=BUCKET_NAME))
        try:
            cleaned_data = clean_timetable(data, key)
        except (KeyError, IndexError, TypeError, ValueError):
            # One malformed timetable should not block the others.
            logging.exception("Skipping timetable with unexpected format: %s", key)
            continue
        new_tt_keys.append(save_cleaned_data(s3_hook, cleaned_data, key))

    if not new_tt_keys:
        raise AirflowException("None of the timetables could be transformed")
    ti.xcom_push(key="sp-keys", value=new_sp_keys)
    ti.xcom_push(key="tt-keys", value=new_tt_keys)


def array_construct(array):
    """SQL placeholders for an array whose values are passed as query parameters."""
    return "ARRAY_CONSTRUCT(" + ",".join(["%s"] * len(array)) + ")"


def fetch_value(cursor, stmt, params):
    cursor.execute(stmt, params)
    row = cursor.fetchone()
    return row[0] if row else None


def get_day_id(cursor, day):
    select = "SELECT id FROM service_days WHERE name = %s"
    day_id = fetch_value(cursor, select, (day,))
    if day_id is None:
        cursor.execute("INSERT INTO service_days (name) VALUES (%s)", (day,))
        day_id = fetch_value(cursor, select, (day,))
    return day_id


def get_time_interval_id(cursor, minutes):
    select = "SELECT id FROM time_intervals WHERE ARRAY_TO_STRING(minutes, ',') = %s"
    minutes_str = ",".join(str(m) for m in minutes)
    interval_id = fetch_value(cursor, select, (minutes_str,))
    if interval_id is None:
        cursor.execute(f"INSERT INTO time_intervals (minutes) SELECT {array_construct(minutes)}", minutes)
        interval_id = fetch_value(cursor, select, (minutes_str,))
    return interval_id


def load_stop_point(cursor, data):
    """Replace a stop point. Returns False if this version is already loaded."""
    stop_point_id = data["stop_point_id"]
    loaded_hash = fetch_value(
        cursor, "SELECT snapshot_hash FROM stop_points WHERE stop_point_id = %s", (stop_point_id,)
    )
    if loaded_hash == data["snapshot_hash"]:
        return False

    cursor.execute("DELETE FROM stop_points WHERE stop_point_id = %s", (stop_point_id,))
    cursor.execute(
        "INSERT INTO stop_points (stop_point_id, naptan_id, common_name, lat, lon, modes, "
        "indicator, stop_type, snapshot_hash) "
        f"SELECT %s, %s, %s, %s, %s, {array_construct(data['modes'])}, %s, %s, %s",
        (
            stop_point_id, data["naptan_id"], data["common_name"], data["lat"], data["lon"],
            *data["modes"], data["indicator"], data["stop_type"], data["snapshot_hash"]
        )
    )
    return True


def load_timetable(cursor, data):
    """Replace a timetable and its schedules. Returns False if this version is already loaded."""
    where = "WHERE line_id = %s AND direction = %s AND from_stop_id = %s"
    timetable_key = (data["line_id"], data["direction"], data["from_stop_id"])
    loaded_hash = fetch_value(cursor, f"SELECT snapshot_hash FROM timetables {where}", timetable_key)
    if loaded_hash == data["snapshot_hash"]:
        return False

    # Snowflake does not enforce ON DELETE CASCADE, so schedules are deleted explicitly.
    cursor.execute(
        f"DELETE FROM schedules WHERE timetable_id IN (SELECT id FROM timetables {where})", timetable_key
    )
    cursor.execute(f"DELETE FROM timetables {where}", timetable_key)
    cursor.execute(
        "INSERT INTO timetables (line_id, direction, from_stop_id, snapshot_hash, stop_point_sequence) "
        f"SELECT %s, %s, %s, %s, {array_construct(data['stop_point_sequence'])}",
        (*timetable_key, data["snapshot_hash"], *data["stop_point_sequence"])
    )
    # Snowflake ids are not always increasing, so the newest row may not have the highest id.
    timetable_id = fetch_value(cursor, f"SELECT id FROM timetables {where}", timetable_key)

    interval_ids = {}
    rows = []
    for day, schedule in data["schedules"].items():
        day_id = get_day_id(cursor, day)
        for departure, minutes in zip(schedule["schedule_time"], schedule["time_intervals"]):
            minutes = tuple(minutes)
            if minutes not in interval_ids:
                interval_ids[minutes] = get_time_interval_id(cursor, minutes)
            rows.append((timetable_id, day_id, interval_ids[minutes], departure.split("T")[-1]))
    if rows:
        cursor.executemany(
            "INSERT INTO schedules (timetable_id, service_day_id, time_interval_id, time) "
            "VALUES (%s, %s, %s, %s)",
            rows
        )
    logging.info("Loaded timetable %s with %s departures", timetable_key, len(rows))
    return True


def load_data(ti):
    s3_hook = S3Hook(aws_conn_id="minio_conn")
    sp_keys = ti.xcom_pull(task_ids="transform_data", key="sp-keys")
    tt_keys = ti.xcom_pull(task_ids="transform_data", key="tt-keys")

    with closing(SnowflakeHook(snowflake_conn_id="snowflake_conn").get_conn()) as conn:
        cursor = conn.cursor()
        cursor.execute("ALTER SESSION SET TIMEZONE = 'Europe/London'")
        # Each item is its own transaction, so a failure cannot leave one half loaded.
        conn.autocommit(False)
        for load_item, keys in ((load_stop_point, sp_keys), (load_timetable, tt_keys)):
            loaded = 0
            for key in keys:
                data = json.loads(s3_hook.read_key(key=key, bucket_name=BUCKET_NAME))
                loaded += load_item(cursor, data)
                conn.commit()
            logging.info("%s: %s loaded, %s unchanged", load_item.__name__, loaded, len(keys) - loaded)


with DAG(
    dag_id="TFL_DATA_DAG_V2",
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2025, 4, 29),
    # TfL only serves the current timetable, so there is nothing to backfill.
    catchup=False,
    max_active_runs=1
) as dag:
    task1 = PythonOperator(
        task_id="api_call_static_data",
        python_callable=get_api_data
    )
    task2 = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data
    )
    task3 = PythonOperator(
        task_id="load_data",
        python_callable=load_data
    )

    task1 >> task2 >> task3
