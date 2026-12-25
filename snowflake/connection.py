import json

import snowflake.connector
from dotenv import load_dotenv
from pathlib import Path
import os


env_path = Path(__file__).resolve().parent.parent / '.env'
load_dotenv(dotenv_path=env_path)


user = os.getenv("SNOWFLAKE_USER")
private_key_file = os.getenv("SNOWFLAKE_PRIVATE_KEY_PATH")
account = os.getenv("SNOWFLAKE_ACCOUNT")
warehouse = os.getenv("SNOWFLAKE_WAREHOUSE")
database = os.getenv("SNOWFLAKE_DATABASE")
schema = os.getenv("SNOWFLAKE_SCHEMA")
role = os.getenv("SNOWFLAKE_ROLE")

con = snowflake.connector.connect(
    user=user,
    private_key_file=private_key_file,
    account=account,
    warehouse = warehouse,
    database=database,
    schema=schema,
    role=role,
    client_session_keep_alive=True,
    session_parameters={
        'QUERY_TAG': 'TflOpenDATAKafkaConsumer',
    }
)
print(f"Connected as {user} to {account}")
con.cursor().execute("ALTER SESSION SET TIMEZONE = 'Europe/London';")


def get_placeholders(row_count, column_count):
    row = "(" + ",".join(["%s"] * column_count) + ")"
    return ",".join([row] * row_count)


def save_arrivals(arrivals):
    if not arrivals:
        return
    values = [value for arrival in arrivals for value in arrival.values()]
    query = f"""
        MERGE INTO arrivals t
        USING (
            SELECT
                column1 AS id,
                column2 AS line_id,
                column3 AS vehicle_id,
                column4 AS naptan_id,
                column5 AS station_name,
                column6 AS direction,
                TO_TIMESTAMP_TZ(column7) AS expected_arrival,
                column8 AS destination_name,
                column9 AS platform_name,
                column10 AS current_location,
                column11 AS bearing,
                column12 AS time_to_station,
                column13 AS mode_name
            FROM VALUES {get_placeholders(len(arrivals), 13)}
        ) s
        ON t.id = s.id
            AND ABS(DATEDIFF('minute', t.expected_arrival, s.expected_arrival)) <= 30
        WHEN MATCHED THEN UPDATE SET
            expected_arrival = s.expected_arrival,
            time_to_station = s.time_to_station,
            current_location = s.current_location,
            platform_name = s.platform_name,
            destination_name = s.destination_name
        WHEN NOT MATCHED THEN INSERT (
            id, line_id, vehicle_id, naptan_id, stop_point_id, station_name, direction, expected_arrival,
            destination_name, platform_name, current_location, bearing, time_to_station, mode_name
        ) VALUES (
            s.id, s.line_id, s.vehicle_id, s.naptan_id, s.naptan_id, s.station_name, s.direction, s.expected_arrival,
            s.destination_name, s.platform_name, s.current_location, s.bearing, s.time_to_station, s.mode_name
        )
    """
    con.cursor().execute(query, values)


def save_disruptions(line_id, disruptions):
    cursor = con.cursor()
    cursor.execute("UPDATE disruptions SET is_active = FALSE WHERE line_id = %s AND is_active", (line_id,))
    if not disruptions:
        return
    values = []
    for d in disruptions:
        values.extend([
            d["disruption_id"], d["line_id"], d["category"], d["type"], d["description"], d["is_planned"],
            json.dumps(d["affected_routes"]), json.dumps(d["affected_stops"]), d["last_updated"]
        ])
    query = f"""
        MERGE INTO disruptions t
        USING (
            SELECT
                column1 AS disruption_id,
                column2 AS line_id,
                column3 AS category,
                column4 AS type,
                column5 AS description,
                column6 AS is_planned,
                PARSE_JSON(column7)::ARRAY AS affected_routes,
                PARSE_JSON(column8)::ARRAY AS affected_stops,
                TO_TIMESTAMP_TZ(column9) AS last_updated
            FROM VALUES {get_placeholders(len(disruptions), 9)}
        ) s
        ON t.disruption_id = s.disruption_id
        WHEN MATCHED THEN UPDATE SET
            is_active = TRUE,
            category = s.category,
            is_planned = s.is_planned,
            affected_routes = s.affected_routes,
            affected_stops = s.affected_stops,
            last_updated = s.last_updated
        WHEN NOT MATCHED THEN INSERT (
            disruption_id, line_id, category, type, description, is_planned,
            affected_routes, affected_stops, last_updated, is_active
        ) VALUES (
            s.disruption_id, s.line_id, s.category, s.type, s.description, s.is_planned,
            s.affected_routes, s.affected_stops, s.last_updated, TRUE
        )
    """
    cursor.execute(query, values)
