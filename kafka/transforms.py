import hashlib
from datetime import datetime
from zoneinfo import ZoneInfo

LONDON = ZoneInfo("Europe/London")

def to_london_time(timestamp):
    if not timestamp:
        return None
    return datetime.fromisoformat(timestamp).astimezone(LONDON).isoformat()


def transform_arrivals(data):
    arrivals = {}
    for arrival in data:
        arrivals[arrival["id"]] = {
            "id": arrival["id"],
            "line_id": arrival.get("lineId"),
            "vehicle_id": arrival.get("vehicleId"),
            "naptan_id": arrival.get("naptanId"),
            "station_name": arrival.get("stationName"),
            "direction": arrival.get("direction"),
            "expected_arrival": to_london_time(arrival.get("expectedArrival")),
            "destination_name": arrival.get("destinationName"),
            "platform_name": arrival.get("platformName"),
            "current_location": arrival.get("currentLocation"),
            "bearing": arrival.get("bearing"),
            "time_to_station": arrival.get("timeToStation"),
            "mode_name": arrival.get("modeName")
        }
    return list(arrivals.values())


def get_disruption_id(line_id, disruption):
    text = f"{line_id}|{disruption.get('type')}|{disruption.get('description')}"
    return hashlib.sha256(text.encode()).hexdigest()


def transform_disruptions(line_id, data):
    disruptions = {}
    for disruption in data:
        disruption_id = get_disruption_id(line_id, disruption)
        disruptions[disruption_id] = {
            "disruption_id": disruption_id,
            "line_id": line_id,
            "category": disruption.get("category"),
            "type": disruption.get("type"),
            "description": disruption.get("description"),
            "is_planned": disruption.get("category") == "PlannedWork",
            "affected_routes": [route.get("name") for route in disruption.get("affectedRoutes", [])],
            "affected_stops": [stop.get("naptanId") for stop in disruption.get("affectedStops", [])],
            "last_updated": to_london_time(disruption.get("lastUpdate"))
        }
    return list(disruptions.values())
