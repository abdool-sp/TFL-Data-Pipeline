from transforms import to_london_time, transform_arrivals, transform_disruptions

def test_to_london_time_in_summer():
    result = to_london_time("2026-07-01T12:00:00Z")
    assert result == "2026-07-01T13:00:00+01:00"


def test_to_london_time_in_winter():
    result = to_london_time("2026-12-01T12:00:00Z")
    assert result == "2026-12-01T12:00:00+00:00"

def test_transform_arrivals_renames_fields():
    data = [{
        "id": "1",
        "lineId": "victoria",
        "naptanId": "940GZZLUEUS",
        "expectedArrival": "2026-01-15T12:00:00Z"
    }]

    result = transform_arrivals(data)

    assert len(result) == 1
    assert result[0]["line_id"] == "victoria"
    assert result[0]["naptan_id"] == "940GZZLUEUS"
    assert result[0]["expected_arrival"] == "2026-01-15T12:00:00+00:00"

def test_transform_arrivals_keeps_last_duplicate():
    data = [
        {"id": "1", "timeToStation": 300},
        {"id": "1", "timeToStation": 60}
    ]

    result = transform_arrivals(data)

    assert len(result) == 1
    assert result[0]["time_to_station"] == 60

# Some brixton trains arrive with no direction
def test_transform_arrivals_handles_missing_fields():
    result = transform_arrivals([{"id": "1"}])

    assert result[0]["direction"] is None
    assert result[0]["expected_arrival"] is None

def test_same_disruption_gets_same_id():
    data = [{"type": "lineInfo", "description": "Minor delays"}]

    first = transform_disruptions("victoria", data)
    second = transform_disruptions("victoria", data)

    assert first[0]["disruption_id"] == second[0]["disruption_id"]

def test_same_disruption_gets_different_id():
    data = [{"type": "lineInfo", "description": "Minor delays"}]

    first = transform_disruptions("victoria", data)
    second = transform_disruptions("24", data)

    assert first[0]["disruption_id"] != second[0]["disruption_id"]

def test_planned_work_is_marked_as_planned():
    data = [{"type": "lineInfo", "description": "Minor delays", "category": "PlannedWork"}]
    
    result = transform_disruptions("victoria",data)

    assert result[0]["is_planned"] == True
