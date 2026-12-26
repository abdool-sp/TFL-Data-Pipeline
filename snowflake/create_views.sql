ALTER SESSION SET TIMEZONE = 'Europe/London';
use DATABASE TFL_OPEN_DATA;

use schema tfl_data;


CREATE OR REPLACE VIEW busiest_stops_7days AS
SELECT
    a.stop_point_id,
    s.common_name || COALESCE(' (' || s.indicator || ')', '') AS stop_name,
    COUNT(*) AS total_arrivals_7d
FROM
    tfl_data.arrivals a
JOIN
    tfl_data.stop_points s ON a.stop_point_id = s.stop_point_id
WHERE
    a.expected_arrival BETWEEN DATEADD(DAY, -7, CURRENT_TIMESTAMP()) AND CURRENT_TIMESTAMP()
GROUP BY
    a.stop_point_id, stop_name
ORDER BY
    total_arrivals_7d DESC
LIMIT 50;

CREATE OR REPLACE VIEW busiest_stops_1hour AS
SELECT
    a.stop_point_id,
    s.common_name || COALESCE(' (' || s.indicator || ')', '') AS stop_name,
    COUNT(*) AS arrivals_count
FROM
    tfl_data.arrivals a
JOIN
    tfl_data.stop_points s ON a.stop_point_id = s.stop_point_id
WHERE
    a.expected_arrival BETWEEN DATEADD(HOUR, -1, CURRENT_TIMESTAMP()) AND CURRENT_TIMESTAMP()
GROUP BY
    a.stop_point_id, stop_name
ORDER BY
    arrivals_count DESC
LIMIT 10;


CREATE OR REPLACE VIEW busiest_service_days AS
SELECT
    tt.line_id,
    REPLACE(REPLACE(service_day.name, ' - ', ' to '), ' (also Good Friday)', '') AS day_of_week,
    COUNT(*) AS scheduled_services
FROM
    tfl_data.timetables tt
JOIN tfl_data.schedules s ON s.timetable_id = tt.id
JOIN tfl_data.service_days service_day ON s.service_day_id = service_day.id
GROUP BY
    line_id, day_of_week
ORDER BY
    scheduled_services DESC;

CREATE OR REPLACE VIEW next_arrivals AS
WITH next_arrivals AS (
    SELECT
        stop_point_id,
        station_name,
        line_id,
        destination_name,
        expected_arrival,
        ROW_NUMBER() OVER (
            PARTITION BY stop_point_id
            ORDER BY expected_arrival ASC
        ) AS rn
    FROM
        tfl_data.arrivals
    WHERE
        expected_arrival >= CURRENT_TIMESTAMP()
)
SELECT
    a.stop_point_id,
    COALESCE(s.common_name, a.station_name) || COALESCE(' (' || s.indicator || ')', '') AS stop_name,
    a.line_id,
    a.destination_name,
    a.expected_arrival
FROM
    next_arrivals a
LEFT JOIN
    tfl_data.stop_points s ON a.stop_point_id = s.stop_point_id
WHERE
    a.rn = 1
ORDER BY
    a.expected_arrival ASC;

CREATE OR REPLACE VIEW active_disruptions AS
SELECT
    line_id,
    category,
    description,
    is_planned,
    last_updated
FROM
    tfl_data.disruptions
WHERE
    is_active
ORDER BY
    last_updated DESC;

-- Actual gap between consecutive services at each stop.
-- The last prediction for a service is used as its arrival time.
CREATE OR REPLACE VIEW actual_gaps AS
WITH collected_hours AS (
    -- Only hours with new data in every 5 minute slot, so pipeline downtime isn't counted as a service gap
    SELECT
        DATE_TRUNC('HOUR', CONVERT_TIMEZONE('Europe/London', created_at))::TIMESTAMP_NTZ AS collected_hour
    FROM
        tfl_data.arrivals
    WHERE
        created_at < DATE_TRUNC('HOUR', CURRENT_TIMESTAMP())
    GROUP BY
        collected_hour
    HAVING
        COUNT(DISTINCT FLOOR(MINUTE(created_at) / 5)) = 12
),
completed_arrivals AS (
    SELECT
        line_id,
        stop_point_id,
        -- TfL sometimes sends the wrong direction for tube trains, the platform name is reliable
        CASE
            WHEN platform_name LIKE 'Southbound%' THEN 'inbound'
            WHEN platform_name LIKE 'Northbound%' THEN 'outbound'
            ELSE direction
        END AS direction,
        CONVERT_TIMEZONE('Europe/London', expected_arrival)::TIMESTAMP_NTZ AS arrived_at
    FROM
        tfl_data.arrivals
    WHERE
        expected_arrival <= CURRENT_TIMESTAMP()
        AND time_to_station <= 120
        AND stop_point_id <> '940GZZLUBXN' -- Brixton is a terminus: arrivals can't be compared with timetabled departures
)
SELECT
    a.line_id,
    a.stop_point_id,
    a.direction,
    a.arrived_at,
    LAG(a.arrived_at) OVER (
        PARTITION BY a.line_id, a.stop_point_id, a.direction
        ORDER BY a.arrived_at
    ) AS previous_arrival,
    IFF(
        DATEDIFF('HOUR', previous_arrival, a.arrived_at) <= 1,
        DATEDIFF('SECOND', previous_arrival, a.arrived_at) / 60::FLOAT,
        NULL
    ) AS gap_minutes
FROM
    completed_arrivals a
JOIN
    collected_hours c ON DATE_TRUNC('HOUR', a.arrived_at) = c.collected_hour
WHERE
    HOUR(a.arrived_at) >= 6
    -- Bank holidays run a different timetable
    AND a.arrived_at::DATE NOT IN (
        '2026-12-25', '2026-12-26', '2026-12-28', '2027-01-01', '2027-03-26', '2027-03-29',
        '2027-05-03', '2027-05-31', '2027-08-30', '2027-12-27', '2027-12-28'
    );

-- Timetabled gap between consecutive services at each stop
CREATE OR REPLACE VIEW scheduled_gaps AS
SELECT
    tt.line_id,
    tt.from_stop_id AS stop_point_id,
    tt.direction,
    REPLACE(REPLACE(service_day.name, ' - ', ' to '), ' (also Good Friday)', '') AS day_type,
    s.time AS scheduled_time,
    DATEDIFF('SECOND', LAG(s.time) OVER (
        PARTITION BY tt.id, s.service_day_id
        ORDER BY s.time
    ), s.time) / 60::FLOAT AS gap_minutes
FROM
    tfl_data.timetables tt
JOIN tfl_data.schedules s ON s.timetable_id = tt.id
JOIN tfl_data.service_days service_day ON s.service_day_id = service_day.id;

-- Hourly comparison of actual and timetabled service.
-- Average wait = SUM(gap^2) / (2 * SUM(gap)), so bunched services score worse than evenly spaced ones.
-- Excess wait is the actual average wait minus the timetabled one, the measure TfL uses for frequent bus routes.
CREATE OR REPLACE VIEW service_performance AS
WITH actual AS (
    SELECT
        line_id,
        stop_point_id,
        direction,
        arrived_at::DATE AS service_date,
        HOUR(arrived_at) AS service_hour,
        CASE DAYOFWEEKISO(arrived_at)
            WHEN 5 THEN 'Friday'
            WHEN 6 THEN 'Saturday'
            WHEN 7 THEN 'Sunday'
            ELSE 'Monday to Thursday'
        END AS day_type,
        COUNT(*) AS services,
        AVG(gap_minutes) AS average_gap,
        MAX(gap_minutes) AS longest_gap,
        SUM(SQUARE(gap_minutes)) / NULLIF(2 * SUM(gap_minutes), 0) AS average_wait
    FROM
        tfl_data.actual_gaps
    GROUP BY
        line_id, stop_point_id, direction, service_date, service_hour, day_type
),
scheduled AS (
    SELECT
        line_id,
        stop_point_id,
        direction,
        day_type,
        HOUR(scheduled_time) AS service_hour,
        COUNT(*) AS services,
        AVG(gap_minutes) AS average_gap,
        SUM(SQUARE(gap_minutes)) / NULLIF(2 * SUM(gap_minutes), 0) AS average_wait
    FROM
        tfl_data.scheduled_gaps
    GROUP BY
        line_id, stop_point_id, direction, day_type, service_hour
)
SELECT
    a.service_date,
    a.service_hour,
    a.line_id,
    sp.common_name || COALESCE(' (' || sp.indicator || ')', '') AS stop_name,
    a.direction,
    s.services AS scheduled_services,
    a.services AS actual_services,
    s.average_gap AS scheduled_gap,
    a.average_gap AS actual_gap,
    a.longest_gap,
    a.average_wait - s.average_wait AS excess_wait
FROM
    actual a
JOIN
    scheduled s ON a.line_id = s.line_id
        AND a.stop_point_id = s.stop_point_id
        AND a.direction = s.direction
        AND a.day_type = s.day_type
        AND a.service_hour = s.service_hour
JOIN
    tfl_data.stop_points sp ON a.stop_point_id = sp.stop_point_id;
