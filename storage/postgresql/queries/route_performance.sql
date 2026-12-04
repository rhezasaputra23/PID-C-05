WITH route_performance AS (
    SELECT
        route.route_id,
        route.route_name,
        COUNT(visit.stop_visit_key) AS scheduled_visit_count,
        COUNT(visit.stop_visit_key) FILTER (
            WHERE NOT visit.is_missed
        ) AS observed_arrival_count,
        COUNT(visit.stop_visit_key) FILTER (
            WHERE visit.is_missed
        ) AS missed_stop_count,
        COUNT(visit.stop_visit_key) FILTER (
            WHERE visit.is_on_time
        ) AS on_time_arrival_count,
        ROUND(
            100.0 * COUNT(visit.stop_visit_key) FILTER (WHERE visit.is_on_time)
            / NULLIF(COUNT(visit.stop_visit_key), 0),
            2
        ) AS on_time_rate_pct,
        ROUND(
            AVG(visit.delay_seconds) FILTER (WHERE NOT visit.is_missed) / 60.0,
            2
        ) AS average_arrival_delay_minutes
    FROM warehouse.dim_route AS route
    JOIN warehouse.fact_stop_visit AS visit
        ON visit.route_key = route.route_key
    JOIN warehouse.dim_date AS scheduled_date
        ON scheduled_date.date_key = visit.scheduled_date_key
    WHERE scheduled_date.calendar_date >= CURRENT_DATE - 6
      AND scheduled_date.calendar_date < CURRENT_DATE + 1
    GROUP BY route.route_id, route.route_name
)
SELECT
    route_id,
    route_name,
    scheduled_visit_count,
    observed_arrival_count,
    missed_stop_count,
    on_time_arrival_count,
    on_time_rate_pct,
    average_arrival_delay_minutes,
    RANK() OVER (ORDER BY on_time_rate_pct DESC) AS performance_rank
FROM route_performance
ORDER BY performance_rank, route_id;
