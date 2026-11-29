INSERT INTO daily_report (day, device_id, events_cnt, avg_value, late_cnt, recalculated_at)
SELECT event_time::date, device_id, count(*), avg(value),
       count(*) FILTER (WHERE is_late), now()
FROM events
GROUP BY 1, 2
ON CONFLICT (day, device_id) DO UPDATE
SET events_cnt = EXCLUDED.events_cnt,
    avg_value = EXCLUDED.avg_value,
    late_cnt = EXCLUDED.late_cnt,
    recalculated_at = EXCLUDED.recalculated_at;

SELECT count(*) AS rows_in_events, count(DISTINCT event_id) AS distinct_ids FROM events;

SELECT (SELECT sum(events_cnt) FROM daily_report) AS in_daily,
       (SELECT count(*) FROM events) AS in_events;

SELECT (SELECT sum(cnt) FROM live_metrics) AS in_live,
       (SELECT count(*) FROM events) AS in_events,
       (SELECT count(*) FROM events WHERE is_late) AS late_events;
