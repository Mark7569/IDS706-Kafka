SELECT 'raw_events', COUNT(*)::text FROM market_trades
UNION ALL
SELECT 'analytics_events', COUNT(*)::text FROM analytics_processed_events
UNION ALL
SELECT 'aggregate_count', COALESCE(SUM(event_count), 0)::text
FROM market_minute_stats
UNION ALL
SELECT 'model_scores', COUNT(*)::text FROM market_anomaly_scores
UNION ALL
SELECT 'aggregate_fingerprint',
       md5(COALESCE(string_agg(
           row_to_json(s)::text,
           E'\n' ORDER BY run_id, symbol, window_start
       ), ''))
FROM market_minute_stats s
UNION ALL
SELECT 'model_state_fingerprint',
       md5(COALESCE(string_agg(
           row_to_json(s)::text,
           E'\n' ORDER BY run_id, symbol
       ), ''))
FROM sequence_model_state s
ORDER BY 1;
