CREATE OR REPLACE TABLE window_fact (
    row_key INT64,
    join_key INT64,
    measure DECIMAL(20, 8),
    event_time TIMESTAMP,
    hidden BOOLEAN
);
