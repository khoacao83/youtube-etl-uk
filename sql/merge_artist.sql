MERGE `${CLEAN}.artists` AS T
USING (
    SELECT * EXCEPT (rn)
    FROM (
        SELECT *,
            ROW_NUMBER() OVER (
                PARTITION BY artist_id, chart_week_start
                ORDER BY load_timestamp DESC
            ) AS rn
        FROM `${RAW}.staging_artists`
        WHERE run_id = @run_id
    )
    WHERE rn = 1
) AS S
ON  T.artist_id = S.artist_id
AND T.chart_week_start = S.chart_week_start

WHEN MATCHED THEN UPDATE SET
    rank = S.rank,
    artist_name = S.artist_name,
    chart_week_end = S.chart_week_end,
    source_url = S.source_url,
    chart_artist_url = S.chart_artist_url,
    run_id = S.run_id,
    fetched_at = S.fetched_at,
    load_timestamp = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN INSERT (
    artist_id, rank, artist_name, chart_week_start, chart_week_end,
    source_url, chart_artist_url, run_id, fetched_at, load_timestamp
) VALUES (
    S.artist_id, S.rank, S.artist_name, S.chart_week_start, S.chart_week_end,
    S.source_url, S.chart_artist_url, S.run_id, S.fetched_at, CURRENT_TIMESTAMP()
);