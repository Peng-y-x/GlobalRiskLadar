CREATE TEMP TABLE thresholds AS
WITH history AS (
    SELECT region_kind, region_id, variant, model_version, count(*) AS observed,
           count(score) AS n, list(score ORDER BY score) FILTER (score IS NOT NULL) AS ordered
    FROM scores_prior
    WHERE feature_day >= DATE '2023-03-26' AND feature_day < DATE '2024-03-25'
    GROUP BY ALL
), ranked AS (
    SELECT s.*, coalesce(observed,0) AS threshold_observed_days,
           coalesce(n,0) AS threshold_valid_days,
           IF(n>0, (98*n+99)//100, NULL) AS threshold_order_statistic_rank,
           IF(n>=300, ordered[threshold_order_statistic_rank], NULL) AS threshold
    FROM scores s LEFT JOIN history USING(region_kind,region_id,variant,model_version)
)
SELECT *, 365-threshold_observed_days AS threshold_missing_calendar_days,
       threshold_observed_days-threshold_valid_days AS threshold_ineligible_days,
       IF(threshold IS NULL,'insufficient_threshold_history','reference_available') AS threshold_status,
       score>threshold AS reference_crossing
FROM ranked;
