CREATE TEMP TABLE standardized AS
WITH limits AS (
    SELECT *, IF(region_kind='country',20,5) AS min_events,
           IF(region_kind='country',10,3) AS min_docs FROM (SELECT * FROM features UNION ALL BY NAME SELECT * FROM features_prior)
), components AS (
    SELECT region_kind, region_id, feature_day, component, current_raw,
           IF(data_complete AND ev>=min_events AND doc>=min_docs, current_raw, NULL) AS eligible_value
    FROM limits, LATERAL (VALUES
        ('V',volume_raw,event_count,document_count),
        ('S',severity_raw,severity_event_count,severity_document_count),
        ('T',tone_raw,event_count,tone_document_count),
        ('G',NULL,0,0)
    ) v(component,current_raw,ev,doc)
    WHERE component='V' OR feature_day >= DATE '2023-12-26'
), history AS (
    SELECT *, count(eligible_value) OVER prior AS valid_days,
           avg(eligible_value) OVER prior AS mean, stddev_samp(eligible_value) OVER prior AS sample_sd
    FROM components
    WINDOW prior AS (PARTITION BY region_kind,region_id,component ORDER BY feature_day
        RANGE BETWEEN INTERVAL 90 DAY PRECEDING AND INTERVAL 1 DAY PRECEDING)
)
SELECT *, CASE WHEN valid_days>=60 THEN standardize(eligible_value, mean, sample_sd) END AS z_value
FROM history WHERE feature_day >= DATE '2023-12-20';

CREATE TEMP TABLE persistence AS
WITH daily AS (
    SELECT region_kind,region_id,feature_day,
           IF(count(z_value) OVER week_days=7,
              count(*) FILTER (z_value>2) OVER week_days,NULL)::DOUBLE AS hits
    FROM standardized WHERE component='V'
    WINDOW week_days AS (PARTITION BY region_kind,region_id ORDER BY feature_day
        RANGE BETWEEN INTERVAL 6 DAY PRECEDING AND CURRENT ROW)
), history AS (
    SELECT region_kind,region_id,feature_day,hits AS current_raw,
           count(*) OVER prior AS observed_history_days,
           count(hits) OVER prior AS valid_days, avg(hits) OVER prior AS mean,
           stddev_samp(hits) OVER prior AS sample_sd
    FROM daily
    WINDOW prior AS (PARTITION BY region_kind,region_id ORDER BY feature_day
        RANGE BETWEEN INTERVAL 90 DAY PRECEDING AND INTERVAL 1 DAY PRECEDING)
)
SELECT *, IF(valid_days>=60,standardize(current_raw,mean,sample_sd),NULL) AS z_value
FROM history WHERE feature_day=DATE '2024-03-25';

CREATE TEMP TABLE scores AS
WITH core_values AS (
    SELECT region_kind,region_id,feature_day,
           IF(count(z_value)=3,sum(z_value),NULL) AS total
    FROM standardized WHERE feature_day=DATE '2024-03-25' AND component IN ('V','S','T')
    GROUP BY region_kind,region_id,feature_day
), values_by_variant AS (
    SELECT region_kind,region_id,feature_day,variant,
           IF(variant='core',(total+z_value)/4,NULL) AS u
    FROM core_values JOIN persistence USING(region_kind,region_id,feature_day)
    CROSS JOIN (VALUES ('core'), ('gkg')) v(variant)
)
SELECT *, 'grr.'||variant||'.v1.proposed' AS model_version, CASE WHEN u>=0 THEN 100/(1+exp(-u)) ELSE 100*exp(u)/(1+exp(u)) END AS score
FROM values_by_variant;

CREATE TEMP TABLE exposure AS
WITH support AS (
    SELECT asset_id, count(score) AS observed_cells,
           coalesce(sum(weight) FILTER (score IS NOT NULL),0)/sum(weight) AS coverage,
           sum(weight*score)/nullif(sum(weight) FILTER (score IS NOT NULL),0) AS weighted
    FROM mapping LEFT JOIN scores ON region_kind='cell' AND variant='core' AND region_id=cell_id
    GROUP BY asset_id
)
SELECT asset_id, observed_cells, coverage, IF(observed_cells>=2 AND coverage>=0.2,weighted,NULL) AS score
FROM support;
