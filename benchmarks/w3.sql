-- Parsed assignments shared with Spark. check_gkg.py audits the parser separately.
CREATE TEMP TABLE pairs AS
WITH chosen AS (
    SELECT document_id, observation_id, record_id, available_at::DATE AS feature_day, gkg_assignments
    FROM gkg WHERE accepted AND feed='gkg'
    QUALIFY row_number() OVER (
        PARTITION BY document_id, available_at::DATE
        ORDER BY available_at DESC, record_id DESC, observation_id DESC
    )=1
)
SELECT document_id, observation_id, record_id, feature_day, r.region_kind, r.region_id,
       NULL::BOOLEAN AS approved_theme_match, 'pending_dictionary_approval' AS theme_status
FROM chosen, unnest(gkg_assignments) AS t(r);

CREATE TEMP TABLE regions AS
SELECT region_kind, region_id, feature_day, count(DISTINCT document_id) AS region_article_count,
       count(approved_theme_match) AS theme_evaluable_count, NULL::DOUBLE AS gkg_raw
FROM pairs GROUP BY region_kind, region_id, feature_day;
