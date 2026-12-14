CREATE TEMP TABLE members AS
WITH events AS (
    SELECT event_key, assignments, quad_class, goldstein
    FROM core WHERE accepted AND feed='events'
    QUALIFY row_number() OVER (
        PARTITION BY event_key ORDER BY available_at DESC, record_id DESC, observation_id DESC
    )=1
)
SELECT DISTINCT event_key, quad_class, goldstein, r.region_kind, r.region_id
FROM events, unnest(assignments) AS t(r);

CREATE TEMP TABLE documents AS
SELECT event_key, document_id, available_at, record_id, observation_id, tone,
       count(*) OVER (PARTITION BY event_key, document_id) AS mentions
FROM core WHERE accepted AND feed='mentions'
QUALIFY row_number() OVER (
    PARTITION BY event_key, document_id ORDER BY available_at DESC, record_id DESC, observation_id DESC
)=1;

CREATE TEMP TABLE daily AS
WITH weights AS (
    SELECT event_key, count(*) AS n, sum(mentions) AS mentions FROM documents GROUP BY event_key
), stats AS (
    SELECT region_kind, region_id, count(*) AS event_count,
           count(*) FILTER (quad_class IN (3,4)) AS conflict_event_count,
           count(*) FILTER (quad_class IS NULL) AS invalid_quad_class_count,
           count(*) FILTER (goldstein IS NULL) AS invalid_goldstein_event_count,
           count(*) FILTER (n IS NULL) AS events_without_documents,
           coalesce(sum(n),0) AS event_document_count,
           coalesce(sum(mentions),0) AS matched_mention_count,
           count(*) FILTER (goldstein IS NOT NULL AND n>0) AS severity_event_count,
           coalesce(fsum(-goldstein*n),0) AS severity_numerator,
           coalesce(sum(n) FILTER (goldstein IS NOT NULL),0) AS severity_denominator
    FROM members LEFT JOIN weights USING(event_key) GROUP BY region_kind, region_id
), ranked AS (
    SELECT region_kind, region_id, document_id, tone,
           bool_or(goldstein IS NOT NULL) OVER article AS valid_severity,
           row_number() OVER (article ORDER BY available_at DESC, record_id DESC, observation_id DESC) AS priority
    FROM members JOIN documents USING(event_key)
    WINDOW article AS (PARTITION BY region_kind, region_id, document_id)
), tones AS (
    SELECT region_kind, region_id, count(*) AS document_count, count(tone) AS tone_document_count,
           count(*) FILTER (valid_severity AND document_id IS NOT NULL) AS severity_document_count,
           fsum(tone) AS tone_sum
    FROM ranked WHERE priority=1 GROUP BY region_kind, region_id
)
SELECT stats.*, DATE '2024-03-25' AS feature_day,
       coalesce(document_count,0) AS document_count, coalesce(tone_document_count,0) AS tone_document_count,
       coalesce(severity_document_count,0) AS severity_document_count, coalesce(tone_sum,0) AS tone_sum,
       coalesce(document_count-tone_document_count,0) AS tone_missing_document_count,
       conflict_event_count/event_count AS volume_raw,
       severity_numerator/nullif(severity_denominator,0) AS severity_raw,
       -tone_sum/nullif(tone_document_count,0) AS tone_raw
FROM stats LEFT JOIN tones USING(region_kind, region_id);
