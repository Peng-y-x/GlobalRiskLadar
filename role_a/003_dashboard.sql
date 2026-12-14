-- Apply after role_a/001_namespaces.sql and 002_team.sql.
BEGIN;
SET LOCAL ROLE grr_migrator;
SELECT pg_advisory_xact_lock(hashtext('grr-003'));
CREATE TABLE IF NOT EXISTS serving.dashboard_releases (
    release_id text PRIMARY KEY REFERENCES ops.dataset_releases,
    manifest jsonb NOT NULL CONSTRAINT dashboard_manifest_matches_id CHECK (
        (jsonb_typeof(manifest->'release_id') = 'string'
         AND manifest->>'release_id' = release_id) IS TRUE
    )
);
-- Retain nested evidence verbatim. Partition keys identify individual Parquet tables.
CREATE TABLE IF NOT EXISTS serving.dashboard_rows (
    release_id text REFERENCES serving.dashboard_releases,
    dataset text NOT NULL,
    row_key text NOT NULL,
    payload jsonb NOT NULL,
    PRIMARY KEY (release_id, dataset, row_key)
) PARTITION BY LIST (dataset);
DO $$
DECLARE dataset text;
BEGIN
  FOREACH dataset IN ARRAY ARRAY['assets','asset_cells','scores','exposure','traffic',
    'labels_daily','disruptions','alerts','matches','alert_match_states','drivers']
  LOOP
    EXECUTE format('CREATE TABLE IF NOT EXISTS serving.%I PARTITION OF serving.dashboard_rows FOR VALUES IN (%L)',
                   'dashboard_' || dataset, dataset);
  END LOOP;
END $$;
CREATE INDEX IF NOT EXISTS dashboard_asset_dates ON serving.dashboard_rows
 (release_id,(payload->>'asset_id'),(payload->>'variant'),(payload->>'day'));
CREATE INDEX IF NOT EXISTS dashboard_cell_dates ON serving.dashboard_scores
 (release_id,(payload->>'variant'),(payload->>'day'),(payload->>'cell_id'));
CREATE TABLE IF NOT EXISTS serving.dashboard_current (
    singleton boolean PRIMARY KEY CHECK (singleton),
    release_id text NOT NULL REFERENCES serving.dashboard_releases
);
CREATE OR REPLACE FUNCTION serving.publish_dashboard(candidate text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
  PERFORM pg_advisory_xact_lock(hashtext('grr-dashboard-publish'));
  IF NOT EXISTS (SELECT FROM ops.dataset_releases r JOIN serving.dashboard_releases d USING(release_id)
                 WHERE release_id=candidate AND status='validated' FOR SHARE) THEN
    RAISE EXCEPTION 'Unknown or unvalidated dashboard release';
  END IF;
  INSERT INTO serving.dashboard_current VALUES(true,candidate)
    ON CONFLICT(singleton) DO UPDATE SET release_id=excluded.release_id
    WHERE serving.dashboard_current.release_id <> excluded.release_id;
END $$;
REVOKE ALL ON FUNCTION serving.publish_dashboard(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION serving.publish_dashboard(text) TO grr_publisher;
GRANT SELECT ON serving.dashboard_current, serving.dashboard_releases,
    serving.dashboard_rows TO grr_reader,grr_publisher;
INSERT INTO ops.schema_migrations(version) VALUES(3) ON CONFLICT DO NOTHING;
COMMIT;
