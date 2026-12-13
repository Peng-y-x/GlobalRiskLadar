\set ON_ERROR_STOP on
BEGIN;
SELECT pg_advisory_xact_lock(hashtext('grr-002'));
REVOKE ALL ON DATABASE grr FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
DO $$
DECLARE i int;
BEGIN
  FOR i IN 1..4 LOOP
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='grr_p'||i) THEN
      EXECUTE format('CREATE ROLE grr_p%s LOGIN INHERIT CONNECTION LIMIT 3',i);
    END IF;
    EXECUTE format('GRANT grr_reader, grr_dev_%s TO grr_p%s',i,i);
    EXECUTE format('GRANT CONNECT ON DATABASE grr TO grr_p%s',i);
    EXECUTE format('ALTER ROLE grr_p%s IN DATABASE grr SET search_path = pg_catalog, dev_%s',i,i);
    EXECUTE format('ALTER ROLE grr_p%s SET statement_timeout = %L',i,'60s');
    EXECUTE format('ALTER ROLE grr_p%s SET idle_in_transaction_session_timeout = %L',i,'60s');
  END LOOP;
END $$;
SET LOCAL ROLE grr_migrator;
CREATE TABLE IF NOT EXISTS ops.bronze_inventory(
  release_id text PRIMARY KEY REFERENCES ops.dataset_releases,
  index_sha256 text NOT NULL CHECK(index_sha256 ~ '^[a-f0-9]{64}$'),
  release_days integer NOT NULL CHECK(release_days>0),
  source_zips integer NOT NULL CHECK(source_zips>0),
  accepted_rows bigint NOT NULL CHECK(accepted_rows>=0),
  rejected_rows bigint NOT NULL CHECK(rejected_rows>=0),
  coverage text NOT NULL);
CREATE OR REPLACE VIEW serving.bronze_catalog AS
  SELECT r.release_id,r.manifest_uri,r.schema_version,r.code_version,b.index_sha256,
         b.release_days,b.source_zips,b.accepted_rows,b.rejected_rows,b.coverage
    FROM ops.dataset_releases r JOIN ops.bronze_inventory b USING(release_id)
   WHERE r.status='validated';
GRANT SELECT ON serving.bronze_catalog,ops.bronze_inventory,ops.schema_migrations TO grr_reader;
GRANT SELECT ON ops.bronze_inventory TO grr_publisher;
-- Only the migrator may validate a new candidate. The publisher can move the pointer afterwards.
REVOKE INSERT,UPDATE ON ops.dataset_releases FROM grr_publisher;
INSERT INTO ops.schema_migrations(version) VALUES(2) ON CONFLICT DO NOTHING;
RESET ROLE;
COMMIT;
