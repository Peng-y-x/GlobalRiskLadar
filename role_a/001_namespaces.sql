\set ON_ERROR_STOP on
BEGIN;
SELECT pg_advisory_xact_lock(hashtext('grr-001'));
DO $$
DECLARE n text;
BEGIN
  FOREACH n IN ARRAY ARRAY['grr_migrator','grr_publisher','grr_reader','grr_dev_1','grr_dev_2','grr_dev_3','grr_dev_4'] LOOP
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname=n) THEN
      EXECUTE format('CREATE ROLE %I NOLOGIN',n);
    END IF;
  END LOOP;
END $$;
-- "ops" is the contract used by the release publisher.
CREATE SCHEMA IF NOT EXISTS ops AUTHORIZATION grr_migrator;
CREATE SCHEMA IF NOT EXISTS serving AUTHORIZATION grr_migrator;
SET LOCAL ROLE grr_migrator;
CREATE TABLE IF NOT EXISTS ops.schema_migrations(version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS ops.dataset_releases(
 release_id text PRIMARY KEY, manifest_uri text NOT NULL, schema_version text NOT NULL,
 code_version text NOT NULL, status text NOT NULL CHECK(status IN ('staging','validated')),
 created_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS serving.active_release(
 singleton boolean PRIMARY KEY CHECK(singleton), release_id text NOT NULL REFERENCES ops.dataset_releases);
CREATE OR REPLACE FUNCTION serving.publish(candidate text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
 PERFORM pg_advisory_xact_lock(hashtext('grr-active-release'));
 IF NOT EXISTS(SELECT FROM ops.dataset_releases WHERE release_id=candidate AND status='validated' FOR SHARE) THEN
   RAISE EXCEPTION 'Release has not passed validation';
 END IF;
 INSERT INTO serving.active_release VALUES(true,candidate)
 ON CONFLICT(singleton) DO UPDATE SET release_id=EXCLUDED.release_id;
END $$;
REVOKE ALL ON FUNCTION serving.publish(text) FROM PUBLIC;
GRANT USAGE ON SCHEMA serving, ops TO grr_reader, grr_publisher;
GRANT SELECT ON ops.dataset_releases, serving.active_release TO grr_reader,grr_publisher;
GRANT INSERT, UPDATE ON ops.dataset_releases TO grr_publisher;
GRANT EXECUTE ON FUNCTION serving.publish(text) TO grr_publisher;
INSERT INTO ops.schema_migrations(version) VALUES(1) ON CONFLICT DO NOTHING;
RESET ROLE;
DO $$
DECLARE i integer;
BEGIN
 FOR i IN 1..4 LOOP
   EXECUTE format('CREATE SCHEMA IF NOT EXISTS dev_%s AUTHORIZATION grr_dev_%s',i,i);
 END LOOP;
END $$;
COMMIT;
