-- Initialize schemas and read-only role for analytics & Project 3 Text-to-SQL
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;
CREATE SCHEMA IF NOT EXISTS quarantine;

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'smard_ro') THEN
        CREATE ROLE smard_ro WITH LOGIN PASSWORD 'smard_ro_password';
    END IF;
END
$$;

GRANT USAGE ON SCHEMA staging, marts TO smard_ro;
ALTER DEFAULT PRIVILEGES IN SCHEMA staging GRANT SELECT ON TABLES TO smard_ro;
ALTER DEFAULT PRIVILEGES IN SCHEMA marts GRANT SELECT ON TABLES TO smard_ro;
