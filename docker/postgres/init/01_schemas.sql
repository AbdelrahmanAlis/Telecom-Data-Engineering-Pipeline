-- Runs ONCE, the first time the warehouse volume is created.
-- (To re-run: docker compose down -v   -- this DELETES the warehouse data)
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS ops;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
