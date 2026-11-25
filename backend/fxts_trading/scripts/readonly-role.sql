-- One-time setup: the read-only role fxts_gateway reads this database through.
--
-- The gateway never writes here. It reads the three gateway_* views that
-- internal/repo/schema.sql creates at startup, so run this AFTER trading has
-- started at least once against the database:
--
--   podman compose up -d postgres
--   cd fxts_trading && go run ./cmd/server      # applies the schema, then exit
--   psql 'postgres://fxts:fxts@127.0.0.1:5433/fxts_trading' -f scripts/readonly-role.sql
--
-- Replace the password before running, or set it afterwards with
-- `ALTER ROLE fxts_gateway WITH LOGIN PASSWORD '...'`. The gateway's own
-- TRADING_DATABASE_URL is what carries it.
--
-- The grant is deliberately the smallest one that makes the reads work:
-- CONNECT, USAGE, and SELECT on the three views. No SELECT on accounts, orders
-- or closes — the views run as their owner (security_invoker = false), which is
-- the only reason that is possible. No INSERT, UPDATE, DELETE or TRUNCATE
-- anywhere, and nothing else in the database.
DO $$
BEGIN
    CREATE ROLE fxts_gateway WITH LOGIN PASSWORD 'replace-me' CONNECTION LIMIT 20;
EXCEPTION WHEN duplicate_object THEN
    NULL;
END
$$;

GRANT CONNECT ON DATABASE fxts_trading TO fxts_gateway;
GRANT USAGE ON SCHEMA public TO fxts_gateway;

GRANT SELECT ON gateway_accounts, gateway_orders, gateway_closes TO fxts_gateway;

-- What the role can reach, for a human checking the setup by eye.
SELECT table_name
FROM information_schema.tables
WHERE table_schema = 'public' AND table_name LIKE 'gateway_%'
ORDER BY table_name;
