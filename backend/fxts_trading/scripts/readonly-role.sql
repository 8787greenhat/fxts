-- One-time setup: the read-only roles that read this database through views.
--
-- Two readers, and neither writes anything here:
--
--   fxts_gateway  SELECT on gateway_accounts, gateway_orders, gateway_closes
--                 (docs/adr/fxts_trading/0012) — the three projections GET /accounts and
--                 GET /orders answer from.
--   fxts_risk     SELECT on gateway_accounts and gateway_orders only
--                 (docs/adr/fxts_trading/0013) — the risk engine's whole book. Not
--                 gateway_closes: a close's post-state reaches that service on
--                 fx.trades, and reading closes would be a second path to the same
--                 fact, with the same chance of disagreeing about it.
--
-- Both read the three gateway_* views that internal/repo/schema.sql creates at
-- startup, so run this AFTER trading has started at least once against the database:
--
--   podman compose --profile kafka up -d                     # postgres + redpanda + topics
--   cd backend/fxts_trading && go run ./cmd/tradingd              # applies schema.sql; stop it once the views exist
--   cd ../.. && psql 'postgres://fxts:fxts@127.0.0.1:5433/fxts_trading' \
--     -f backend/fxts_trading/scripts/readonly-role.sql
--
-- tradingd is the only binary that applies the schema, and it needs its broker to
-- start: config refuses to run without MQ_KIND and the endpoints it names, so a
-- database alone is not enough to reach the point where the views exist.
--
-- Replace the passwords before running, or set them afterwards with
-- `ALTER ROLE fxts_gateway WITH LOGIN PASSWORD '...'`. Each reader's own
-- TRADING_DATABASE_URL is what carries its password.
--
-- The grants are deliberately the smallest ones that make the reads work: CONNECT,
-- USAGE, and SELECT on named views. No SELECT on accounts, orders or closes — the
-- views run as their owner (security_invoker = false), which is the only reason that
-- is possible. No INSERT, UPDATE, DELETE or TRUNCATE anywhere, and nothing else in
-- the database.
DO $$
BEGIN
    CREATE ROLE fxts_gateway WITH LOGIN PASSWORD 'replace-me' CONNECTION LIMIT 20;
EXCEPTION WHEN duplicate_object THEN
    NULL;
END
$$;

DO $$
BEGIN
    -- Eight, which is the pool ceiling this service's own DB_MAX_CONNS defaults to.
    -- A role limit below that would turn a pool setting into a startup failure that
    -- names Postgres instead of the config; a limit above it is a ceiling nobody
    -- owns. A reconcile is two queries on one timer, so this role is never the thing
    -- competing for connections.
    CREATE ROLE fxts_risk WITH LOGIN PASSWORD 'replace-me' CONNECTION LIMIT 8;
EXCEPTION WHEN duplicate_object THEN
    NULL;
END
$$;

GRANT CONNECT ON DATABASE fxts_trading TO fxts_gateway;
GRANT USAGE ON SCHEMA public TO fxts_gateway;

GRANT SELECT ON gateway_accounts, gateway_orders, gateway_closes TO fxts_gateway;

GRANT CONNECT ON DATABASE fxts_trading TO fxts_risk;
GRANT USAGE ON SCHEMA public TO fxts_risk;

GRANT SELECT ON gateway_accounts, gateway_orders TO fxts_risk;

-- What each role can reach, for a human checking the setup by eye. Exactly five rows
-- is the whole read contract: three for the gateway, two for the risk engine, and no
-- base table anywhere.
SELECT grantee, table_name, privilege_type
FROM information_schema.table_privileges
WHERE grantee IN ('fxts_gateway', 'fxts_risk')
  AND table_schema = 'public'
ORDER BY grantee, table_name;
