# Database

One Postgres 17 instance, two tables, one DDL file. `internal/repo/schema.sql`
is embedded into the binary and applied at every startup, so a fresh database is
ready the first time the process connects and a restart is a no-op. Every
statement is idempotent: `CREATE TABLE IF NOT EXISTS` and
`CREATE UNIQUE INDEX IF NOT EXISTS`.

There is no migration tool yet. `docs/TODO.md` covers what happens the first time
a column has to change.

## users

```sql
CREATE TABLE IF NOT EXISTS users (
    id            uuid PRIMARY KEY,
    username      text NOT NULL CONSTRAINT users_username_unique UNIQUE,
    email         text NOT NULL,
    password_hash text NOT NULL,
    role          text NOT NULL DEFAULT 'user' CONSTRAINT users_role_allowed CHECK (role IN ('user', 'admin')),
    status        text NOT NULL DEFAULT 'active' CONSTRAINT users_status_allowed CHECK (status IN ('active', 'suspended')),
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS users_email_lower_unique ON users (lower(email));
```

**`id`** is a UUIDv7 generated in Go, not by the database. It is the identity
every token claim carries, so it is immutable: renaming an account updates
`username` and leaves `id` alone, which is why existing tokens keep working.
UUIDv7 sorts by creation time, which keeps the primary key b-tree appending
instead of scattering inserts.

**`username`** is stored lowercase because that is how it is matched on login.
The service normalizes before inserting, so the unique constraint is the whole
case-insensitivity story and no index expression is needed.

**`email`** is stored exactly as the user typed it — that is the address they
will want to see — while uniqueness is enforced by an expression index on
`lower(email)`. Storing the normalized form would be one less index, but it
would also make the display address wrong.

**`password_hash`** is a bcrypt hash. No plaintext ever reaches this layer: the
service hashes before calling the repository, and the hash is never serialized
into a response.

**`role`** and **`status`** are `CHECK`-constrained rather than booleans, because
both are enums a future release will grow: an admin role that public signup
cannot request, and a suspension state that blocks writes without deleting the
account. There is no `deleted` state: deletion is a real `DELETE`, and a status
value that meant "gone" would need every query to remember it.

**`created_at` / `updated_at`** are `timestamptz` defaults set by the database,
so a direct SQL edit cannot leave them unset. `updated_at` is bumped by the two
statements that change a row.

## refresh_tokens

```sql
CREATE TABLE IF NOT EXISTS refresh_tokens (
    jti        text PRIMARY KEY,
    user_id    uuid NOT NULL UNIQUE REFERENCES users(id) ON DELETE CASCADE,
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
```

The `UNIQUE` on `user_id` is the design decision, not an index choice: it means
one active refresh token per user, so a new login is an upsert that evicts the
previous session, and rotation swaps one row for another instead of appending
history.

`jti` is the primary key because that is what a presented token is matched on.
`expires_at` mirrors the token's own claim, which makes expired rows findable
for cleanup. `created_at` records when the current session started.

Nothing stores the refresh token itself — only its id. A database dump therefore
does not contain anything an attacker can present.

`ON DELETE CASCADE` is what makes account deletion safe: `DELETE FROM users`
cannot leave a refresh row behind, so the repository does not need a second
statement and cannot forget one. The `expires_at` column is not enforced against
the row on read: an expired refresh token fails signature-and-claim verification
before the database is consulted, and rotation is keyed on `jti`.

Instead of enforcing expiry on read, the server purges dead rows in the
background every `TOKEN_SWEEP_INTERVAL` (default 5 minutes), deleting rows whose
`expires_at` is older than five seconds before now. That grace is the whole
design: it outlasts the token's own clock so a purge can never delete the row
under a refresh token that is still usable. The cutoff is computed by this
process because `expires_at` is written by the same clock — comparing it against
Postgres's `now()` would put two clocks on one value. An interval of `0` turns
the purge off and logs a warning at startup. There is no index on `expires_at`:
with one row per user the table is bounded by account count, so a sequential
scan is the cheaper plan.

## Queries

Everything goes through `pgxpool` with `DB_MAX_CONNS` (default 10). Reads and
writes are single statements; the one multi-statement operation is rotation, and
it is a single statement on purpose:

```sql
WITH swapped AS (
    DELETE FROM refresh_tokens WHERE jti = $1 AND user_id = $2 RETURNING user_id
)
INSERT INTO refresh_tokens (jti, user_id, expires_at)
SELECT $3::text, user_id, $4::timestamptz FROM swapped
RETURNING 1
```

The delete decides whether the presented token is current, and the insert only
runs if it was. Two concurrent rotations of the same token cannot both win,
because the second one's delete matches nothing.

The rest: an upsert keyed on `user_id` for login; `INSERT ... RETURNING` for
signup and profile updates; deletes by `jti` and by `user_id`; and the purge,
which is bounded per call because Postgres has no `DELETE ... LIMIT`:

```sql
DELETE FROM refresh_tokens
 WHERE jti IN (
     SELECT jti FROM refresh_tokens WHERE expires_at < $1 LIMIT $2
 )
```

The worker calls it in batches of 1000, up to 50 batches per tick, and stops at
the first batch that deletes less than a full batch. Whatever is still there
waits for the next tick. On shutdown it finishes the batch already in flight —
one batch, with the same ten-second budget as an in-flight request — and starts
no new one, and the process joins the worker before closing the pool, so no
statement ever reaches a closed pool.

Unique violations are mapped to named errors by constraint name, so
`internal/service` never sees a Postgres concept and the HTTP layer can answer
`409 duplicate_username` or `409 duplicate_email`.

## Ids across the wire

Pgx has no codec for the standard library's `uuid.UUID`, so ids are sent as text
and parsed back in Go. Every query renders `id::text`. It costs a parse per row
and keeps the code free of a second UUID library.

## Local development

`compose.yaml` runs Postgres on `127.0.0.1:5432` with role, password, and
database all named `fxts`, and keeps the data in a named volume:

```bash
podman compose up -d
podman compose logs -f postgres
podman compose down          # keeps the volume
```

That is the DSN for local work:

```
postgres://fxts:fxts@127.0.0.1:5432/fxts?sslmode=disable
```

The compose file binds to `127.0.0.1` only, so the database is unreachable from
outside the machine. TLS termination for the gateway is nginx's job; Postgres
stays behind it.

To start from scratch:

```bash
podman compose down -v
```
