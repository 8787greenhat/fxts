-- Applied at startup by internal/repo. Every statement is idempotent.
-- See docs/fxts_gateway/DATABASE.md for the reasoning behind each column.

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

-- The application stores email as given and normalizes to lowercase for the
-- uniqueness check, so a unique expression index is what enforces it.
CREATE UNIQUE INDEX IF NOT EXISTS users_email_lower_unique ON users (lower(email));

-- Exactly one active refresh token per user: the UNIQUE on user_id is what
-- makes a new login replace the previous session's token.
CREATE TABLE IF NOT EXISTS refresh_tokens (
    jti        text PRIMARY KEY,
    user_id    uuid NOT NULL UNIQUE REFERENCES users(id) ON DELETE CASCADE,
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

-- Which trading accounts belong to whom. This table is the reason fxts_trading's
-- gateway_* views have no user_id column: the binding is decided here, and a
-- second copy of it over there would be a fact two services can disagree about.
-- See docs/adr/fxts_gateway/0001.
--
-- account_id is minted here, by cmd/accountctl, and is the same uuid
-- fxts_trading keys its account row by. Alias is the only mutable column: it is a
-- label for the owner, not a name trading knows about.
--
-- ON DELETE RESTRICT is the deletion guard. Deleting a user who still has accounts
-- answers 409 accounts_exist rather than silently orphaning money state in another
-- database, which a CASCADE could not undo.
CREATE TABLE IF NOT EXISTS account_bindings (
    account_id uuid PRIMARY KEY,
    user_id    uuid NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
    alias      text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- Aliases are unique per user, compared case-insensitively the way email is:
-- "My Account" and "my account" are the same label to a human reading a list.
-- The index name is what internal/repo maps SQLSTATE 23505 back from.
CREATE UNIQUE INDEX IF NOT EXISTS account_bindings_alias_lower_unique
    ON account_bindings (user_id, lower(alias));

-- GET /accounts is the common read: one user's whole list.
CREATE INDEX IF NOT EXISTS account_bindings_user_id ON account_bindings (user_id);
