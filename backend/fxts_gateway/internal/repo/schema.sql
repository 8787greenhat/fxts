-- Applied at startup by internal/repo. Every statement is idempotent.
-- See docs/DATABASE.md for the reasoning behind each column.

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
