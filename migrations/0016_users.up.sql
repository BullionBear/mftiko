-- People who sign in (E26-D001–E26-D004). Machines keep the static tokens of the API's config (E26-D005).
--
-- None of these tables holds a secret that can be used as is: passwords are bcrypt, and a session or a pending OAuth
-- sign-in is found by the SHA-256 of a random token that only the browser or the CLI has.

CREATE TABLE users (
    name          TEXT PRIMARY KEY CHECK (name ~ '^[A-Za-z0-9][A-Za-z0-9._@-]{0,63}$'),
    password_hash TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL,
    password_at   TIMESTAMPTZ NOT NULL
);
-- "Yite" and "yite" are the same person.
CREATE UNIQUE INDEX users_name_lower ON users (lower(name));

CREATE TABLE user_sessions (
    token_sha256 BYTEA PRIMARY KEY CHECK (octet_length(token_sha256) = 32),
    user_name    TEXT NOT NULL REFERENCES users ON DELETE CASCADE,
    created_at   TIMESTAMPTZ NOT NULL,
    expires_at   TIMESTAMPTZ NOT NULL
);
CREATE INDEX user_sessions_user ON user_sessions (user_name);

-- A Google or Discord account that signs in as a user. subject is the provider's own id, which never changes; label is
-- the email or the handle when it was linked, for people to read and for nothing else.
CREATE TABLE user_identities (
    provider  TEXT NOT NULL,
    subject   TEXT NOT NULL,
    user_name TEXT NOT NULL REFERENCES users ON DELETE CASCADE,
    label     TEXT NOT NULL,
    linked_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (provider, subject),
    CONSTRAINT user_identities_one UNIQUE (user_name, provider)
);

-- An OAuth sign-in between the redirect to the provider and the one back. A row is used once. link_user is who asked to
-- link the account, NULL for a sign-in: the session cookie is SameSite=Strict, so it is not there on the way back.
CREATE TABLE oauth_states (
    state_sha256 BYTEA PRIMARY KEY CHECK (octet_length(state_sha256) = 32),
    provider     TEXT NOT NULL,
    link_user    TEXT REFERENCES users ON DELETE CASCADE,
    verifier     TEXT NOT NULL, -- PKCE
    next         TEXT NOT NULL,
    expires_at   TIMESTAMPTZ NOT NULL
);
