-- Tokens that people make for their programs in the console (E26-D008), and who the audit says sent a request (E26-D009).

-- The token itself is shown once and not kept. One that is revoked is deleted; the audit has its name.
CREATE TABLE user_tokens (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_name    TEXT NOT NULL REFERENCES users ON DELETE CASCADE,
    name         TEXT NOT NULL CHECK (char_length(name) BETWEEN 1 AND 64),
    token_sha256 BYTEA NOT NULL UNIQUE CHECK (octet_length(token_sha256) = 32),
    created_at   TIMESTAMPTZ NOT NULL,
    last_used_at TIMESTAMPTZ,
    CONSTRAINT user_tokens_name UNIQUE (user_name, name)
);

-- auth is what the request was authenticated with: console, cli, token or config. It is empty for a request that was not
-- authenticated, a sign-in among them, and in the rows of before. token_name goes with token and config.
ALTER TABLE audit
    ADD COLUMN auth       TEXT NOT NULL DEFAULT '',
    ADD COLUMN token_name TEXT NOT NULL DEFAULT '';

-- What somebody did, without the reads, which are nearly all of the table. The API's query has the same condition.
CREATE INDEX audit_operations ON audit (id)
    WHERE method NOT IN ('GET', 'HEAD') OR path LIKE '/api/v1/auth/oauth/%/callback';
