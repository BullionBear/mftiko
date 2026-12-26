-- A TD implementation declared on an account (E24-D023), and accounts of a kind the platform does not know (E24-D024).
--
-- worker_* are all NULL for the built-in worker. worker_code is the digest the API resolved. worker_params is the
-- author's JSON object as compact text: JSONB would reorder its keys, and the bytes are part of the worker's identity.
-- exchange is set only for a kind that is not in the registry; for the others the registry says it (E21-D031).

ALTER TABLE accounts
    ADD COLUMN exchange          TEXT,
    ADD COLUMN worker_repository TEXT,
    ADD COLUMN worker_code       TEXT,
    ADD COLUMN worker_params     TEXT,
    ADD CONSTRAINT accounts_exchange_chk CHECK (exchange ~ '^[a-z][a-z0-9]{0,63}$'),
    ADD CONSTRAINT accounts_worker_chk CHECK (
        (worker_repository IS NULL AND worker_code IS NULL AND worker_params IS NULL)
        OR (worker_repository <> '' AND worker_code ~ '^sha256:[0-9a-f]{64}$')
    );
