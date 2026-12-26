-- Declared workers and the exchange of unknown kinds are lost: those accounts go back to the built-in worker, or have
-- none.
ALTER TABLE accounts
    DROP CONSTRAINT accounts_worker_chk,
    DROP CONSTRAINT accounts_exchange_chk,
    DROP COLUMN worker_params,
    DROP COLUMN worker_code,
    DROP COLUMN worker_repository,
    DROP COLUMN exchange;
