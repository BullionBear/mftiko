-- Which API key an account has, for people to recognize (E21-D088).
--
-- api_key_hint is the first and last characters of the key and never the whole of it. NULL is not known yet: the API can
-- open credentials and this migration cannot, so the API fills it in when it starts.
-- credentials_changed_at is when the credentials were last set. NULL is not recorded: an account that was updated before
-- this migration does not say what that update changed.

ALTER TABLE accounts
    ADD COLUMN api_key_hint           TEXT,
    ADD COLUMN credentials_changed_at TIMESTAMPTZ;

-- Revision 1 has not been updated, so its credentials are those it was made with.
UPDATE accounts SET credentials_changed_at = created_at WHERE revision = 1;
