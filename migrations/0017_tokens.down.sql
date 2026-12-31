-- Every token made in the console stops working, and the audit forgets what requests were authenticated with.
DROP INDEX audit_operations;
ALTER TABLE audit DROP COLUMN token_name, DROP COLUMN auth;
DROP TABLE user_tokens;
