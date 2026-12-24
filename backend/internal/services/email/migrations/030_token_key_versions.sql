-- Token encryption key rotation support: remember which key version sealed a pending OAuth grant (oauth_credentials
-- already carries key_version). Additive and non-destructive.
ALTER TABLE oauth_grants ADD COLUMN IF NOT EXISTS key_version int NOT NULL DEFAULT 1;
