-- One-time server-side record for a Google sign-in attempt (OIDC authorization code + PKCE + nonce).
-- The browser keeps only the opaque `state` in an HttpOnly cookie; the nonce and the PKCE verifier live here, are
-- consumed atomically on the callback (replay of a state is refused even with the cookie) and expire after minutes.
-- Additive and non-destructive.
CREATE TABLE IF NOT EXISTS oidc_logins (
  state_hash bytea PRIMARY KEY,
  nonce      text        NOT NULL,
  verifier   text        NOT NULL,
  expires_at timestamptz NOT NULL,
  used_at    timestamptz,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS oidc_logins_expires_idx ON oidc_logins(expires_at);
