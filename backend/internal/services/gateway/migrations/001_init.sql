-- Identity schema (owner: svc_gateway). The API Gateway owns the identity module for the MVP.
-- All timestamps are timestamptz (UTC). No foreign keys leave this schema.
-- Replaces the first-iteration `gateway` schema, which is left untouched (see docs/data-model.md).

CREATE TABLE users (
  id            uuid PRIMARY KEY,
  email         text NOT NULL,
  display_name  text,
  picture_url   text,
  created_at    timestamptz NOT NULL DEFAULT now(),
  last_login_at timestamptz
);
CREATE UNIQUE INDEX users_email_lower_uq ON users (lower(email));

-- Google sign-in identity (OpenID Connect; scopes openid email profile only: no mailbox access).
CREATE TABLE oauth_identities (
  id             uuid PRIMARY KEY,
  user_id        uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  provider       text NOT NULL CHECK (provider IN ('google')),
  subject        text NOT NULL,
  email          text NOT NULL,
  email_verified boolean NOT NULL DEFAULT false,
  created_at     timestamptz NOT NULL DEFAULT now(),
  UNIQUE (provider, subject)
);
CREATE INDEX oauth_identities_user_idx ON oauth_identities(user_id);

-- Server-side sessions. Only sha256(cookie token) is stored; the token itself never touches the database.
CREATE TABLE sessions (
  id           uuid PRIMARY KEY,
  user_id      uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  token_hash   bytea NOT NULL UNIQUE,
  created_at   timestamptz NOT NULL DEFAULT now(),
  expires_at   timestamptz NOT NULL,            -- absolute lifetime
  last_seen_at timestamptz NOT NULL DEFAULT now(), -- idle timeout reference (updated at most once a minute)
  revoked_at   timestamptz,
  user_agent   text NOT NULL DEFAULT ''
);
CREATE INDEX sessions_user_idx ON sessions(user_id);
CREATE INDEX sessions_expires_idx ON sessions(expires_at);

-- Per-user event log behind the WebSocket: replayed on reconnect (?since=<id>) and polled for fan-out
-- across gateway replicas. Not a lasting record (pruned after 7 days). No FK: events may race user deletion.
CREATE TABLE notifications (
  id          bigserial PRIMARY KEY,
  user_id     uuid NOT NULL,
  topic       text NOT NULL,
  payload     jsonb NOT NULL DEFAULT '{}',
  created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX notifications_user_idx ON notifications(user_id, id);

-- Transactional outbox (events the gateway produces) and inbox (consumed event ids) - see platform/outbox.
CREATE TABLE outbox (
  id           bigserial PRIMARY KEY,
  topic        text NOT NULL,
  key          text NOT NULL,
  event_id     uuid NOT NULL UNIQUE,
  payload      bytea NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz
);
CREATE INDEX outbox_unpublished ON outbox(id) WHERE published_at IS NULL;

CREATE TABLE inbox (
  consumer     text NOT NULL,
  event_id     uuid NOT NULL,
  received_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);

-- One-time OAuth `state` records for the Gmail read-authorization flow. Bound to the session that started it,
-- so a callback arriving in another browser/session (or replayed) is refused. Only the hash is stored.
CREATE TABLE oauth_states (
  state_hash      bytea PRIMARY KEY,
  user_id         uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  session_id      uuid NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
  purpose         text NOT NULL CHECK (purpose IN ('gmail')),
  orchestrator_id text NOT NULL DEFAULT '',
  expires_at      timestamptz NOT NULL,
  used_at         timestamptz,
  created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX oauth_states_expires_idx ON oauth_states(expires_at);
