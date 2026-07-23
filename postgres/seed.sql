-- =============================================================================
-- Notification Microservice — initial schema + seed data
-- =============================================================================

-- ---------------------------------------------------------------------------
-- 1. messages (email / SMS template store)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS messages (
  id           SERIAL PRIMARY KEY,
  code         VARCHAR(100) UNIQUE NOT NULL,
  message_text TEXT                NOT NULL,
  created_at   TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
  updated_at   TIMESTAMP WITH TIME ZONE
);

-- ---------------------------------------------------------------------------
-- 2. notifications (audit / history log)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS notifications (
  id            SERIAL PRIMARY KEY,
  user_id       INTEGER      NOT NULL,
  email         VARCHAR(255) NOT NULL,
  phone         VARCHAR(20),
  event_type    VARCHAR(100) NOT NULL,
  message_code  VARCHAR(100) NOT NULL,
  status        VARCHAR(20)  DEFAULT 'pending',
  message_content TEXT,
  error_message   TEXT,
  retry_count     INTEGER DEFAULT 0,
  created_at    TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
  sent_at       TIMESTAMP WITH TIME ZONE
);

-- ---------------------------------------------------------------------------
-- 3. events (idempotency table — mirrors migration 001)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS events (
    id           SERIAL                   PRIMARY KEY,
    event_id     VARCHAR(255)             NOT NULL,
    event_type   VARCHAR(100)             NOT NULL,
    payload_hash CHAR(64)                 NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE  events              IS 'Idempotency log — one row per successfully processed event.';
COMMENT ON COLUMN events.event_id     IS 'Unique idempotency key (UUID from producer or auto-generated).';
COMMENT ON COLUMN events.event_type   IS 'Business event type string.';
COMMENT ON COLUMN events.payload_hash IS 'SHA-256(canonical JSON payload) for duplicate-payload detection.';
COMMENT ON COLUMN events.processed_at IS 'UTC timestamp when the event was first processed successfully.';

-- ---------------------------------------------------------------------------
-- 4. Indexes
-- ---------------------------------------------------------------------------

-- messages
CREATE INDEX IF NOT EXISTS idx_messages_code         ON messages(code);

-- notifications
CREATE INDEX IF NOT EXISTS idx_notifications_user_id    ON notifications(user_id);
CREATE INDEX IF NOT EXISTS idx_notifications_event_type ON notifications(event_type);
CREATE INDEX IF NOT EXISTS idx_notifications_status     ON notifications(status);
CREATE INDEX IF NOT EXISTS idx_notifications_created_at ON notifications(created_at);

-- events (idempotency)
CREATE UNIQUE INDEX IF NOT EXISTS uq_events_event_id    ON events(event_id);
CREATE        INDEX IF NOT EXISTS ix_events_event_type  ON events(event_type);
CREATE        INDEX IF NOT EXISTS ix_events_processed_at ON events(processed_at DESC);

-- ---------------------------------------------------------------------------
-- 5. Seed data — email templates
-- ---------------------------------------------------------------------------
INSERT INTO messages (code, message_text) VALUES
(
  'ACCOUNT_CREATED',
  '<h2>Bienvenue sur GUOT !</h2>
<p>Bonjour {{ user_id }},</p>
<p>Votre compte a été créé avec succès. Vous pouvez dès maintenant accéder à notre plateforme.</p>
<p>Cordialement,<br>L''équipe GUOT</p>'
),
(
  'PAYMENT_SUCCESS',
  '<h2>Paiement confirmé</h2>
<p>Bonjour {{ user_id }},</p>
<p>Votre paiement a été traité avec succès. Merci de votre confiance.</p>
<p>Cordialement,<br>L''équipe GUOT</p>'
),
(
  'PASSWORD_RESET',
  '<h2>Réinitialisation de mot de passe</h2>
<p>Bonjour {{ user_id }},</p>
<p>Votre mot de passe a été réinitialisé avec succès.</p>
<p>Si vous n''êtes pas à l''origine de cette demande, contactez-nous immédiatement.</p>
<p>Cordialement,<br>L''équipe GUOT</p>'
),
(
  'DOSSIER_REJETE',
  '<h2>Votre dossier a été rejeté</h2>
<p>Bonjour {{ user_id }},</p>
<p>Nous avons le regret de vous informer que votre dossier a été rejeté.</p>
<p>Veuillez contacter notre service client pour plus d''informations.</p>
<p>Cordialement,<br>L''équipe GUOT</p>'
),
(
  'ASSISTANCE_REQUEST',
  '<h2>Demande d''assistance reçue</h2>
<p>Bonjour {{ user_id }},</p>
<p>Nous avons bien reçu votre demande d''assistance. Notre équipe vous contactera dans les plus brefs délais.</p>
<p>Cordialement,<br>L''équipe GUOT</p>'
),

-- ---------------------------------------------------------------------------
-- 6. Seed data — SMS templates (max 160 chars)
-- ---------------------------------------------------------------------------
(
  'ACCOUNT_CREATED_SMS',
  'GUOT: Bienvenue ! Votre compte a ete cree avec succes. Connectez-vous sur notre plateforme.'
),
(
  'PAYMENT_SUCCESS_SMS',
  'GUOT: Votre paiement a ete confirme. Merci de votre confiance.'
),
(
  'PASSWORD_RESET_SMS',
  'GUOT: Votre mot de passe a ete reinitialise. Si vous n etes pas a l origine, contactez-nous.'
),
(
  'ALERT_DOSSIER',
  'GUOT: Votre dossier a ete rejete. Contactez notre service client pour plus d informations.'
),
(
  'ASSISTANCE_SMS',
  'GUOT: Votre demande d assistance a ete recue. Notre equipe vous contactera rapidement.'
),
(
  'SYSTEM_ALERT_SMS',
  'GUOT: Alerte systeme detectee. Verifiez votre espace client ou contactez le support immediatement.'
),
(
  'SECURITY_INCIDENT_SMS',
  'GUOT: Incident de securite sur votre compte. Connectez-vous et verifiez vos acces immediatement.'
),
(
  'SIGNATORY_ACTION_REQUIRED_SMS',
  'GUOT: Votre signature est requise. Connectez-vous a votre espace client pour agir.'
)
ON CONFLICT (code) DO NOTHING;
