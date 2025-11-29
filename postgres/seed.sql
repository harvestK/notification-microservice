CREATE TABLE IF NOT EXISTS messages (
  id SERIAL PRIMARY KEY,
  code VARCHAR(100) UNIQUE NOT NULL,
  message_text TEXT NOT NULL
);

INSERT INTO messages (code, message_text) VALUES
('ACCOUNT_CREATED', 'Bienvenue, votre compte est créé.'),
('PAYMENT_SUCCESS', 'Votre paiement a été confirmé.'),
('PASSWORD_RESET', 'Votre mot de passe a été réinitialisé.')
ON CONFLICT (code) DO NOTHING;