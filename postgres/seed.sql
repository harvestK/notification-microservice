CREATE TABLE IF NOT EXISTS messages (
  id SERIAL PRIMARY KEY,
  code VARCHAR(100) UNIQUE NOT NULL,
  message_text TEXT NOT NULL,
  created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
  updated_at TIMESTAMP WITH TIME ZONE
);

CREATE TABLE IF NOT EXISTS notifications (
  id SERIAL PRIMARY KEY,
  user_id INTEGER NOT NULL,
  email VARCHAR(255) NOT NULL,
  event_type VARCHAR(100) NOT NULL,
  message_code VARCHAR(100) NOT NULL,
  status VARCHAR(20) DEFAULT 'pending',
  message_content TEXT,
  error_message TEXT,
  retry_count INTEGER DEFAULT 0,
  created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
  sent_at TIMESTAMP WITH TIME ZONE
);

-- Create indexes for better performance
CREATE INDEX IF NOT EXISTS idx_messages_code ON messages(code);
CREATE INDEX IF NOT EXISTS idx_notifications_user_id ON notifications(user_id);
CREATE INDEX IF NOT EXISTS idx_notifications_event_type ON notifications(event_type);
CREATE INDEX IF NOT EXISTS idx_notifications_status ON notifications(status);
CREATE INDEX IF NOT EXISTS idx_notifications_created_at ON notifications(created_at);

INSERT INTO messages (code, message_text) VALUES
('ACCOUNT_CREATED', 'Bienvenue, votre compte est créé.'),
('PAYMENT_SUCCESS', 'Votre paiement a été confirmé.'),
('PASSWORD_RESET', 'Votre mot de passe a été réinitialisé.')
ON CONFLICT (code) DO NOTHING;