-- Migration 002 — Add phone column to notifications table
-- Apply this BEFORE restarting the notification service container.
--
-- Usage:
--   psql $DATABASE_URL -f migrations/002_add_phone_to_notifications.sql
--
-- Rollback:
--   ALTER TABLE notifications DROP COLUMN IF EXISTS phone;

ALTER TABLE notifications ADD COLUMN IF NOT EXISTS phone VARCHAR(20);
