-- +goose Up
-- Separate managed pair; do not reinterpret existing local/subscription rows.
ALTER TABLE `subscription_scheduler_slots`
ADD COLUMN `managed_capacity_association` String,
ADD COLUMN `managed_capacity_digest` Utf8;

-- +goose Down
-- Production down migrations are intentionally disabled.
