-- +goose Up
-- Keep the original finite hold in the existing exact-key expiry projection.
ALTER TABLE `quota_expiry_v2`
ADD COLUMN `managed_capacity_association` String,
ADD COLUMN `managed_capacity_digest` Utf8;

-- +goose Down
-- Production down migrations are intentionally disabled.
