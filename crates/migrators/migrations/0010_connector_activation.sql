
ALTER TABLE delivery.connector_flows
  ADD COLUMN IF NOT EXISTS last_success_at timestamptz,
  ADD COLUMN IF NOT EXISTS last_success_status text;
CREATE INDEX IF NOT EXISTS connector_deliveries_snapshot_parent_idx
  ON delivery.connector_deliveries (flow_id, (payload->>'snapshot_parent'))
  WHERE payload ? 'snapshot_parent';
CREATE INDEX IF NOT EXISTS connector_jobs_delivery_idx
  ON delivery.jobs ((payload->>'delivery_id')) WHERE kind='connector.deliver';
