CREATE TABLE public.migrations (
    id bigserial PRIMARY KEY,
    migration text NOT NULL,
    batch integer NOT NULL
);
INSERT INTO public.migrations (migration, batch) VALUES
  ('0001_01_01_000000_create_openengage_schema', 1),
  ('2026_12_28_000001_upgrade_background_workers', 2),
  ('2026_12_28_000002_journey_waiting_sweep_cursor', 3),
  ('2026_12_28_000003_journey_scheduled_fanout', 4),
  ('2026_12_29_000001_dashboard_parity', 5),
  ('2026_12_29_000002_stitch_workflows', 6),
  ('2026_12_29_000003_third_party_connectors', 7),
  ('2026_12_29_000004_audience_lifecycle', 8),
  ('2026_12_29_000005_connector_activation', 9),
  ('2026_12_29_000006_governance_roles', 10),
  ('2026_12_30_000001_ingest_dedupe_fingerprint', 11),
  ('2026_12_30_000002_channel_integrations', 12);
