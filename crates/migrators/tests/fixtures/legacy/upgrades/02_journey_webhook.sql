
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_constraint
      WHERE conrelid='delivery.outbound_webhook_events'::regclass
        AND conname='outbound_webhook_events_event_type_check'
        AND position('journey.webhook' in pg_get_constraintdef(oid))=0) THEN
    ALTER TABLE delivery.outbound_webhook_events
      DROP CONSTRAINT outbound_webhook_events_event_type_check,
      ADD CONSTRAINT outbound_webhook_events_event_type_check CHECK (event_type IN (
        'journey.entered','journey.completed','journey.exited','journey.webhook',
        'message.sent','message.delivered','message.bounced','message.failed',
        'segment.membership.changed','profile.deleted'));
  END IF;
END $$