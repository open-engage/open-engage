-- Customer transactional outbox example for the Open-Engage server-rust SDK.
-- PostgreSQL 18 (uses uuidv7()).
--
-- Apply once to the customer database:
--   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f examples/outbox.sql
--
-- One local transaction writes the business transition (orders) and its
-- source_outbox row. The relay claims a short lease, performs HTTP outside
-- the transaction, and commits only a definite per-item receipt. A crash
-- before COMMIT writes neither; a crash after COMMIT leaves one pending row
-- that the next relay claims with the same message_id/envelope.
--
-- Other databases implement the same boundary with their own transaction
-- mechanism: one ACID transaction for business row + outbox row, a unique
-- business_transition_id, immutable message_id/envelope, lease-based claim,
-- and receipt-driven completion.

BEGIN;

CREATE TABLE IF NOT EXISTS orders (
    order_id text PRIMARY KEY,
    user_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('pending', 'paid', 'cancelled')),
    amount_minor bigint NOT NULL CHECK (amount_minor >= 0),
    currency char(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS source_outbox (
    outbox_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    business_transition_id uuid NOT NULL UNIQUE,
    message_id uuid NOT NULL UNIQUE,
    envelope jsonb NOT NULL CHECK (jsonb_typeof(envelope) = 'object'),
    state text NOT NULL DEFAULT 'pending' CHECK (
        state IN (
            'pending',
            'leased',
            'sent',
            'dead',
            'expired_ambiguous',
            'expired_unattempted'
        )
    ),
    attempt_count integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    first_attempt_at timestamptz,
    enqueued_at timestamptz NOT NULL DEFAULT now(),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    lease_id uuid,
    lease_until timestamptz,
    last_attempt_at timestamptz,
    last_error_code text,
    last_error_status integer,
    settled_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK (state <> 'leased' OR (lease_id IS NOT NULL AND lease_until IS NOT NULL)),
    CHECK (first_attempt_at IS NULL OR attempt_count > 0)
);

CREATE INDEX IF NOT EXISTS source_outbox_claim_idx
    ON source_outbox (state, next_attempt_at, outbox_id);

CREATE OR REPLACE FUNCTION source_outbox_freeze_immutable()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.business_transition_id IS DISTINCT FROM OLD.business_transition_id THEN
        RAISE EXCEPTION 'source_outbox.business_transition_id is immutable';
    END IF;
    IF NEW.message_id IS DISTINCT FROM OLD.message_id THEN
        RAISE EXCEPTION 'source_outbox.message_id is immutable';
    END IF;
    IF NEW.envelope IS DISTINCT FROM OLD.envelope THEN
        RAISE EXCEPTION 'source_outbox.envelope is immutable';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS source_outbox_freeze ON source_outbox;
CREATE TRIGGER source_outbox_freeze
BEFORE UPDATE ON source_outbox
FOR EACH ROW
EXECUTE FUNCTION source_outbox_freeze_immutable();

-- Record a paid order transition and its order_completed event atomically.
-- A business_transition_id is bound immutably to
-- (order_id, user_id, amount_minor, currency, occurred_at): replaying the
-- same transition with the same payload returns the original message_id and
-- mutates neither orders nor source_outbox, while any changed immutable field
-- is rejected and writes nothing.
--
-- The transition row is inserted first; the unique constraint on
-- business_transition_id resolves concurrent replays/conflicts atomically.
-- A later order rejection raises and rolls back the speculative outbox row,
-- so no unmatched side effects remain. New transitions cannot overwrite
-- another user's order or re-pay an already paid or cancelled order.
CREATE OR REPLACE FUNCTION record_order_paid(
    p_order_id text,
    p_business_transition_id uuid,
    p_user_id text,
    p_amount_minor bigint,
    p_currency text,
    p_occurred_at timestamptz,
    p_created_at timestamptz DEFAULT now()
)
RETURNS uuid
LANGUAGE plpgsql
AS $$
DECLARE
    v_message_id uuid;
    v_currency text := upper(p_currency);
    v_occurred_at text := to_char(p_occurred_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"');
    v_inserted_message_id uuid;
    v_existing_message_id uuid;
    v_existing_order_id text;
    v_existing_user_id text;
    v_existing_amount text;
    v_existing_currency text;
    v_existing_occurred_at text;
    v_order_user_id text;
    v_order_status text;
BEGIN
    v_message_id := uuidv7();

    INSERT INTO source_outbox (
        business_transition_id,
        message_id,
        envelope,
        enqueued_at,
        next_attempt_at,
        created_at
    )
    VALUES (
        p_business_transition_id,
        v_message_id,
        jsonb_build_object(
            'type', 'track',
            'userId', p_user_id,
            'event', 'order_completed',
            'messageId', v_message_id::text,
            'timestamp', v_occurred_at,
            'context', jsonb_build_object(
                'source', 'customer_outbox',
                'library', jsonb_build_object(
                    'name', 'openengage-server-rust',
                    'version', '0.1.0'
                )
            ),
            'properties', jsonb_build_object(
                'order_id', p_order_id,
                'business_transition_id', p_business_transition_id::text,
                'amount_minor', p_amount_minor,
                'currency', v_currency
            )
        ),
        p_created_at,
        p_created_at,
        p_created_at
    )
    ON CONFLICT (business_transition_id) DO NOTHING
    RETURNING message_id INTO v_inserted_message_id;

    IF v_inserted_message_id IS NULL THEN
        SELECT message_id,
               envelope->'properties'->>'order_id',
               envelope->>'userId',
               envelope->'properties'->>'amount_minor',
               envelope->'properties'->>'currency',
               envelope->>'timestamp'
          INTO v_existing_message_id,
               v_existing_order_id,
               v_existing_user_id,
               v_existing_amount,
               v_existing_currency,
               v_existing_occurred_at
          FROM source_outbox
         WHERE business_transition_id = p_business_transition_id;

        IF NOT FOUND THEN
            RAISE EXCEPTION 'business transition conflict without an existing binding';
        END IF;
        IF v_existing_order_id IS DISTINCT FROM p_order_id
           OR v_existing_user_id IS DISTINCT FROM p_user_id
           OR v_existing_amount IS DISTINCT FROM p_amount_minor::text
           OR v_existing_currency IS DISTINCT FROM v_currency
           OR v_existing_occurred_at IS DISTINCT FROM v_occurred_at
        THEN
            RAISE EXCEPTION 'business_transition_id is already bound to different immutable fields';
        END IF;
        RETURN v_existing_message_id;
    END IF;

    -- First writer of this transition owns the order transition. Insert a new
    -- paid order, or lock and validate an existing order.
    INSERT INTO orders (order_id, user_id, status, amount_minor, currency, updated_at)
    VALUES (p_order_id, p_user_id, 'paid', p_amount_minor, v_currency, p_occurred_at)
    ON CONFLICT (order_id) DO NOTHING;

    IF NOT FOUND THEN
        SELECT user_id, status
          INTO v_order_user_id, v_order_status
          FROM orders
         WHERE order_id = p_order_id
         FOR UPDATE;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'order changed concurrently';
        END IF;
        IF v_order_user_id IS DISTINCT FROM p_user_id THEN
            RAISE EXCEPTION 'order belongs to another user';
        END IF;
        IF v_order_status = 'paid' THEN
            RAISE EXCEPTION 'order is already paid';
        ELSIF v_order_status = 'cancelled' THEN
            RAISE EXCEPTION 'order is cancelled';
        END IF;
        UPDATE orders
           SET status = 'paid',
               amount_minor = p_amount_minor,
               currency = v_currency,
               updated_at = p_occurred_at
         WHERE order_id = p_order_id;
    END IF;

    RETURN v_message_id;
END;
$$;

-- Marker expiry: unattempted rows use the 30-day local TTL; attempted rows
-- use first_attempt_at + (24h dedupe window - 5m safety margin).
CREATE OR REPLACE FUNCTION expire_outbox_rows(p_now timestamptz DEFAULT now())
RETURNS integer
LANGUAGE plpgsql
AS $$
DECLARE
    v_updated integer;
    v_total integer := 0;
BEGIN
    UPDATE source_outbox
       SET state = 'expired_unattempted',
           lease_id = NULL,
           lease_until = NULL,
           settled_at = p_now,
           updated_at = p_now
     WHERE state = 'pending'
       AND first_attempt_at IS NULL
       AND enqueued_at <= p_now - interval '30 days';
    GET DIAGNOSTICS v_updated = ROW_COUNT;
    v_total := v_total + v_updated;

    UPDATE source_outbox
       SET state = 'expired_ambiguous',
           lease_id = NULL,
           lease_until = NULL,
           settled_at = p_now,
           updated_at = p_now
     WHERE state IN ('pending', 'leased')
       AND first_attempt_at IS NOT NULL
       AND first_attempt_at <= p_now - (interval '24 hours' - interval '5 minutes');
    GET DIAGNOSTICS v_updated = ROW_COUNT;
    v_total := v_total + v_updated;
    RETURN v_total;
END;
$$;

-- Claim up to p_limit rows with a short lease. Claiming commits the lease
-- before any HTTP call; a crashed worker's lease expires and the row is
-- reclaimed with the same message_id/envelope. first_attempt_at is set once
-- and never moved forward.
CREATE OR REPLACE FUNCTION claim_outbox(
    p_limit integer DEFAULT 1,
    p_lease_seconds integer DEFAULT 30,
    p_now timestamptz DEFAULT now()
)
RETURNS TABLE (
    outbox_id bigint,
    business_transition_id uuid,
    message_id uuid,
    envelope jsonb,
    attempt_count integer,
    first_attempt_at timestamptz,
    lease_id uuid,
    lease_until timestamptz
)
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM expire_outbox_rows(p_now);
    RETURN QUERY
    WITH candidates AS (
        SELECT o.outbox_id
          FROM source_outbox o
         WHERE (
                (o.state = 'pending' AND o.next_attempt_at <= p_now)
                OR (o.state = 'leased' AND o.lease_until <= p_now)
               )
           AND (
                (o.first_attempt_at IS NULL
                 AND o.enqueued_at > p_now - interval '30 days')
                OR (o.first_attempt_at IS NOT NULL
                    AND o.first_attempt_at > p_now - (interval '24 hours' - interval '5 minutes'))
               )
         ORDER BY o.outbox_id
         FOR UPDATE SKIP LOCKED
         LIMIT greatest(p_limit, 0)
    )
    UPDATE source_outbox o
       SET state = 'leased',
           lease_id = gen_random_uuid(),
           lease_until = p_now + make_interval(secs => greatest(p_lease_seconds, 1)),
           first_attempt_at = coalesce(o.first_attempt_at, p_now),
           attempt_count = o.attempt_count + 1,
           last_attempt_at = p_now,
           updated_at = p_now
      FROM candidates c
     WHERE o.outbox_id = c.outbox_id
     RETURNING o.outbox_id,
               o.business_transition_id,
               o.message_id,
               o.envelope,
               o.attempt_count,
               o.first_attempt_at,
               o.lease_id,
               o.lease_until;
END;
$$;

CREATE OR REPLACE FUNCTION outbox_mark_sent(
    p_outbox_id bigint,
    p_lease_id uuid,
    p_receipt_status text DEFAULT 'accepted',
    p_now timestamptz DEFAULT now()
)
RETURNS text
LANGUAGE plpgsql
AS $$
BEGIN
    IF p_receipt_status NOT IN ('accepted', 'duplicate') THEN
        RAISE EXCEPTION 'outbox_mark_sent accepts accepted|duplicate, got %', p_receipt_status;
    END IF;
    UPDATE source_outbox
       SET state = 'sent',
           lease_id = NULL,
           lease_until = NULL,
           last_error_code = NULL,
           last_error_status = NULL,
           settled_at = p_now,
           updated_at = p_now
     WHERE outbox_id = p_outbox_id
       AND lease_id = p_lease_id
       AND state = 'leased';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'outbox lease lost for outbox_id %', p_outbox_id;
    END IF;
    RETURN 'sent';
END;
$$;

-- Terminal definite rejection: id_conflict (changed content on an existing
-- message_id) and other schema/payload rejections are never retried, never
-- counted as success or duplicate, and keep their frozen message_id.
CREATE OR REPLACE FUNCTION outbox_mark_dead(
    p_outbox_id bigint,
    p_lease_id uuid,
    p_code text,
    p_http_status integer DEFAULT NULL,
    p_now timestamptz DEFAULT now()
)
RETURNS text
LANGUAGE plpgsql
AS $$
BEGIN
    UPDATE source_outbox
       SET state = 'dead',
           lease_id = NULL,
           lease_until = NULL,
           last_error_code = p_code,
           last_error_status = p_http_status,
           settled_at = p_now,
           updated_at = p_now
     WHERE outbox_id = p_outbox_id
       AND lease_id = p_lease_id
       AND state = 'leased';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'outbox lease lost for outbox_id %', p_outbox_id;
    END IF;
    RETURN 'dead';
END;
$$;

-- Ambiguous outcome (network/timeout/5xx/malformed receipt/batch 409):
-- keep the row pending with the same message_id/envelope until the ambiguous
-- retry deadline. No new message_id is ever minted.
CREATE OR REPLACE FUNCTION outbox_mark_ambiguous(
    p_outbox_id bigint,
    p_lease_id uuid,
    p_error_code text,
    p_http_status integer,
    p_next_attempt_at timestamptz,
    p_now timestamptz DEFAULT now()
)
RETURNS text
LANGUAGE plpgsql
AS $$
BEGIN
    UPDATE source_outbox
       SET state = 'pending',
           lease_id = NULL,
           lease_until = NULL,
           next_attempt_at = greatest(p_next_attempt_at, p_now),
           last_error_code = p_error_code,
           last_error_status = p_http_status,
           updated_at = p_now
     WHERE outbox_id = p_outbox_id
       AND lease_id = p_lease_id
       AND state = 'leased';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'outbox lease lost for outbox_id %', p_outbox_id;
    END IF;
    RETURN 'pending';
END;
$$;

-- Rows claimed for a multi-chunk batch whose later chunk was never attempted:
-- release the lease and undo the claim-time attempt marker.
CREATE OR REPLACE FUNCTION outbox_mark_unattempted(
    p_outbox_id bigint,
    p_lease_id uuid,
    p_now timestamptz DEFAULT now()
)
RETURNS text
LANGUAGE plpgsql
AS $$
BEGIN
    UPDATE source_outbox
       SET state = 'pending',
           lease_id = NULL,
           lease_until = NULL,
           attempt_count = greatest(attempt_count - 1, 0),
           first_attempt_at = CASE
               WHEN attempt_count <= 1 THEN NULL
               ELSE first_attempt_at
           END,
           next_attempt_at = p_now,
           updated_at = p_now
     WHERE outbox_id = p_outbox_id
       AND lease_id = p_lease_id
       AND state = 'leased';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'outbox lease lost for outbox_id %', p_outbox_id;
    END IF;
    RETURN 'pending';
END;
$$;

COMMIT;
