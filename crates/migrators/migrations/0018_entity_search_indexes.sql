-- SRCH-001: transactional entity search indexes.
-- Additive and derived: identity.profile_attributes and identity.profile_tags
-- are rebuildable read models of identity.profiles.attributes/tags and are
-- maintained by a trigger in the same transaction as profile writes.
-- No extension is required. Optional pg_trgm GIN indexes are created only when
-- the extension is already installed before this migration runs; the default
-- install and query path never installs or requires pg_trgm.

CREATE TABLE IF NOT EXISTS identity.profile_attributes (
    user_id    text NOT NULL REFERENCES identity.profiles(user_id) ON DELETE CASCADE,
    attr_key   text NOT NULL,
    attr_value text NOT NULL,
    PRIMARY KEY (user_id, attr_key)
);

CREATE TABLE IF NOT EXISTS identity.profile_tags (
    user_id text NOT NULL REFERENCES identity.profiles(user_id) ON DELETE CASCADE,
    tag     text NOT NULL,
    PRIMARY KEY (user_id, tag)
);

COMMENT ON TABLE identity.profile_attributes IS
  'SRCH-001 derived searchable attribute pairs (JSON null values excluded); rebuildable from identity.profiles.attributes.';
COMMENT ON TABLE identity.profile_tags IS
  'SRCH-001 derived deduplicated profile tags; rebuildable from identity.profiles.tags.';

CREATE OR REPLACE FUNCTION identity.profiles_sync_search_index()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'UPDATE'
       AND OLD.user_id = NEW.user_id
       AND OLD.attributes IS NOT DISTINCT FROM NEW.attributes
       AND OLD.tags IS NOT DISTINCT FROM NEW.tags THEN
        RETURN NEW;
    END IF;

    IF TG_OP = 'UPDATE' OR TG_OP = 'DELETE' THEN
        DELETE FROM identity.profile_attributes WHERE user_id = OLD.user_id;
        DELETE FROM identity.profile_tags WHERE user_id = OLD.user_id;
    END IF;

    IF TG_OP = 'INSERT' OR TG_OP = 'UPDATE' THEN
        INSERT INTO identity.profile_attributes (user_id, attr_key, attr_value)
        SELECT NEW.user_id, attr.key, attr.value
        FROM jsonb_each_text(NEW.attributes) AS attr(key, value)
        WHERE attr.value IS NOT NULL
        ON CONFLICT (user_id, attr_key) DO NOTHING;
        INSERT INTO identity.profile_tags (user_id, tag)
        SELECT DISTINCT NEW.user_id, t.tag
        FROM unnest(NEW.tags) AS t(tag)
        WHERE t.tag IS NOT NULL
        ON CONFLICT (user_id, tag) DO NOTHING;
    END IF;

    RETURN COALESCE(NEW, OLD);
END;
$$;

DROP TRIGGER IF EXISTS profiles_sync_search_index ON identity.profiles;
CREATE TRIGGER profiles_sync_search_index
AFTER INSERT OR UPDATE OR DELETE ON identity.profiles
FOR EACH ROW EXECUTE FUNCTION identity.profiles_sync_search_index();

-- Truncate-and-rebuild keeps the derived representation a pure function of the
-- canonical profile rows. The migration transaction takes table locks on the
-- derived tables; profile writers waiting on the trigger observe the same
-- transaction ordering and remain correct after commit.
DELETE FROM identity.profile_attributes;
INSERT INTO identity.profile_attributes (user_id, attr_key, attr_value)
SELECT p.user_id, attr.key, attr.value
FROM identity.profiles p
CROSS JOIN LATERAL jsonb_each_text(p.attributes) AS attr(key, value)
WHERE attr.value IS NOT NULL;

DELETE FROM identity.profile_tags;
INSERT INTO identity.profile_tags (user_id, tag)
SELECT DISTINCT p.user_id, t.tag
FROM identity.profiles p
CROSS JOIN LATERAL unnest(p.tags) AS t(tag)
WHERE t.tag IS NOT NULL;

CREATE INDEX IF NOT EXISTS profile_attributes_lookup_idx
    ON identity.profile_attributes (attr_key, attr_value, user_id);
CREATE INDEX IF NOT EXISTS profiles_directory_order_idx
    ON identity.profiles (last_seen_at DESC, user_id);
CREATE INDEX IF NOT EXISTS identifiers_value_user_idx
    ON identity.identifiers (value) INCLUDE (user_id);

-- Optional branch: only use pg_trgm when a DBA already installed it. No
-- CREATE EXTENSION here, so default installs and least-privilege roles skip it.
DO $$
DECLARE
    trgm_schema text;
BEGIN
    SELECT n.nspname INTO trgm_schema
    FROM pg_extension e
    JOIN pg_namespace n ON n.oid = e.extnamespace
    WHERE e.extname = 'pg_trgm';
    IF trgm_schema IS NOT NULL THEN
        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS profiles_user_id_trgm_idx ON identity.profiles USING gin (user_id %I.gin_trgm_ops)',
            trgm_schema
        );
        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS profiles_attributes_trgm_idx ON identity.profiles USING gin ((attributes::text) %I.gin_trgm_ops)',
            trgm_schema
        );
        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS profile_tags_tag_trgm_idx ON identity.profile_tags USING gin (tag %I.gin_trgm_ops)',
            trgm_schema
        );
    END IF;
END
$$;
