//! Provider presets (CARD-009): plain mapping-DSL v1 YAML documents,
//! embedded verbatim from `docs/specs/03-migration-and-import.md` §4.6-§4.11
//! and §5.12/§5.13 (generic CSV / NDJSON presets). `generic.ndjson_identify`
//! is the identify-envelope counterpart of §5.13's track preset.
//!
//! Field names/headers marked `[UNVERIFIED]` in the spec (e.g. dEngage
//! tenant-defined columns, Salesforce Data Cloud DMO names) are used as-is;
//! dry-run surfaces unmapped columns/missing paths before any real run.

pub const PRESETS: &[(&str, &str)] = &[
    (
        "generic.csv_profiles_events",
        r##"dsl_version: 1
name: csv-profiles-and-events
provider: generic

source:
  format: csv
  encoding: utf-8
  max_row_bytes: 262144
  csv:
    delimiter: ","
    quote: "\""
    header: true
    skip_rows: 0
    null_values: ["", "NULL", "null"]
    trim_headers: true
    strict_columns: false

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.external_id"
      required: true
      transforms: [trim]
    - type: email
      from: "$.email"
      transforms: [trim, lowercase]
    - type: phone
      from: "$.phone"
      transforms: [trim]
  attributes:
    first_name:
      from: "$.first_name"
      type: string
      transforms: [trim]
      pii: true
    last_name:
      from: "$.last_name"
      type: string
      transforms: [trim]
      pii: true
    country:
      from: "$.country"
      type: string
      transforms: [trim, uppercase]
    source_created_at:
      from: "$.signup_at"
      type: datetime
      transforms: ['parse_date("iso8601")']
  pii_paths: ["$.email", "$.phone", "$.first_name", "$.last_name"]

events:
  enabled: true
  mode: row
  name:
    from: "$.event_name"
    map:
      order_completed: order_completed
      product_viewed: product_viewed
    on_unmapped: error
  filter:
    include: ["*"]
    exclude: ["internal_*"]
  occurred_at:
    from: "$.event_at"
    formats: ["auto"]
  properties:
    from: "$"
    include: ["sku"]
    exclude: []
    rename: {}
    map:
      price:
        from: "$.price"
        type: number
        transforms: [parse_number]
  on_error: quarantine

dedupe:
  mode: hash
  fields: ["$__file_sha256", "$__row_number"]
  namespace: "csv-profiles-and-events"

chunking:
  rows_per_batch: 500
  rows_per_chunk: 5000

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.5
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
  expected:
    rows: 8
    events: 4
"##,
    ),
    (
        "generic.ndjson_track",
        r##"dsl_version: 1
name: ndjson-segment-track
provider: generic

source:
  format: ndjson
  ndjson:
    max_line_bytes: 1048576

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.userId"
      transforms: [trim]
    - type: anonymous_id
      from: "$.anonymousId"
      transforms: [trim]
    - type: email
      from: "$.traits.email"
      transforms: [trim, lowercase]
    - type: phone
      from: "$.traits.phone"
      transforms: [trim]
  attributes:
    first_name:
      from: "$.traits.first_name"
      type: string
      transforms: [trim]
      pii: true
    last_name:
      from: "$.traits.last_name"
      type: string
      transforms: [trim]
      pii: true
  pii_paths: ["$.traits.email", "$.traits.phone", "$.traits.first_name", "$.traits.last_name"]
  on_error: quarantine

events:
  enabled: true
  mode: row
  name:
    from: "$.event"
  occurred_at:
    from: "$.timestamp"
    formats: ["auto"]
  properties:
    from: "$.properties"
    include: ["*"]
    exclude: []
  on_error: quarantine

dedupe:
  mode: source_id
  from: "$.messageId"
  namespace: "segment.ndjson"

chunking:
  rows_per_batch: 500
  rows_per_chunk: 5000

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
"##,
    ),
    (
        "generic.ndjson_identify",
        r##"dsl_version: 1
name: ndjson-segment-identify
provider: generic

source:
  format: ndjson
  ndjson:
    max_line_bytes: 1048576

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.userId"
      transforms: [trim]
    - type: anonymous_id
      from: "$.anonymousId"
      transforms: [trim]
    - type: email
      from: "$.traits.email"
      transforms: [trim, lowercase]
    - type: phone
      from: "$.traits.phone"
      transforms: [trim]
  attributes:
    first_name:
      from: "$.traits.first_name"
      type: string
      transforms: [trim]
      pii: true
    last_name:
      from: "$.traits.last_name"
      type: string
      transforms: [trim]
      pii: true
  pii_paths: ["$.traits.email", "$.traits.phone", "$.traits.first_name", "$.traits.last_name"]
  on_error: quarantine

events:
  enabled: false

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
"##,
    ),
    (
        "braze.profiles",
        r##"dsl_version: 1
name: braze-profiles
provider: braze

source:
  format: ndjson
  ndjson:
    max_line_bytes: 1048576

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.external_id"
      required: true
      transforms: [trim]
    - type: email
      from: "$.email"
      transforms: [trim, lowercase]
    - type: phone
      from: "$.phone"
      transforms: [trim]
  attributes:
    first_name:
      from: "$.first_name"
      type: string
      transforms: [trim]
      pii: true
    last_name:
      from: "$.last_name"
      type: string
      transforms: [trim]
      pii: true
    country:
      from: "$.country"
      type: string
      transforms: [trim, uppercase]
    language:
      from: "$.language"
      type: string
      transforms: [trim]
    gender:
      from: "$.gender"
      type: string
      transforms: [trim, lowercase]
    date_of_birth:
      from: "$.date_of_birth"
      type: datetime
      transforms: ['parse_date("auto")']
      pii: true
    email_opt_in:
      from: "$.email_subscribe"
      type: bool
      transforms: [parse_bool]
    legacy_braze_id:
      from: "$.braze_id"
      type: string
      transforms: [trim]
    legacy_alias_label:
      from: "$.alias_label"
      type: string
      transforms: [trim]
    legacy_alias_name:
      from: "$.alias_name"
      type: string
      transforms: [trim]
    source_created_at:
      from: "$.created_at"
      type: datetime
      transforms: ['parse_date("auto")']
  attributes_from:
    - from: "$"
      exclude:
        - external_id
        - braze_id
        - alias_label
        - alias_name
        - email
        - phone
        - first_name
        - last_name
        - country
        - language
        - gender
        - date_of_birth
        - email_subscribe
        - created_at
      key_transform: snake_case
      pii: ["name", "address", "ip", "ip_address"]
      max_length: 4096
  pii_paths: ["$.email", "$.phone", "$.first_name", "$.last_name", "$.date_of_birth"]
  on_error: quarantine

events:
  enabled: false

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
"##,
    ),
    (
        "braze.events",
        r##"dsl_version: 1
name: braze-events
provider: braze

source:
  format: ndjson
  ndjson:
    max_line_bytes: 1048576

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.external_id"
      required: true
      transforms: [trim]
    - type: email
      from: "$.email"
      transforms: [trim, lowercase]
  attributes: {}
  pii_paths: ["$.email"]
  on_error: quarantine

events:
  enabled: true
  mode: row
  name:
    from: "$.event_name"
  occurred_at:
    from: "$.occurred_at"
    formats: ["auto"]
  properties:
    from: "$.properties"
    include: ["*"]
    exclude: []
  on_error: quarantine

dedupe:
  mode: hash
  fields: ["$.external_id", "$.event_name", "$.occurred_at"]
  namespace: "braze.events"

chunking:
  rows_per_batch: 500
  rows_per_chunk: 5000

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
"##,
    ),
    (
        "insider_one.profiles",
        r##"dsl_version: 1
name: insider-one-profiles
provider: insider_one

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.insider_id"
      required: true
      transforms: [trim]
    - type: email
      from: "$.email"
      transforms: [trim, lowercase]
    - type: phone
      from: "$.phone"
      transforms: [trim]
  attributes:
    legacy_uuid:
      from: "$.uuid"
      type: string
      transforms: [trim]
    first_name:
      from: "$.first_name"
      type: string
      transforms: [trim]
      pii: true
    last_name:
      from: "$.last_name"
      type: string
      transforms: [trim]
      pii: true
    country:
      from: "$.country"
      type: string
      transforms: [trim, uppercase]
    last_seen_at:
      from: "$.upta"
      type: datetime
      transforms: ['parse_date("auto")']
  attributes_from:
    - from: "$"
      exclude:
        - insider_id
        - uuid
        - email
        - phone
        - first_name
        - last_name
        - country
        - upta
      key_transform: snake_case
      pii: ["name", "address", "ip", "ip_address"]
      max_length: 4096
  pii_paths: ["$.email", "$.phone", "$.first_name", "$.last_name"]
  on_error: quarantine

events:
  enabled: false

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
"##,
    ),
    (
        "insider_one.events",
        r##"dsl_version: 1
name: insider-one-events
provider: insider_one

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.insider_id"
      required: true
      transforms: [trim]
  attributes: {}
  on_error: quarantine

events:
  enabled: true
  mode: row
  name:
    from: "$.event_name"
    on_unmapped: error
  occurred_at:
    from: "$.event_time"
    formats: ["auto"]
  properties:
    from: "$"
    include: ["*"]
    exclude: ["insider_id", "event_name", "event_time"]
  on_error: quarantine

dedupe:
  mode: hash
  fields: ["$.insider_id", "$.event_name", "$.event_time"]
  namespace: "insider_one.events"

chunking:
  rows_per_batch: 500
  rows_per_chunk: 5000

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
"##,
    ),
    (
        "dengage.contacts",
        r##"dsl_version: 1
name: dengage-contacts
provider: dengage

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.contact_key"
      required: true
      transforms: [trim]
    - type: email
      from: "$.email"
      transforms: [trim, lowercase]
    - type: phone
      from: ["$.gsm", "$.phone"]
      transforms: [trim]
  attributes:
    first_name:
      from: "$.first_name"
      type: string
      transforms: [trim]
      pii: true
    last_name:
      from: "$.last_name"
      type: string
      transforms: [trim]
      pii: true
  attributes_from:
    - from: "$"
      exclude: [contact_key, email, gsm, phone, first_name, last_name]
      key_transform: snake_case
      pii: ["name", "address", "ip", "ip_address"]
      max_length: 4096
  pii_paths: ["$.email", "$.gsm", "$.phone", "$.first_name", "$.last_name"]
  on_error: quarantine

events:
  enabled: false

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
"##,
    ),
    (
        "dengage.events",
        r##"dsl_version: 1
name: dengage-events-page-view
provider: dengage

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.key"
      required: true
      transforms: [trim]
  attributes: {}
  on_error: quarantine

events:
  enabled: true
  mode: row
  name:
    default: "page_view"
  occurred_at:
    from: "$.event_date"
    formats: ["auto"]
  properties:
    from: "$"
    include: ["*"]
    exclude: ["key", "event_date"]
  on_error: quarantine

dedupe:
  mode: hash
  fields: ["$.key", "$.event_date"]
  namespace: "dengage.events.page_view"

chunking:
  rows_per_batch: 500
  rows_per_chunk: 5000

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
"##,
    ),
    (
        "customer_io.people",
        r##"dsl_version: 1
name: customer-io-people
provider: customer_io

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: ["$.id", "$.cio_id"]
      required: true
      transforms: [trim]
    - type: email
      from: "$.email"
      transforms: [trim, lowercase]
    - type: phone
      from: "$.phone"
      transforms: [trim]
  attributes:
    first_name:
      from: "$.first_name"
      type: string
      transforms: [trim]
      pii: true
    last_name:
      from: "$.last_name"
      type: string
      transforms: [trim]
      pii: true
    legacy_cio_id:
      from: "$.cio_id"
      type: string
      transforms: [trim]
    source_created_at:
      from: "$.created_at"
      type: datetime
      transforms: ['parse_date("epoch_s")']
  attributes_from:
    - from: "$"
      exclude: [id, cio_id, email, phone, first_name, last_name, created_at]
      key_transform: snake_case
      pii: ["name", "address", "ip", "ip_address"]
      max_length: 4096
  pii_paths: ["$.email", "$.phone", "$.first_name", "$.last_name"]
  on_error: quarantine

events:
  enabled: false

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
"##,
    ),
    (
        "customer_io.events",
        r##"dsl_version: 1
name: customer-io-events
provider: customer_io

source:
  format: ndjson
  ndjson:
    max_line_bytes: 1048576

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$.person_id"
      required: true
      transforms: [trim]
  attributes: {}
  on_error: quarantine

events:
  enabled: true
  mode: row
  name:
    from: "$.event_name"
  occurred_at:
    from: "$.timestamp"
    formats: ["epoch_s", "iso8601"]
  properties:
    from: "$.data"
    include: ["*"]
    exclude: []
  on_error: quarantine

dedupe:
  mode: hash
  fields: ["$.person_id", "$.event_name", "$.timestamp"]
  namespace: "customer_io.events"

chunking:
  rows_per_batch: 500
  rows_per_chunk: 5000

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
"##,
    ),
    (
        "salesforce_marketing_cloud.contacts",
        r##"dsl_version: 1
name: salesforce-marketing-cloud-contacts
provider: salesforce_marketing_cloud

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]
    trim_headers: true

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$['Contact Key']"
      required: true
      transforms: [trim]
    - type: email
      from: "$['Email Address']"
      transforms: [trim, lowercase]
    - type: phone
      from: "$['Phone']"
      transforms: [trim]
  attributes:
    first_name:
      from: "$['First Name']"
      type: string
      transforms: [trim]
      pii: true
    last_name:
      from: "$['Last Name']"
      type: string
      transforms: [trim]
      pii: true
  attributes_from:
    - from: "$"
      exclude:
        - Contact Key
        - Email Address
        - Phone
        - First Name
        - Last Name
      key_transform: snake_case
      pii: ["name", "address", "ip", "ip_address"]
      max_length: 4096
  pii_paths: ["$['Email Address']", "$['Phone']", "$['First Name']", "$['Last Name']"]
  on_error: quarantine

events:
  enabled: false

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
"##,
    ),
    (
        "salesforce_marketing_cloud.events",
        r##"dsl_version: 1
name: salesforce-marketing-cloud-events
provider: salesforce_marketing_cloud

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]
    trim_headers: true

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$['Contact Key']"
      required: true
      transforms: [trim]
    - type: email
      from: "$['Email Address']"
      transforms: [trim, lowercase]
  attributes: {}
  pii_paths: ["$['Email Address']"]
  on_error: quarantine

events:
  enabled: true
  mode: row
  name:
    from: "$['Event Name']"
  occurred_at:
    from: "$['Event Date']"
    formats: ["auto"]
  properties:
    from: "$"
    include: ["*"]
    exclude: ["Contact Key", "Email Address", "Event Name", "Event Date"]
  on_error: quarantine

dedupe:
  mode: hash
  fields: ["$['Contact Key']", "$['Event Name']", "$['Event Date']"]
  namespace: "salesforce_marketing_cloud.events"

chunking:
  rows_per_batch: 500
  rows_per_chunk: 5000

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
"##,
    ),
    (
        "salesforce_data_cloud.unified_profiles",
        r##"dsl_version: 1
name: salesforce-data-cloud-unified-profiles
provider: salesforce_data_cloud

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]
    trim_headers: true

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$['Unified Individual Id']"
      required: true
      transforms: [trim]
    - type: email
      from: "$['Email']"
      transforms: [trim, lowercase]
    - type: phone
      from: "$['Phone']"
      transforms: [trim]
  attributes:
    first_name:
      from: "$['First Name']"
      type: string
      transforms: [trim]
      pii: true
    last_name:
      from: "$['Last Name']"
      type: string
      transforms: [trim]
      pii: true
  attributes_from:
    - from: "$"
      exclude:
        - Unified Individual Id
        - Email
        - Phone
        - First Name
        - Last Name
      key_transform: snake_case
      pii: ["name", "address", "ip", "ip_address"]
      max_length: 4096
  pii_paths: ["$['Email']", "$['Phone']", "$['First Name']", "$['Last Name']"]
  on_error: quarantine

events:
  enabled: false

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
"##,
    ),
    (
        "salesforce_data_cloud.engagement",
        r##"dsl_version: 1
name: salesforce-data-cloud-engagement
provider: salesforce_data_cloud

source:
  format: csv
  csv:
    delimiter: ","
    header: true
    null_values: ["", "NULL", "null", "\\N"]
    trim_headers: true

profile:
  enabled: true
  identifiers:
    - type: external_id
      from: "$['Unified Individual Id']"
      required: true
      transforms: [trim]
  attributes: {}
  on_error: quarantine

events:
  enabled: true
  mode: row
  name:
    from: "$['Event Name']"
  occurred_at:
    from: "$['Event Date']"
    formats: ["auto"]
  properties:
    from: "$"
    include: ["*"]
    exclude: ["Unified Individual Id", "Event Name", "Event Date"]
  on_error: quarantine

dedupe:
  mode: hash
  fields: ["$['Unified Individual Id']", "$['Event Name']", "$['Event Date']"]
  namespace: "salesforce_data_cloud.engagement"

chunking:
  rows_per_batch: 500
  rows_per_chunk: 5000

error_handling:
  on_error: quarantine
  max_errors: 10000
  max_error_rate: 0.05
  quarantine_raw_truncate_bytes: 512

parity:
  sample_size: 100
"##,
    ),
];

/// Look up a preset by dotted name (`braze.profiles`) or slash path
/// (`braze/profiles`, `presets/imports/braze/profiles.yaml`).
pub fn get(name: &str) -> Option<&'static str> {
    let normalized = name
        .trim()
        .trim_start_matches("presets/imports/")
        .trim_end_matches(".yaml")
        .replace('/', ".");
    PRESETS
        .iter()
        .find(|(k, _)| *k == normalized)
        .map(|(_, v)| *v)
}

pub fn names() -> Vec<&'static str> {
    PRESETS.iter().map(|(k, _)| *k).collect()
}
