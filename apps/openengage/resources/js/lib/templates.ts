/** Starter documents for the dashboard's JSON/YAML editors. */

export const SEGMENT_RULE_TEMPLATE = JSON.stringify(
    {
        type: 'and',
        children: [
            { type: 'attribute', attribute: 'country', op: 'eq', value: 'TR' },
            { type: 'event', event: 'page_viewed', window: 'P7D', op: 'gte', count: 1 },
        ],
    },
    null,
    2,
);

export const JOURNEY_DEFINITION_TEMPLATE = JSON.stringify(
    {
        trigger: { type: 'api' },
        entry_conditions: null,
        exit_conditions: [],
        goals: [],
        entry_node_id: 'start',
        nodes: [{ id: 'start', type: 'end', outcome: 'completed' }],
        edges: [],
    },
    null,
    2,
);

export const IMPORT_MAPPING_TEMPLATE = `dsl_version: 1
name: csv-profiles-and-events
provider: generic

source:
  format: csv
  encoding: utf-8
  max_row_bytes: 262144
  csv:
    delimiter: ","
    quote: "\\""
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
`;
