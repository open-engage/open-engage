use super::common::*;
use crate::services::ServiceState;

/// One manifest form field (`auth_fields` / `config_fields` entry).
fn field(
    key: &str,
    label: &str,
    secret: bool,
    required: bool,
    placeholder: &str,
    help: &str,
) -> Value {
    json!({
        "key": key,
        "label": label,
        "secret": secret,
        "required": required,
        "placeholder": placeholder,
        "help": help,
    })
}

fn capability(kind: &str, label: &str, description: &str) -> Value {
    json!({"kind": kind, "label": label, "description": description})
}

/// The 7 third-party provider manifests, in catalog order. Pure and sync so
/// other handlers (e.g. the `/integrations` Inertia page) reuse the same
/// source of truth between REST and page props.
pub(crate) fn manifests() -> Vec<Value> {
    vec![
        json!({
            "id": "meta",
            "name": "Meta",
            "provider_label": "Meta (Facebook & Instagram)",
            "category": "Ads & audiences",
            "accent": "#60A5FA",
            "short": "M",
            "capabilities": [
                capability("audience_sync", "Custom Audience sync", "Sync segment membership to Meta Custom Audiences with SHA-256 hashed identifiers."),
                capability("event_forward", "Conversions API", "Forward events to a Meta Pixel with event_id deduplication."),
            ],
            "supports_oauth": true,
            "oauth_configured": providers::oauth::oauth_configured("meta"),
            "auth_fields": [
                field("access_token", "Access token (system user or OAuth)", true, true, "EAA...", "Needs ads_management (and business_management for ad accounts) scope."),
            ],
            "config_fields": [
                field("ad_account_id", "Ad account ID", false, false, "act_123456789", "Digits or act_ prefix. Required before audience sync test."),
                field("pixel_id", "Pixel ID", false, false, "118920441772", "Used by Conversions API flows (can override per flow)."),
                field("graph_api_version", "Graph API version", false, false, "v25.0", "Defaults to v25.0."),
            ],
            "data_exchanged": [
                "Hashed email, phone and external ID from segment members (SHA-256, never raw identifiers)",
                "Server conversion events (event name, value, currency) for Conversions API flows",
            ],
            "prerequisites": [
                "Meta app with ads_management scope; business_management for ad account access.",
                "Pixel ID required for Conversions API flows (set on the connection or per flow).",
                "Ad account ID required before audience sync can create or update a Custom Audience.",
                "Users must have consented to Meta data sharing under your privacy policy.",
            ],
            "instructions": [
                "Create a Meta system user or connect with OAuth, then paste the access token.",
                "Set the Ad account ID (and Pixel ID if you use Conversions API) on the connection.",
                "Run Test connection, then choose the segment and sync settings on the flow.",
                "Run the flow test, then activate the flow.",
            ],
            "keywords": "meta facebook instagram ads custom audiences conversions capi pixel",
        }),
        json!({
            "id": "google_ads",
            "name": "Google Ads",
            "provider_label": "Google Ads",
            "category": "Ads & audiences",
            "accent": "#60A5FA",
            "short": "G",
            "capabilities": [
                capability("audience_sync", "Customer Match", "Sync hashed emails/phones to Google Ads Customer Match lists via Offline User Data Jobs."),
            ],
            "supports_oauth": true,
            "oauth_configured": providers::oauth::oauth_configured("google_ads"),
            "auth_fields": [
                field("refresh_token", "OAuth refresh token", true, false, "1//...", "Recommended for long-lived access. Provide refresh_token or access_token."),
                field("access_token", "OAuth access token", true, false, "ya29...", "Short-lived alternative to refresh_token."),
                field("developer_token", "Google Ads developer token", true, false, "...", "Optional override — defaults to OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN on server."),
            ],
            "config_fields": [
                field("customer_id", "Customer ID", false, false, "1234567890", "10-digit Google Ads customer ID (hyphens ok). Required before syncing."),
                field("login_customer_id", "Manager (MCC) login-customer-id", false, false, "1002218890", "Optional — manager account ID when accessing via MCC."),
            ],
            "data_exchanged": [
                "SHA-256 hashed email and phone numbers for Customer Match lists",
                "User list names and membership life span settings",
            ],
            "prerequisites": [
                "Google Ads developer token (env OPENENGAGE_GOOGLE_ADS_DEVELOPER_TOKEN) with Customer Match access.",
                "OAuth user must have access to the ad customer (and MCC login customer ID if applicable).",
                "Confirm segment members consented to Google Ads user data use (GRANTED).",
            ],
            "instructions": [
                "Connect with OAuth or paste a refresh token from a user with access to the ad account.",
                "Ensure the server has a Google Ads developer token configured.",
                "Set the Customer ID (and manager ID via MCC if needed), then run Test connection.",
                "Create the flow, run the flow test, then activate.",
            ],
            "keywords": "google ads customer match remarketing audiences offline jobs",
        }),
        json!({
            "id": "tiktok",
            "name": "TikTok",
            "provider_label": "TikTok Ads",
            "category": "Ads & audiences",
            "accent": "#FAFAFA",
            "short": "♪",
            "capabilities": [
                capability("audience_sync", "Custom Audience sync", "Upload hashed identifier files to TikTok DMP custom audiences."),
                capability("event_forward", "Events API", "Forward server conversion events to a TikTok Pixel via Events API."),
            ],
            "supports_oauth": true,
            "oauth_configured": providers::oauth::oauth_configured("tiktok"),
            "auth_fields": [
                field("access_token", "TikTok advertiser access token", true, true, "...", "Sent in Access-Token header. Long-term token from Business Center app or OAuth."),
            ],
            "config_fields": [
                field("advertiser_id", "Advertiser ID", false, true, "7291840012", "Required — TikTok API calls and tests scope to this advertiser."),
                field("pixel_code", "Pixel code", false, false, "C7X9...", "Required for Events API flows (can also set per flow)."),
            ],
            "data_exchanged": [
                "SHA-256 hashed email or phone identifier files for custom audiences",
                "Server conversion events forwarded to the TikTok Pixel",
            ],
            "prerequisites": [
                "TikTok rejects audience updates that leave fewer than 1,000 users.",
                "Advertiser ID is required — API calls and tests scope to this advertiser.",
                "Pixel code required for Events API flows.",
            ],
            "instructions": [
                "Create a TikTok app in Business Center or connect with OAuth, then paste the access token.",
                "Set the Advertiser ID (and Pixel code for Events API flows), then run Test connection.",
                "Create the flow for a segment, run the flow test, then activate.",
            ],
            "keywords": "tiktok ads custom audiences events api pixel dmp advertiser",
        }),
        json!({
            "id": "google_analytics",
            "name": "Google Analytics 4",
            "provider_label": "Google Analytics (GA4)",
            "category": "Analytics",
            "accent": "#FBBF24",
            "short": "G4",
            "capabilities": [
                capability("event_forward", "Measurement Protocol", "Forward mapped server events to a GA4 property."),
            ],
            "supports_oauth": false,
            "oauth_configured": false,
            "auth_fields": [
                field("api_secret", "Measurement Protocol API secret", true, true, "...", "Created in GA4 Admin → Data Streams → Measurement Protocol API secrets."),
            ],
            "config_fields": [
                field("measurement_id", "Measurement ID", false, true, "G-XXXXXXXXXX", "GA4 data stream Measurement ID."),
            ],
            "data_exchanged": [
                "Mapped server events (event name and non-personal properties) sent to GA4",
            ],
            "prerequisites": [
                "GA4 property with a web data stream and a Measurement Protocol API secret.",
                "Measurement ID (G-…) for the data stream.",
            ],
            "instructions": [
                "In GA4 Admin, open the data stream and create a Measurement Protocol API secret.",
                "Paste the secret and set the Measurement ID, then run Test connection.",
                "Map your events on the flow, run the flow test, then activate.",
            ],
            "keywords": "google analytics ga4 measurement protocol events forwarding",
        }),
        json!({
            "id": "hubspot",
            "name": "HubSpot",
            "provider_label": "HubSpot CRM",
            "category": "CRM",
            "accent": "#FB923C",
            "short": "H",
            "capabilities": [
                capability("record_sync", "Contact sync", "Upsert HubSpot contacts from segment profiles with field mapping."),
            ],
            "supports_oauth": false,
            "oauth_configured": false,
            "auth_fields": [
                field("access_token", "Private App token", true, true, "pat-...", "Needs crm.objects.contacts read and write scopes."),
            ],
            "config_fields": [
                field("api_version", "CRM API version path", false, false, "v3", "Default v3 (e.g. v3 or dated version like 2026-09)."),
            ],
            "data_exchanged": [
                "Contact properties mapped from segment profiles (email, phone and mapped traits)",
            ],
            "prerequisites": [
                "HubSpot Private App token with crm.objects.contacts read and write scopes.",
            ],
            "instructions": [
                "In HubSpot, create a Private App with contacts read/write scopes and copy its token.",
                "Paste the token, run Test connection, then create a contact sync flow for a segment.",
                "Map profile fields to HubSpot properties, run the flow test, then activate.",
            ],
            "keywords": "hubspot crm contacts sync records private app",
        }),
        json!({
            "id": "mailchimp",
            "name": "Mailchimp",
            "provider_label": "Mailchimp",
            "category": "Messaging & email",
            "accent": "#FDE047",
            "short": "Mc",
            "capabilities": [
                capability("audience_sync", "List sync", "Sync segment members into a Mailchimp audience and unsubscribe on exit."),
            ],
            "supports_oauth": false,
            "oauth_configured": false,
            "auth_fields": [
                field("api_key", "API key (key-usXX)", true, true, "abcd1234-us21", "Datacenter (us21 etc.) is inferred from the suffix after -."),
            ],
            "config_fields": [
                field("server_prefix", "Server prefix (datacenter)", false, false, "us21", "Inferred from API key suffix when blank."),
            ],
            "data_exchanged": [
                "Subscriber email address and mapped merge fields for the target audience",
            ],
            "prerequisites": [
                "Mailchimp API key for the account that owns the target audience.",
                "List (audience) ID required on the flow.",
            ],
            "instructions": [
                "Copy an API key from Mailchimp account settings and paste it here.",
                "Run Test connection, then create a list sync flow with the target List ID.",
                "Run the flow test, then activate.",
            ],
            "keywords": "mailchimp email list audience sync subscribers",
        }),
        json!({
            "id": "slack",
            "name": "Slack",
            "provider_label": "Slack",
            "category": "Messaging & email",
            "accent": "#F472B6",
            "short": "S",
            "capabilities": [
                capability("notification", "Channel alerts", "Post a Slack message when users enter a segment or matching lifecycle events fire."),
            ],
            "supports_oauth": false,
            "oauth_configured": false,
            "auth_fields": [
                field("access_token", "Bot User OAuth Token (xoxb-…)", true, true, "xoxb-...", "Needs chat:write scope; invite the bot to target channels."),
            ],
            "config_fields": [],
            "data_exchanged": [
                "Alert message text rendered from the flow template (event type and user ID)",
            ],
            "prerequisites": [
                "Slack bot token with chat:write scope.",
                "Invite the bot to the target channel before sending alerts.",
            ],
            "instructions": [
                "Create a Slack app with the chat:write bot scope and install it to your workspace.",
                "Paste the Bot User OAuth Token, run Test connection, then invite the bot to the channel.",
                "Create a notification flow with the channel and message template, test, then activate.",
            ],
            "keywords": "slack notifications alerts channel messaging bot",
        }),
    ]
}

/// Roadmap (not-yet-built) providers shown as "coming soon" cards.
pub(crate) fn roadmap_items() -> Vec<Value> {
    vec![
        json!({"id": "linkedin_ads", "name": "LinkedIn Matched Audiences", "category": "Ads & audiences", "status": "coming_soon"}),
        json!({"id": "x_ads", "name": "X (Twitter) Audiences", "category": "Ads & audiences", "status": "coming_soon"}),
        json!({"id": "pinterest", "name": "Pinterest Audiences", "category": "Ads & audiences", "status": "coming_soon"}),
        json!({"id": "snapchat", "name": "Snapchat Audiences", "category": "Ads & audiences", "status": "coming_soon"}),
        json!({"id": "klaviyo", "name": "Klaviyo", "category": "Messaging & email", "status": "coming_soon"}),
        json!({"id": "salesforce", "name": "Salesforce Marketing Cloud", "category": "CRM", "status": "coming_soon"}),
    ]
}

pub(crate) async fn catalog_index(
    request: &Request,
    state: &ServiceState,
) -> Result<Response, Response> {
    authorize_scope(request, Scope::Read, state).await?;
    Ok(json_resp(
        json!({"data": manifests(), "env": providers::oauth::env_status()}),
        200,
    ))
}
