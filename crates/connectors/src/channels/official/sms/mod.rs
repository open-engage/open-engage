//! Official SMS adapters (W8B): Vonage Messages API v1 and Plivo.

mod common;
mod plivo;
mod vonage;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use crate::channels::types::ChannelProviderAdapter;

pub fn adapters() -> Vec<Arc<dyn ChannelProviderAdapter>> {
    vec![
        Arc::new(vonage::VonageAdapter),
        Arc::new(plivo::PlivoAdapter),
    ]
}
