//! Official push adapters (W8C): FCM HTTP v1, APNs token API, OneSignal and
//! Expo Push.

mod apns;
mod expo;
mod fcm;
mod onesignal;
mod shared;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use crate::channels::types::ChannelProviderAdapter;

pub use apns::ApnsAdapter;
pub use expo::ExpoAdapter;
pub use fcm::FcmAdapter;
pub use onesignal::OneSignalAdapter;

pub fn adapters() -> Vec<Arc<dyn ChannelProviderAdapter>> {
    vec![
        Arc::new(FcmAdapter::new()),
        Arc::new(ApnsAdapter::new()),
        Arc::new(OneSignalAdapter::new()),
        Arc::new(ExpoAdapter::new()),
    ]
}
