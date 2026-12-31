//! Official email adapters (W8A): SendGrid, Mailgun, Postmark, Resend.

mod common;
mod mailgun;
mod postmark;
mod resend;
mod sendgrid;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use crate::channels::types::ChannelProviderAdapter;

pub fn adapters() -> Vec<Arc<dyn ChannelProviderAdapter>> {
    vec![
        Arc::new(sendgrid::SendGridAdapter),
        Arc::new(mailgun::MailgunAdapter),
        Arc::new(postmark::PostmarkAdapter),
        Arc::new(resend::ResendAdapter),
    ]
}
