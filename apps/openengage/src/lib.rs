pub mod analytics;
pub mod app;
pub mod config;
pub mod console;
pub mod health;
pub mod http;
mod metrics;
pub mod models;
pub mod observability;
pub mod routes;
pub mod services;

pub use app::{configure, configure_for_role, create, run_with_default_role};
pub use health::RoleHealth;
