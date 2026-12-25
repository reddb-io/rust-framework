//! The core of Laravel for Rust: errors, the context, the service container, and configuration.
//!
//! This crate is part of `laravel-rust`, which re-exports everything in it. Depend on `laravel-rust`
//! instead: this crate's API can change in any release.

extern crate self as laravel;

// Cargo builds this crate before every other crate with a `database` feature, so this is the only error.
#[cfg(all(
    feature = "database",
    not(any(
        feature = "database-sqlite",
        feature = "database-postgres",
        feature = "database-mysql",
        feature = "database-reddb"
    ))
))]
compile_error!(
    "enable a database driver feature: `database-sqlite`, `database-postgres`, `database-mysql`, or `database-reddb`"
);

#[doc(hidden)]
pub mod auth;
#[doc(hidden)]
pub mod clock;
pub mod config;
pub mod container;
pub mod context;
#[doc(hidden)]
pub mod cookie;
pub mod crypt;
#[cfg(feature = "database")]
#[doc(hidden)]
pub mod db;
pub mod embed;
#[doc(hidden)]
pub mod enums;
#[doc(hidden)]
pub mod error;
#[doc(hidden)]
pub mod errors;
#[doc(hidden)]
pub mod event;
#[doc(hidden)]
pub mod foundation;
pub mod hash;
#[doc(hidden)]
pub mod html;
#[doc(hidden)]
pub mod http;
pub mod lang;
pub mod lottery;
#[doc(hidden)]
pub mod mail;
#[doc(hidden)]
pub mod notification;
pub mod numeric;
pub mod str;
pub mod stream;
pub mod task;
#[doc(hidden)]
pub mod testing;
pub mod time;
#[doc(hidden)]
pub mod tls;
#[doc(hidden)]
pub mod type_map;
#[doc(hidden)]
pub mod validation;

#[doc(hidden)]
pub use inventory as __inventory;

pub use crate::clock::now;
pub use crate::config::config;
pub use crate::container::resolve;
pub use crate::context::{once, once_for};
pub use crate::enums::Enum;
pub use crate::error::{Error, ErrorContext, OrAbort, Result, abort, abort_if, abort_unless, abort_with, report};

/// The framework's version, which every crate of the framework shares.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
