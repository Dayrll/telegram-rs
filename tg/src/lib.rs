//! Core: MTProto networking (grammers), persisted session and user client.

pub mod admin;
pub mod auth;
pub mod block;
pub mod client;
pub mod custom_emoji;
pub mod error;
pub mod forum;
pub mod model;
pub mod privacy;
pub mod secure_fs;
pub mod session;
pub mod session_crypto;

pub use error::{Error, ErrorKind, Result};