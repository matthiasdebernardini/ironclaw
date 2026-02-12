//! ClawkieTalkie - P2P communication channel for IronClaw.
//!
//! Built on iroh for peer-to-peer connectivity between mobile devices,
//! desktops, and other IronClaw instances. Adapted from CloudWalk.
//!
//! # Architecture
//!
//! - `node` - Low-level iroh endpoint wrapper
//! - `protocol` - IronClaw-specific message types
//! - `fsm` - Connection state machine (15 states, 31+ events)
//! - `channel` - IronClaw Channel trait implementation

pub mod channel;
pub mod fsm;
pub mod node;
pub mod protocol;

// FFI module - only compiled when ffi feature is enabled
#[cfg(feature = "ffi")]
pub mod ffi_impl;

pub use channel::ClawkieTalkieChannel;
pub use node::{ClawkieTalkieNode, PairingPayload};
pub use protocol::ProtocolMessage;
