//! AMQP 1.0 framing layer.
//!
//! This module provides the core types and utilities for working with AMQP 1.0 frames.
//! It handles the wire‑format encoding and decoding of frames, including the fixed
//! 8‑byte header, optional extended header, payload, and the mandatory frame‑end byte.
//!
//! # Frame Structure
//!
//! Every AMQP frame has the following layout:
//!
//! - **Header (8 bytes)**:
//!   - `size` (4 bytes, big‑endian): total frame size including the header.
//!   - `doff` (1 byte): data offset from the start of the frame to the payload,
//!     measured in 4‑byte words. The minimum value is `2` (only the basic header).
//!   - `type` (1 byte): frame type (`0x00` = AMQP, `0x01` = SASL, `0x02` = TLS extension).
//!   - `channel` (2 bytes, big‑endian): channel identifier (0 for connection‑level frames).
//! - **Extended Header** (optional, `(doff - 2) * 4` bytes) – not currently used.
//! - **Payload** (variable length, up to `size - doff*4` bytes).
//! - **Frame End Byte** (1 byte): always `0x00`.
//!
//! # Main Types
//!
//! - [`Frame`] – Represents a complete AMQP frame with its header and body.
//! - [`FrameBody`] – Enumeration of possible frame payloads (protocol header,
//!   AMQP performatives, raw data for SASL/TLS).
//! - [`FrameHeader`] – The fixed 8‑byte header.
//! - [`FrameCodec`] – A Tokio codec that implements `Encoder` and `Decoder` for
//!   asynchronous frame streaming.
//!
//! # Transport
//!
//! The [`transport`] submodule provides the [`Transport`](transport::Transport) enum,
//! which wraps either a plain TCP or TLS stream and implements `AsyncRead + AsyncWrite`,
//! enabling seamless integration with the codec.
//!
//! # Examples
//!
//! Creating and encoding a simple AMQP frame:
//!
//! ```
//! use qq_protocol::framing::{Frame, FrameBody, FrameType};
//! use bytes::BytesMut;
//!
//! let frame = Frame::new(FrameType::Amqp, 0, FrameBody::ProtocolHeader {
//!     protocol_id: 0,
//!     major: 1,
//!     minor: 0,
//!     revision: 0,
//! });
//!
//! let mut buf = BytesMut::new();
//! frame.encode(&mut buf);
//! ```

pub mod frame;
pub mod codec;
pub mod transport;

pub use frame::{Frame, FrameBody, FrameHeader, FrameType,
    encode_described_type, encode_amqp_value, decode_amqp_value, decode_described_type,};

pub use codec::FrameCodec;
