//! Tokio codec adapter for async frame streaming.
//!
//! This module provides the [`FrameCodec`] type, which implements
//! `tokio_util::codec::{Encoder, Decoder}` to integrate AMQP frame handling
//! with Tokio’s asynchronous I/O framework. It allows you to wrap any
//! `AsyncRead + AsyncWrite` stream in a `Framed` that automatically
//! encodes/decodes [`Frame`]s.
//!
//! The codec enforces a maximum frame size (configurable, default 16 MiB)
//! to prevent resource exhaustion. Frames that exceed this limit cause a
//! decoding error.

use crate::{Result, framing::Frame, error::FrameError, ProtocolError};
use bytes::{BytesMut, BufMut};
use tokio_util::codec::{Encoder, Decoder};
use std::io;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::codec::Framed;


/// Default maximum frame size (16 MB)
const MAX_FRAME_SIZE: usize = 16 * 1024 * 1024;

/// Tokio codec for encoding and decoding AMQP frames.
///
/// This struct is used with `tokio_util::codec::Framed` to transform an
/// asynchronous byte stream into a stream of AMQP frames. It handles the
/// framing details (size prefix, frame‑end marker) defined by the AMQP
/// 1.0 specification.
///
/// # Example
/// ```
/// use tokio::net::TcpStream;
/// use tokio_util::codec::Framed;
/// use qq_protocol::framing::{Frame, FrameCodec};
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let stream = TcpStream::connect("127.0.0.1:5672").await?;
/// let framed = Framed::new(stream, FrameCodec::new());
/// // Use framed as a `Sink<Frame>` and `Stream<Item = Result<Frame>>`.
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct FrameCodec {
    /// Maximum allowed frame size in bytes. Frames larger than this cause an error.
    max_frame_size: usize,
}

impl FrameCodec {
    /// Creates a new codec with the default maximum frame size (16 MiB).
    pub fn new() -> Self {
        Self { max_frame_size: MAX_FRAME_SIZE }
    }

    /// Creates a new codec with a custom maximum frame size.
    ///
    /// # Arguments
    /// * `size` – The maximum frame size in bytes.
    pub fn with_max_frame_size(size: usize) -> Self {
        Self { max_frame_size: size }
    }
}

impl Default for FrameCodec {
    fn default() -> Self {
        Self::new()
    }
}

impl Encoder<Frame> for FrameCodec {
    type Error = io::Error;

    /// Encodes an AMQP frame into the provided byte buffer.
    ///
    /// This method simply delegates to [`Frame::encode`]. It never fails;
    /// the only possible errors would be from the underlying I/O, which
    /// are handled later by the transport.
    fn encode(&mut self, item: Frame, dst: &mut BytesMut) -> std::result::Result<(), Self::Error> {
        item.encode(dst);
        Ok(())
    }
}

impl Decoder for FrameCodec {
    type Item = Frame;
    type Error = io::Error;

    /// Attempts to decode a frame from the given byte buffer.
    ///
    /// Validates frame size against `max_frame_size` before decoding to prevent
    /// memory exhaustion attacks. Returns `Ok(None)` if the buffer contains
    /// an incomplete frame.
    fn decode(&mut self, src: &mut BytesMut) -> std::result::Result<Option<Self::Item>, Self::Error> {
        // Check if we have enough bytes to read the size header (4 bytes)
        if src.len() < 4 {
            return Ok(None);
        }

        // Peek the frame size from the first 4 bytes (big-endian u32)
        let frame_size = u32::from_be_bytes([src[0], src[1], src[2], src[3]]) as usize;
        
        // Validate against max frame size before attempting to decode
        if frame_size > self.max_frame_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                ProtocolError::FrameTooLarge { 
                    size: frame_size, 
                    max: self.max_frame_size 
                }
            ));
        }

        // Now proceed with normal decoding
        match Frame::decode(src) {
            Ok(frame) => Ok(frame),
            Err(ProtocolError::Frame(FrameError::Incomplete { need: _ })) => {
                // Not enough data yet - this is normal for streaming protocols
                Ok(None)
            }
            Err(e) => Err(io::Error::new(io::ErrorKind::InvalidData, e)),
        }
    }

    /// Handles end‑of‑file condition.
    ///
    /// If a partial frame remains in the buffer at EOF, this returns an error
    /// (incomplete frame). Otherwise, it returns `Ok(None)`.
    fn decode_eof(&mut self, src: &mut BytesMut) -> std::result::Result<Option<Self::Item>, Self::Error> {
        match self.decode(src)? {
            Some(frame) => Ok(Some(frame)),
            None => {
                if src.is_empty() {
                    Ok(None)
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "Incomplete frame at EOF"
                    ))
                }
            }
        }
    }
}

// ──────────────────────────────────────────────────────────────────────
// Stream adapter for convenient usage
// ──────────────────────────────────────────────────────────────────────


/// Creates a framed transport from any `AsyncRead + AsyncWrite` type using
/// the default [`FrameCodec`].
///
/// # Arguments
/// * `io` – The asynchronous I/O object (e.g., `TcpStream`).
///
/// # Returns
/// A `Framed` instance that can be used as a sink and stream of frames.
pub fn framed<T: AsyncRead + AsyncWrite>(io: T) -> Framed<T, FrameCodec> {
    Framed::new(io, FrameCodec::new())
}

/// Creates a framed transport with a custom maximum frame size.
///
/// # Arguments
/// * `io` – The asynchronous I/O object.
/// * `max_frame_size` – Maximum allowed frame size in bytes.
pub fn framed_with_max<T: AsyncRead + AsyncWrite>(
    io: T,
    max_frame_size: usize,
) -> Framed<T, FrameCodec> {
    Framed::new(io, FrameCodec::with_max_frame_size(max_frame_size))
}

