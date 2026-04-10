//! AMQP 1.0 frame structure and serialization.
//!
//! Frames are the basic unit of communication in AMQP. This module implements
//! the 8‑byte header format and the complete encoding/decoding of AMQP values
//! according to the specification. It provides the [`Frame`] type along with
//! its constituent parts ([`FrameHeader`], [`FrameBody`]) and methods for
//! encoding/decoding to/from byte buffers.
//!
//! The encoding logic supports all AMQP primitive types (null, boolean, ubyte,
//! ushort, uint, ulong, byte, short, int, long, float, double, char, timestamp,
//! uuid, binary, string, symbol) as well as described types, lists, maps,
//! and arrays. It uses the types from the `qq_types` crate and implements the
//! required format codes as defined in the AMQP 1.0 specification.

use crate::{Result, error::FrameError, ProtocolError};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use qq_types::*;
use qq_types::{Uuid, Array};
use std::collections::BTreeMap;

// ============================================================================
// AMQP Format Codes
// ============================================================================

/// AMQP 1.0 format codes for primitive types.
/// 
/// These constants define the binary encoding format for AMQP values as specified
/// in section 1.6 of the AMQP 1.0 specification. Each code indicates both the
/// type and the width of the encoded value.
/// 
/// # Categories
/// - Primitives (0x40-0x98): Basic scalar types
/// - Compound (0x45, 0xc0-0xd1): Lists and maps
/// - Arrays (0xe0-0xf0): Homogeneous collections
/// - Described (0x00): Tagged types
mod format {
    // Primitives
    /// Null value (no data follows).   
    pub const NULL: u8            = 0x40;

    // Boolean encodings
    /// Boolean true (no data follows).
    pub const BOOLEAN: u8         = 0x56; // boolean with the byte value 0x00 or 0x01
    /// Boolean false (no data follows).
    pub const BOOLEAN_TRUE: u8    = 0x41;
    /// Boolean with explicit byte value (0x00=false, 0x01=true).
    pub const BOOLEAN_FALSE: u8   = 0x42;
    
    // Unsigned integer encodings
    /// Unsigned 8-bit integer.
    pub const UBYTE: u8           = 0x50;
    /// Unsigned 16-bit integer.
    pub const USHORT: u8          = 0x60;
    /// Unsigned 32-bit integer (4 bytes).
    pub const UINT: u8            = 0x70;
    /// Unsigned 32-bit integer, 0-255 range (1 byte).
    pub const UINT_SMALL: u8      = 0x52; 
    /// Unsigned 32-bit integer, value is 0 (0 bytes).
    pub const UINT0: u8           = 0x43;
    /// Unsigned 64-bit integer (8 bytes).
    pub const ULONG: u8           = 0x80;
    /// Unsigned 64-bit integer (8 bytes).
    pub const ULONG_SMALL: u8     = 0x53; 
    /// Unsigned 64-bit integer, value is 0 (0 bytes).
    pub const ULONG0: u8          = 0x44;
    
    // Signed integer encodings
    /// Signed 8-bit integer.
    pub const BYTE: u8            = 0x51;
    /// Signed 16-bit integer.
    pub const SHORT: u8           = 0x61;
    /// Signed 32-bit integer (4 bytes).
    pub const INT: u8             = 0x71;
    /// Signed 32-bit integer, -128 to 127 range (1 byte).
    pub const INT_SMALL: u8       = 0x54;
    /// Signed 64-bit integer (8 bytes).
    pub const LONG: u8            = 0x81;
    /// Signed 64-bit integer, -128 to 127 range (1 byte).
    pub const LONG_SMALL: u8      = 0x55;

    // Floating point
    /// IEEE 754-2008 binary32 (4 bytes).
    pub const FLOAT: u8           = 0x72;
    /// IEEE 754-2008 binary64 (8 bytes).
    pub const DOUBLE: u8          = 0x82;

    // Other primitives
    /// UTF-32BE Unicode code point (4 bytes).
    pub const CHAR: u8            = 0x73;
    /// Milliseconds since Unix epoch, signed 64-bit (8 bytes).
    pub const TIMESTAMP: u8       = 0x83;
    /// UUID (16 bytes).
    pub const UUID: u8            = 0x98;
    
    // Binary data
    /// Binary data, length 0-255 (1 byte length prefix).
    pub const BINARY8: u8         = 0xa0;
    /// Binary data, length 0-2^32-1 (4 byte length prefix).
    pub const BINARY32: u8        = 0xb0; 
    
    // String types
    /// UTF-8 string, length 0-255 (1 byte length prefix).
    pub const STRING8: u8         = 0xa1;
    /// UTF-8 string, length 0-2^32-1 (4 byte length prefix).
    pub const STRING32: u8        = 0xb1;
    /// ASCII symbolic name, length 0-255 (1 byte length prefix).
    pub const SYMBOL8: u8         = 0xa3;
    /// ASCII symbolic name, length 0-2^32-1 (4 byte length prefix).
    pub const SYMBOL32: u8        = 0xb3;
   
    // Compound types
    /// Empty list (0 elements).
    pub const LIST0: u8           = 0x45;
    /// List with 0-255 bytes of content (1 byte size, 1 byte count).
    pub const LIST8: u8           = 0xc0;
    /// List with 0-2^32-1 bytes of content (4 byte size, 4 byte count).
    pub const LIST32: u8          = 0xd0;
    /// Map with 0-255 bytes of content (1 byte size, 1 byte count).
    pub const MAP8: u8            = 0xc1;
    /// Map with 0-2^32-1 bytes of content (4 byte size, 4 byte count).
    pub const MAP32: u8           = 0xd1;
    
    // Arrays
    /// Array with 0-255 bytes of content (1 byte size, 1 byte count).
    pub const ARRAY8: u8          = 0xe0;
    /// Array with 0-2^32-1 bytes of content (4 byte size, 4 byte count).
    pub const ARRAY32: u8         = 0xf0;

    /// Format code prefix indicating a described type follows.
    /// Described types consist of a descriptor (ulong or symbol) and a value.
    pub const DESCRIBED: u8       = 0x00; // described type indicator
}

// ============================================================================
// Performative Registry
// ============================================================================


/// AMQP 1.0 performative type codes.
///
/// Performatives are the operations that comprise the AMQP protocol. Each
/// performative has a unique numeric code used in the described type descriptor.
///
/// # Categories
/// - Connection (0x10-0x18): open, begin, attach, flow, transfer, disposition, detach, end, close
/// - Transactions (0x19-0x1b): coordinate, declare, discharge
/// - SASL (0x40-0x44): sasl-mechanisms, sasl-init, sasl-challenge, sasl-response, sasl-outcome
pub mod performative {
    /// Code for `open` performative.
    pub const OPEN: u64 = 0x10;
    /// Code for `begin` performative.
    pub const BEGIN: u64 = 0x11;
    /// Code for `attach` performative.
    pub const ATTACH: u64 = 0x12;
    /// Code for `flow` performative.
    pub const FLOW: u64 = 0x13;
    /// Code for `transfer` performative.
    pub const TRANSFER: u64 = 0x14;
    /// Code for `disposition` performative.
    pub const DISPOSITION: u64 = 0x15;
    /// Code for `detach` performative.
    pub const DETACH: u64 = 0x16;
    /// Code for `end` performative.
    pub const END: u64 = 0x17;
    /// Code for `close` performative.
    pub const CLOSE: u64 = 0x18;

    /// Code for `coordinate` performative (transaction coordination).
    pub const COORDINATE: u64 = 0x19;
    /// Code for `declare` performative (transaction declaration).
    pub const DECLARE: u64 = 0x1a;
    /// Code for `discharge` performative (transaction discharge).
    pub const DISCHARGE: u64 = 0x1b;

    /// Code for `sasl-mechanisms` performative.
    pub const SASL_MECHANISMS: u64 = 0x40;
    /// Code for `sasl-init` performative.
    pub const SASL_INIT: u64 = 0x41;
    /// Code for `sasl-challenge` performative.
    pub const SASL_CHALLENGE: u64 = 0x42;
    /// Code for `sasl-response` performative.
    pub const SASL_RESPONSE: u64 = 0x43;
    /// Code for `sasl-outcome` performative.
    pub const SASL_OUTCOME: u64 = 0x44;

    /// Code for `ping` performative (security layer, same as COORDINATE in some contexts).
    pub const PING: u64 = 0x19;
}

/// Maps a performative code to its human-readable name.
/// Converts a performative code to its human-readable name.
/// 
/// Used for debugging and logging purposes.
/// 
/// # Examples
/// ```
/// assert_eq!(performative_name(0x10), "open");
/// assert_eq!(performative_name(0x14), "transfer");
/// assert_eq!(performative_name(0x99), "unknown");
/// ```
fn performative_name(code: u64) -> &'static str {
    match code {
        // Connection
        0x10 => "open",
        0x11 => "begin",
        0x12 => "attach",
        0x13 => "flow",
        0x14 => "transfer",
        0x15 => "disposition",
        0x16 => "detach",
        0x17 => "end",
        0x18 => "close",
        
        // Transactions
        0x19 => "coordinate",
        0x1a => "declare",
        0x1b => "discharge",
        
        // SASL
        0x40 => "sasl-mechanisms",
        0x41 => "sasl-init",
        0x42 => "sasl-challenge",
        0x43 => "sasl-response",
        0x44 => "sasl-outcome",
        
        _ => "unknown",
    }
}

// ============================================================================
// Frame Header
// ============================================================================

/// AMQP frame type discriminator.
/// 
/// The frame type indicates how the frame body should be interpreted and which
/// protocol layer should process it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameType {
    /// AMQP performative frame (normal protocol operations).
    /// Used for open, begin, attach, transfer, etc.
    Amqp = 0x00,
    /// SASL security layer frame.
    /// Used for authentication negotiation before AMQP connection.
    Sasl = 0x01,
    /// TLS security layer frame.
    /// Used for TLS handshake when AMQP is layered over TLS.
    Tls  = 0x02,
}

impl TryFrom<u8> for FrameType {
    type Error = FrameError;

    /// Converts a raw byte to FrameType.
    /// 
    /// # Errors
    /// Returns `InvalidFrameType` if the byte is not a valid frame type (0-2).
    fn try_from(v: u8) -> std::result::Result<Self, FrameError> {
        match v {
            0x00 => Ok(FrameType::Amqp),
            0x01 => Ok(FrameType::Sasl),
            0x02 => Ok(FrameType::Tls),
            _ => Err(FrameError::InvalidFrameType(v)),
        }
    }
}

/// Fixed 8-byte header prepended to every AMQP frame.
/// 
/// The header provides framing information allowing the receiver to determine
/// the frame boundaries and route the frame to the appropriate channel.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FrameHeader {
    /// Total frame size in bytes, including header and frame-end marker (0x00).
    /// Maximum allowed is typically 16MB (16,777,215 bytes).    
    pub size: u32,
    /// Data offset in 4-byte words (aka DOFF).
    /// Indicates where the frame body begins. Minimum value is 2 (8 bytes).
    pub doff: u8,
    /// Type of frame (AMQP, SASL, or TLS).
    pub frame_type: FrameType,
    /// Channel identifier (0 for connection‑level frames).
    pub channel: u16,
}

impl FrameHeader {
    /// Minimum valid frame size (8 bytes).  
    /// This is the smallest possible AMQP frame header.
    pub const MIN_SIZE: u32 = 8;

    /// Encodes the header into the buffer in network byte order (big-endian).
    /// 
    /// # Arguments
    /// * `buf` - Destination buffer, must have at least 8 bytes capacity.
    /// 
    /// # Format
    /// - Bytes 0-3: Size (uint32 big-endian)
    /// - Byte 4: DOFF (uint8)
    /// - Byte 5: Frame type (uint8)
    /// - Bytes 6-7: Channel (uint16 big-endian)
    pub fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32(self.size);
        buf.put_u8(self.doff);
        buf.put_u8(self.frame_type as u8);
        buf.put_u16(self.channel);
    }

    /// Decodes a header from the buffer, consuming 8 bytes.
    /// 
    /// # Arguments
    /// * `buf` - Source buffer, must contain at least 8 bytes.
    /// 
    /// # Errors
    /// Returns `Incomplete` if fewer than 8 bytes available.
    /// Returns `InvalidFormat` if size < MIN_SIZE or doff < 2.
    pub fn decode(buf: &mut BytesMut) -> Result<Self> {
        if buf.len() < 8 {
            return Err(ProtocolError::Frame(FrameError::Incomplete { need: 8 - buf.len() }));
        }

        let size = buf.get_u32();
        let doff = buf.get_u8();
        let frame_type = FrameType::try_from(buf.get_u8())?;
        let channel = buf.get_u16();

        if size < Self::MIN_SIZE {
            return Err(ProtocolError::Frame(FrameError::InvalidFormat(
                format!("Frame size {} < minimum {}", size, Self::MIN_SIZE)
            )));
        }
        if doff < 2 {
            return Err(ProtocolError::Frame(FrameError::InvalidFormat(
                format!("Data offset {} < minimum 2", doff)
            )));
        }

        Ok(Self { size, doff, frame_type, channel })
    }
}

// ============================================================================
// Frame Body
// ============================================================================

/// Content of an AMQP frame after the header.
/// The payload content of an AMQP frame.
/// 
/// The body type depends on the frame type from the header:
/// - `Amqp` frames contain performatives (command) or message data
/// - `Sasl`/`Tls` frames contain raw bytes for security negotiation
#[derive(Debug, Clone, PartialEq)]
pub enum FrameBody {
    /// AMQP performative with optional message payload.
    /// 
    /// The `fields` contain the performative parameters as a described type.
    /// The `payload` contains message data for transfer performatives.
    ProtocolHeader {
        /// Protocol identifier (always 0 for AMQP 1.0).
        protocol_id: u8,
        /// Major version number (1).
        major: u8,
        /// Minor version number (0).
        minor: u8,
        /// Revision number (0).
        revision: u8,
    },
    /// AMQP performative with optional message payload.
    /// 
    /// The `fields` contain the performative parameters as a described type.
    /// The `payload` contains message data for transfer performatives.
    Performative {
        /// Name of the performative (for debugging/inspection).
        name: String,
        /// The described type containing the performative fields.
        fields: DescribedType,
        /// Optional payload following the performative (only relevant for `transfer` frames).
        payload: Bytes,
    },
    /// Raw payload for SASL/TLS frames.
    Raw(Bytes),
}

// ============================================================================
// Frame
// ============================================================================

/// A complete AMQP frame with header and body.
/// 
/// Frames are the fundamental unit of AMQP communication. This struct provides
/// encoding to bytes and decoding from bytes according to the AMQP 1.0 spec.
#[derive(Debug, Clone, PartialEq)]
pub struct Frame {
    /// Frame header (size, type, channel).
    pub header: FrameHeader,
    /// Frame payload (performative or raw data).
    pub body: FrameBody,
}

impl Frame {
    /// Creates a new frame with the specified type, channel, and body.
    /// 
    /// The size field is calculated during encoding.
    /// 
    /// # Arguments
    /// * `frame_type` - Type discriminator (AMQP, SASL, TLS).
    /// * `channel` - Channel identifier for routing (0 for connection level).
    /// * `body` - Frame payload.
    pub fn new(frame_type: FrameType, channel: u16, body: FrameBody) -> Self {
        Self {
            header: FrameHeader {
                size: 0,
                doff: 2,
                frame_type,
                channel,
            },
            body,
        }
    }

    /// Creates a protocol header frame for connection initiation.
    /// 
    /// This is the first frame sent on a new TCP connection (before AMQP frames).
    /// The protocol header is `AMQP` followed by version bytes.
    /// 
    /// # Arguments
    /// * `major` - Major protocol version (typically 1).
    /// * `minor` - Minor protocol version (typically 0).
    /// * `revision` - Protocol revision (typically 0).
    pub fn protocol_header(major: u8, minor: u8, revision: u8) -> Self {
        Self {
            header: FrameHeader {
                size: 8,
                doff: 2,
                frame_type: FrameType::Amqp,
                channel: 0,
            },
            body: FrameBody::ProtocolHeader { protocol_id: 0, major, minor, revision },
        }
    }

    /// Encodes the frame into a byte buffer with trailing frame-end marker.
    /// 
    /// Calculates the size field automatically and appends the required `0x00`
    /// frame-end byte.
    /// 
    /// # Arguments
    /// * `buf` - Destination buffer. Will be extended with frame data.
    pub fn encode(&self, buf: &mut BytesMut) {
        let start = buf.len();

        // Reserve space for header (we'll fill after encoding body)
        buf.put_bytes(0, 8);

        // Encode body
        match &self.body {
            FrameBody::ProtocolHeader { protocol_id, major, minor, revision } => {
                buf.put_u8(*protocol_id);
                buf.put_u8(*major);
                buf.put_u8(*minor);
                buf.put_u8(*revision);
            }
            FrameBody::Performative { fields, payload, .. } => {
                encode_described_type(buf, fields);
                buf.put_slice(payload);
            }
            FrameBody::Raw(data) => {
                buf.put_slice(data);
            }
        }

        // Compute total frame size (header + body)
        let frame_size = (buf.len() - start) as u32;
        // Write the header back into the reserved space
        let mut header_buf = &mut buf[start..start + 8];
        header_buf.put_u32(frame_size);
        header_buf.put_u8(self.header.doff);
        header_buf.put_u8(self.header.frame_type as u8);
        header_buf.put_u16(self.header.channel);

        // Append the mandatory frame‑end byte
        buf.put_u8(0x00);
    }

    /// Attempts to decode a single frame from the buffer.
    /// 
    /// Returns `Ok(None)` if the buffer contains an incomplete frame (more data
    /// needed). Returns an error for malformed frames.
    /// 
    /// # Arguments
    /// * `buf` - Source buffer containing frame data.
    /// 
    /// # Returns
    /// * `Ok(Some(Frame))` - Successfully decoded frame (consumed from buffer).
    /// * `Ok(None)` - Incomplete frame, need more data.
    /// * `Err` - Malformed frame (protocol violation).
    /// 
    /// # Validation
    /// - Checks frame size against 16MB limit
    /// - Validates frame-end marker is 0x00
    /// - Parses performative descriptor for AMQP frames
    pub fn decode(buf: &mut BytesMut) -> Result<Option<Self>> {
        if buf.len() < 8 {
            return Ok(None);
        }

        // Peek size (big‑endian)
        let size = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        // Reject unreasonable sizes (16 MiB limit)
        const MAX_FRAME_SIZE: u32 = 16 * 1024 * 1024;
        if size > MAX_FRAME_SIZE {
            return Err(ProtocolError::FrameTooLarge { size: size as usize, max: MAX_FRAME_SIZE as usize });
        }

        // Need frame size + 1 (for frame‑end byte)
        if buf.len() < size as usize + 1 {
            return Ok(None);
        }

        // Verify frame‑end byte
        let end_pos = size as usize;
        if buf[end_pos] != 0x00 {
            return Err(ProtocolError::Frame(FrameError::InvalidFormat(
                format!("Frame end byte mismatch: expected 0x00, got 0x{:02X}", buf[end_pos])
            )));
        }

        // Extract frame data (header + body) without the end byte
        let mut frame_data = buf.split_to(size as usize + 1);
        frame_data.truncate(end_pos); // drop the end byte

        // Decode header
        let header = FrameHeader::decode(&mut frame_data)?;

        // Decode body according to frame type
        let body = match header.frame_type {
            FrameType::Amqp if header.doff == 2 && frame_data.is_empty() => {
                // Special case: the protocol header is an empty AMQP frame.
                // However, in our encoding we never produce this; the protocol header
                // is encoded as FrameBody::ProtocolHeader, which has a 4‑byte payload.
                // For completeness, we support decoding the legacy header format.
                // We'll treat it as a protocol header if the first 4 bytes are valid.
                if frame_data.len() == 4 {
                    let protocol_id = frame_data[0];
                    let major = frame_data[1];
                    let minor = frame_data[2];
                    let revision = frame_data[3];
                    FrameBody::ProtocolHeader { protocol_id, major, minor, revision }
                } else {
                    return Err(ProtocolError::Frame(FrameError::InvalidFormat(
                        "Invalid protocol header format".into()
                    )));
                }
            }
            FrameType::Amqp => {
                // Decode a described type (the performative)
                let (descriptor, value) = decode_described_type(&mut frame_data)?;
                
                // Determine performative name from descriptor using full registry
                let name = match &descriptor {
                    Descriptor::Ulong(code) => String(performative_name(code.0).to_string()),
                    Descriptor::Symbol(sym) => String(sym.0.clone()),
                };
                let payload = frame_data.freeze(); // any remaining data becomes the payload
                FrameBody::Performative {
                    name,
                    fields: DescribedType { descriptor, value: Box::new(value) },
                    payload,
                }

            }
            _ => {
                // For SASL/TLS, treat the rest as raw bytes.
                FrameBody::Raw(frame_data.freeze())
            }
        };

        Ok(Some(Frame { header, body }))
    }
}

// ============================================================================
// AMQP Value Encoding / Decoding
// ============================================================================

/// Encodes an AMQP value into the buffer using its format code.
/// 
/// Automatically selects the most compact encoding based on value ranges
/// (e.g., uses `UINT0` for 0, `UINT_SMALL` for values 1-255).
/// 
/// # Arguments
/// * `buf` - Destination buffer.
/// * `value` - The AMQP value to encode.
pub fn encode_amqp_value(buf: &mut BytesMut, value: &AmqpValue) {
    match value {
        AmqpValue::Null => {
            buf.put_u8(format::NULL);
        }
        AmqpValue::Bool(b) => {
            if b.0 {
                buf.put_u8(format::BOOLEAN_TRUE);
            } else {
                buf.put_u8(format::BOOLEAN_FALSE);
            }
        }
        AmqpValue::Ubyte(b) => {
            buf.put_u8(format::UBYTE);
            buf.put_u8(b.0);
        }
        AmqpValue::Ushort(s) => {
            buf.put_u8(format::USHORT);
            buf.put_u16(s.0);
        }
        AmqpValue::Uint(u) => {
            if u.0 == 0 {
                buf.put_u8(format::UINT0);
            } else if u.0 <= 255 {
                buf.put_u8(format::UINT_SMALL);
                buf.put_u8(u.0 as u8);
            } else {
                buf.put_u8(format::UINT);
                buf.put_u32(u.0);
            }
        }
        AmqpValue::Ulong(u) => {
            if u.0 == 0 {
                buf.put_u8(format::ULONG0);
            } else if u.0 <= 255 {
                buf.put_u8(format::ULONG_SMALL);
                buf.put_u8(u.0 as u8);
            } else {
                buf.put_u8(format::ULONG);
                buf.put_u64(u.0);
            }
        }
        AmqpValue::Byte(b) => {
            buf.put_u8(format::BYTE);
            buf.put_i8(b.0);
        }
        AmqpValue::Short(s) => {
            buf.put_u8(format::SHORT);
            buf.put_i16(s.0);
        }
        AmqpValue::Int(i) => {
            if i.0 >= -128 && i.0 <= 127 {
                buf.put_u8(format::INT_SMALL);
                buf.put_i8(i.0 as i8);
            } else {
                buf.put_u8(format::INT);
                buf.put_i32(i.0);
            }
        }
        AmqpValue::Long(l) => {
            if l.0 >= -128 && l.0 <= 127 {
                buf.put_u8(format::LONG_SMALL);
                buf.put_i8(l.0 as i8);
            } else {
                buf.put_u8(format::LONG);
                buf.put_i64(l.0);
            }
        }
        AmqpValue::Float(f) => {
            buf.put_u8(format::FLOAT);
            buf.put_f32(f.0);
        }
        AmqpValue::Double(d) => {
            buf.put_u8(format::DOUBLE);
            buf.put_f64(d.0);
        }
        AmqpValue::Char(c) => {
            buf.put_u8(format::CHAR);
            buf.put_u32(c.0 as u32);
        }
        AmqpValue::Timestamp(t) => {
            buf.put_u8(format::TIMESTAMP);
            buf.put_i64(t.0);
        }
        AmqpValue::Uuid(u) => {
            buf.put_u8(format::UUID);
            buf.put_slice(u.0.as_bytes());
        }
        AmqpValue::Binary(b) => {
            let bytes = &b.0;
            if bytes.len() <= 255 {
                buf.put_u8(format::BINARY8);
                buf.put_u8(bytes.len() as u8);
            } else {
                buf.put_u8(format::BINARY32);
                buf.put_u32(bytes.len() as u32);
            }
            buf.put_slice(bytes);
        }
        AmqpValue::String(s) => {
            let bytes = s.0.as_bytes();
            if bytes.len() <= 255 {
                buf.put_u8(format::STRING8);
                buf.put_u8(bytes.len() as u8);
            } else {
                buf.put_u8(format::STRING32);
                buf.put_u32(bytes.len() as u32);
            }
            buf.put_slice(bytes);
        }
        AmqpValue::Symbol(s) => {
            let bytes = s.0.as_bytes();
            if bytes.len() <= 255 {
                buf.put_u8(format::SYMBOL8);
                buf.put_u8(bytes.len() as u8);
            } else {
                buf.put_u8(format::SYMBOL32);
                buf.put_u32(bytes.len() as u32);
            }
            buf.put_slice(bytes);
        }
        AmqpValue::List(l) => encode_list(buf, l),
        AmqpValue::Map(m) => encode_map(buf, m),
        AmqpValue::Array(a) => encode_array(buf, a),
        AmqpValue::VarUint(v) => {
            // VarUint is encoded as a described type or as uint depending on context
            // For frames, we encode as standard uint with optimization
            encode_amqp_value(buf, &AmqpValue::Uint(Uint(v.0 as u32)));
        }
        AmqpValue::VarInt(v) => {
            // VarInt is encoded as standard int with optimization
            encode_amqp_value(buf, &AmqpValue::Int(Int(v.0 as i32)));
        }
        AmqpValue::Described(desc) => encode_described_type(buf, desc),
    }
}

/// Encodes an AMQP list (ordered collection of mixed types).
/// 
/// Uses compact `list8` encoding for small lists, `list32` for larger ones.
fn encode_list(buf: &mut BytesMut, list: &List) {
    if list.0.is_empty() {
        buf.put_u8(format::LIST0);
        return;
    }

    // Pre-calculate element sizes
    let mut element_buf = BytesMut::new();
    for item in &list.0 {
        encode_amqp_value(&mut element_buf, item);
    }

    let elements = element_buf.len();
    if elements <= 255 {
        buf.put_u8(format::LIST8);
        buf.put_u8((elements + 1) as u8); // +1 for the count byte
        buf.put_u8(list.0.len() as u8);
    } else {
        buf.put_u8(format::LIST32);
        buf.put_u32((elements + 4) as u32); // +4 for the count field
        buf.put_u32(list.0.len() as u32);
    }
    buf.put_slice(&element_buf);
}

/// Encodes an AMQP map (key-value pairs with unique keys).
/// 
/// Maps are encoded as alternating key-value pairs. The count field stores
/// the total number of elements (pairs * 2).
fn encode_map(buf: &mut BytesMut, map: &Map) {
    // Map encoding is like a list of alternating keys and values.
    if map.0.is_empty() {
        // Encode empty map as empty list (LIST0)
        buf.put_u8(format::LIST0);
        return;
    }

    let mut element_buf = BytesMut::new();
    for (k, v) in &map.0 {
        encode_amqp_value(&mut element_buf, k);
        encode_amqp_value(&mut element_buf, v);
    }

    let elements = element_buf.len();
    let count = (map.0.len() * 2) as u32; // total elements

    if elements <= 255 {
        buf.put_u8(format::MAP8);
        buf.put_u8((elements + 1) as u8); // +1 for count byte
        buf.put_u8(count as u8);
    } else {
        buf.put_u8(format::MAP32);
        buf.put_u32((elements + 4) as u32); // +4 for count field
        buf.put_u32(count);
    }
    buf.put_slice(&element_buf);
}

/// Encodes an AMQP array (homogeneous collection).
/// 
/// Arrays encode more efficiently than lists because elements share a single
/// type descriptor. Only the values are encoded for subsequent elements.
fn encode_array(buf: &mut BytesMut, array: &Array) {
    if array.elements.is_empty() {
        // Empty array: encode as LIST0 or use array format with zero count
        buf.put_u8(format::ARRAY8);
        buf.put_u8(1); // size = 1 (just the count byte)
        buf.put_u8(0); // count = 0
        buf.put_u8(array.element_type);
        return;
    }

    // Encode all elements using the uniform type
    let mut element_buf = BytesMut::new();
    for item in &array.elements {
        // For arrays, we don't write the type code for each element (uniform type)
        encode_array_element(&mut element_buf, item, array.element_type);
    }

    let elements_size = element_buf.len();
    let count = array.elements.len() as u32;

    if elements_size <= 254 { // Leave room for type byte
        buf.put_u8(format::ARRAY8);
        buf.put_u8((elements_size + 1) as u8); // +1 for count byte
        buf.put_u8(count as u8);
        buf.put_u8(array.element_type);
    } else {
        buf.put_u8(format::ARRAY32);
        buf.put_u32((elements_size + 4) as u32); // +4 for count field
        buf.put_u32(count);
        buf.put_u8(array.element_type);
    }
    buf.put_slice(&element_buf);
}

/// Encodes a single array element without type code (uniform encoding).
/// 
/// For primitive types, omits the format code since it's specified once
/// in the array header. For complex types, falls back to full encoding.
fn encode_array_element(buf: &mut BytesMut, value: &AmqpValue, element_type: u8) {
    // For uniform arrays, we encode only the value bytes, not the type code
    match value {
        AmqpValue::Null => {
            // Null in array is just absence of value? Or specific encoding?
            // AMQP spec: null values in arrays are encoded as the type code with no data
        }
        AmqpValue::Bool(b) => buf.put_u8(if b.0 { 1 } else { 0 }),
        AmqpValue::Ubyte(b) => buf.put_u8(b.0),
        AmqpValue::Ushort(s) => buf.put_u16(s.0),
        AmqpValue::Uint(u) => {
            match element_type {
                format::UINT0 => {}
                format::UINT_SMALL => buf.put_u8(u.0 as u8),
                _ => buf.put_u32(u.0),
            }
        }
        AmqpValue::Ulong(u) => {
            match element_type {
                format::ULONG0 => {}
                format::ULONG_SMALL => buf.put_u8(u.0 as u8),
                _ => buf.put_u64(u.0),
            }
        }
        AmqpValue::Byte(b) => buf.put_i8(b.0),
        AmqpValue::Short(s) => buf.put_i16(s.0),
        AmqpValue::Int(i) => {
            match element_type {
                format::INT_SMALL => buf.put_i8(i.0 as i8),
                _ => buf.put_i32(i.0),
            }
        }
        AmqpValue::Long(l) => {
            match element_type {
                format::LONG_SMALL => buf.put_i8(l.0 as i8),
                _ => buf.put_i64(l.0),
            }
        }
        AmqpValue::Float(f) => buf.put_f32(f.0),
        AmqpValue::Double(d) => buf.put_f64(d.0),
        AmqpValue::Char(c) => buf.put_u32(c.0 as u32),
        AmqpValue::Timestamp(t) => buf.put_i64(t.0),
        AmqpValue::Uuid(u) => buf.put_slice(u.0.as_bytes()),
        AmqpValue::Binary(b) => {
            buf.put_u32(b.0.len() as u32);
            buf.put_slice(&b.0);
        }
        AmqpValue::String(s) => {
            let bytes = s.0.as_bytes();
            buf.put_u32(bytes.len() as u32);
            buf.put_slice(bytes);
        }
        AmqpValue::Symbol(s) => {
            let bytes = s.0.as_bytes();
            buf.put_u32(bytes.len() as u32);
            buf.put_slice(bytes);
        }
        _ => {
            // For complex types in arrays, fall back to standard encoding
            // This shouldn't happen for primitive arrays
            encode_amqp_value(buf, value);
        }
    }
}

/// Encodes a described type (descriptor + value) into the buffer.
/// 
/// Described types consist of a descriptor (ulong or symbol) identifying the type,
/// followed by the value. Used for performatives and message sections.
/// Format: 0x00 + descriptor-format + descriptor-value + value-format + value-data
pub fn encode_described_type(buf: &mut BytesMut, described: &DescribedType) {
    let start = buf.len();
    
    buf.put_u8(format::DESCRIBED); // 0x00
    
    match &described.descriptor {
        Descriptor::Ulong(code) => {
            encode_amqp_value(buf, &AmqpValue::Ulong(*code));
        }
        Descriptor::Symbol(sym) => {
            encode_amqp_value(buf, &AmqpValue::Symbol(sym.clone()));
        }
    }
    
    encode_amqp_value(buf, &described.value);
    
    // Debug logging
    if cfg!(debug_assertions) {
        let encoded = &buf[start..];
        eprintln!("[ENCODE] described_type: {} bytes: {:02x?}", 
                  encoded.len(), &encoded[..encoded.len().min(24)]);
    }
}


// ============================================================================
// AMQP Value Decoding
// ============================================================================

/// Decodes an AMQP value from the buffer based on the format code.
/// 
/// Consumes bytes from the buffer as needed to parse the complete value.
/// Returns `Incomplete` if the buffer doesn't contain enough data.
/// 
/// # Arguments
/// * `buf` - Source buffer containing encoded value.
pub fn decode_amqp_value(buf: &mut BytesMut) -> Result<AmqpValue> {
    if buf.is_empty() {
        return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
    }

    let format_code = buf[0];
    buf.advance(1);

    match format_code {
        format::NULL => Ok(AmqpValue::Null),

        format::BOOLEAN_TRUE => Ok(AmqpValue::Bool(Boolean(true))),
        format::BOOLEAN_FALSE => Ok(AmqpValue::Bool(Boolean(false))),
        format::BOOLEAN => {
            if buf.is_empty() {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            let b = buf.get_u8() != 0;
            Ok(AmqpValue::Bool(Boolean(b)))
        }

        format::UBYTE => {
            if buf.len() < 1 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            Ok(AmqpValue::Ubyte(Ubyte(buf.get_u8())))
        }

        format::USHORT => {
            if buf.len() < 2 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 2 }));
            }
            Ok(AmqpValue::Ushort(Ushort(buf.get_u16())))
        }

        format::UINT0 => Ok(AmqpValue::Uint(Uint(0))),
        format::UINT_SMALL => {
            if buf.len() < 1 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            Ok(AmqpValue::Uint(Uint(buf.get_u8() as u32)))
        }
        format::UINT => {
            if buf.len() < 4 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 4 }));
            }
            Ok(AmqpValue::Uint(Uint(buf.get_u32())))
        }

        format::ULONG0 => Ok(AmqpValue::Ulong(Ulong(0))),
        format::ULONG_SMALL => {
            if buf.len() < 1 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            Ok(AmqpValue::Ulong(Ulong(buf.get_u8() as u64)))
        }
        format::ULONG => {
            if buf.len() < 8 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 8 }));
            }
            Ok(AmqpValue::Ulong(Ulong(buf.get_u64())))
        }

        format::BYTE => {
            if buf.len() < 1 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            Ok(AmqpValue::Byte(Byte(buf.get_i8())))
        }
        format::SHORT => {
            if buf.len() < 2 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 2 }));
            }
            Ok(AmqpValue::Short(Short(buf.get_i16())))
        }
        format::INT_SMALL => {
            if buf.len() < 1 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            Ok(AmqpValue::Int(Int(buf.get_i8() as i32)))
        }
        format::INT => {
            if buf.len() < 4 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 4 }));
            }
            Ok(AmqpValue::Int(Int(buf.get_i32())))
        }
        format::LONG_SMALL => {
            if buf.len() < 1 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            Ok(AmqpValue::Long(Long(buf.get_i8() as i64)))
        }
        format::LONG => {
            if buf.len() < 8 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 8 }));
            }
            Ok(AmqpValue::Long(Long(buf.get_i64())))
        }

        format::FLOAT => {
            if buf.len() < 4 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 4 }));
            }
            Ok(AmqpValue::Float(Float(buf.get_f32())))
        }
        format::DOUBLE => {
            if buf.len() < 8 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 8 }));
            }
            Ok(AmqpValue::Double(Double(buf.get_f64())))
        }

        format::CHAR => {
            if buf.len() < 4 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 4 }));
            }
            let c = char::from_u32(buf.get_u32()).ok_or_else(|| {
                ProtocolError::Frame(FrameError::InvalidFormat("Invalid Unicode codepoint".into()))
            })?;
            Ok(AmqpValue::Char(Char(c)))
        }

        format::TIMESTAMP => {
            if buf.len() < 8 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 8 }));
            }
            Ok(AmqpValue::Timestamp(Timestamp(buf.get_i64())))
        }

        format::UUID => {
            if buf.len() < 16 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 16 }));
            }
            let mut bytes = [0u8; 16];
            buf.copy_to_slice(&mut bytes);
            let uuid = uuid::Uuid::from_bytes(bytes);
            Ok(AmqpValue::Uuid(Uuid(uuid)))
        }

        format::BINARY8 => {
            if buf.is_empty() {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            let len = buf.get_u8() as usize;
            if buf.len() < len {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: len - buf.len() }));
            }
            let data = buf.split_to(len).freeze();
            Ok(AmqpValue::Binary(Binary(data)))
        }
        format::BINARY32 => {
            if buf.len() < 4 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 4 }));
            }
            let len = buf.get_u32() as usize;
            if buf.len() < len {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: len - buf.len() }));
            }
            let data = buf.split_to(len).freeze();
            Ok(AmqpValue::Binary(Binary(data)))
        }

        format::STRING8 => {
            if buf.is_empty() {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            let len = buf.get_u8() as usize;
            if buf.len() < len {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: len - buf.len() }));
            }
            let data = buf.split_to(len);
            let s = std::string::String::from_utf8(data.to_vec())
                .map_err(|e| ProtocolError::Frame(FrameError::InvalidFormat(format!("Invalid UTF-8: {}", e))))?;
            Ok(AmqpValue::String(String(s)))
        }
        format::STRING32 => {
            if buf.len() < 4 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 4 }));
            }
            let len = buf.get_u32() as usize;
            if buf.len() < len {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: len - buf.len() }));
            }
            let data = buf.split_to(len);
            let s = std::string::String::from_utf8(data.to_vec())
                .map_err(|e| ProtocolError::Frame(FrameError::InvalidFormat(format!("Invalid UTF-8: {}", e))))?;
            Ok(AmqpValue::String(String(s)))
        }

        format::SYMBOL8 => {
            if buf.is_empty() {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            let len = buf.get_u8() as usize;
            if buf.len() < len {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: len - buf.len() }));
            }
            let data = buf.split_to(len);
            let s = std::string::String::from_utf8(data.to_vec())
                .map_err(|e| ProtocolError::Frame(FrameError::InvalidFormat(format!("Invalid symbol UTF-8: {}", e))))?;
            Ok(AmqpValue::Symbol(Symbol(s)))
        }
        format::SYMBOL32 => {
            if buf.len() < 4 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 4 }));
            }
            let len = buf.get_u32() as usize;
            if buf.len() < len {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: len - buf.len() }));
            }
            let data = buf.split_to(len);
            let s = std::string::String::from_utf8(data.to_vec())
                .map_err(|e| ProtocolError::Frame(FrameError::InvalidFormat(format!("Invalid symbol UTF-8: {}", e))))?;
            Ok(AmqpValue::Symbol(Symbol(s)))
        }

        format::LIST0 => Ok(AmqpValue::List(List(vec![]))),
        format::LIST8 => {
            if buf.len() < 1 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            let size = buf.get_u8() as usize;
            if buf.len() < size.saturating_sub(1) {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: size - buf.len() }));
            }
            let count = buf.get_u8() as usize;
            let mut elements = Vec::with_capacity(count);
            for _ in 0..count {
                elements.push(decode_amqp_value(buf)?);
            }
            Ok(AmqpValue::List(List(elements)))
        }
        format::LIST32 => {
            if buf.len() < 4 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 4 }));
            }
            let size = buf.get_u32() as usize;
            if buf.len() < size.saturating_sub(4) {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: size - buf.len() }));
            }
            let count = buf.get_u32() as usize;
            let mut elements = Vec::with_capacity(count);
            for _ in 0..count {
                elements.push(decode_amqp_value(buf)?);
            }
            Ok(AmqpValue::List(List(elements)))
        }

        format::MAP8 => {
            if buf.len() < 1 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            let size = buf.get_u8() as usize;
            if buf.len() < size.saturating_sub(1) {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: size - buf.len() }));
            }
            let count = buf.get_u8() as usize;
            if count % 2 != 0 {
                return Err(ProtocolError::Frame(FrameError::InvalidFormat("Map has odd number of elements".into())));
            }
            let mut map = BTreeMap::new();
            for _ in 0..(count / 2) {
                let key = decode_amqp_value(buf)?;
                let value = decode_amqp_value(buf)?;
                map.insert(key, value);
            }
            Ok(AmqpValue::Map(Map(map)))
        }
        format::MAP32 => {
            if buf.len() < 4 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 4 }));
            }
            let size = buf.get_u32() as usize;
            if buf.len() < size.saturating_sub(4) {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: size - buf.len() }));
            }
            let count = buf.get_u32() as usize;
            if count % 2 != 0 {
                return Err(ProtocolError::Frame(FrameError::InvalidFormat("Map has odd number of elements".into())));
            }
            let mut map = BTreeMap::new();
            for _ in 0..(count / 2) {
                let key = decode_amqp_value(buf)?;
                let value = decode_amqp_value(buf)?;
                map.insert(key, value);
            }
            Ok(AmqpValue::Map(Map(map)))
        }

        format::ARRAY8 => decode_array(buf, false),
        format::ARRAY32 => decode_array(buf, true),

        format::DESCRIBED => { // changed from 0x00
            // Described type: first decode the descriptor, then the value.
            let descriptor = decode_descriptor(buf)?;
            let value = decode_amqp_value(buf)?;
            Ok(AmqpValue::Described(DescribedType { descriptor, value: Box::new(value) }))
        }

        _ => Err(ProtocolError::Frame(FrameError::InvalidFormat(
            format!("Unknown format code: 0x{:02X}", format_code)
        ))),
    }
}

/// Decodes an AMQP array from the buffer.
/// 
/// Arrays encode elements of uniform type efficiently by specifying the type
/// once in the header.
fn decode_array(buf: &mut BytesMut, is_32bit: bool) -> Result<AmqpValue> {
    let (_size, count, element_type) = if is_32bit {
        if buf.len() < 4 {
            return Err(ProtocolError::Frame(FrameError::Incomplete { need: 4 }));
        }
        let size = buf.get_u32() as usize;
        if buf.len() < size {
            return Err(ProtocolError::Frame(FrameError::Incomplete { need: size - buf.len() }));
        }
        let count = buf.get_u32() as usize;
        let element_type = buf.get_u8();
        (size, count, element_type)
    } else {
        if buf.len() < 1 {
            return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
        }
        let size = buf.get_u8() as usize;
        if buf.len() < size {
            return Err(ProtocolError::Frame(FrameError::Incomplete { need: size - buf.len() }));
        }
        let count = buf.get_u8() as usize;
        let element_type = buf.get_u8();
        (size, count, element_type)
    };

    let mut elements = Vec::with_capacity(count);
    for _ in 0..count {
        elements.push(decode_array_element(buf, element_type)?);
    }

    Ok(AmqpValue::Array(Array {
        element_type,
        elements,
    }))
}

/// Decodes a single element from a uniform array.
/// 
/// Unlike regular decoding, array elements don't include format codes
/// (except for variable-width types).
fn decode_array_element(buf: &mut BytesMut, element_type: u8) -> Result<AmqpValue> {
    match element_type {
        format::NULL => Ok(AmqpValue::Null),
        format::BOOLEAN | format::BOOLEAN_TRUE | format::BOOLEAN_FALSE => {
            if buf.is_empty() {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            Ok(AmqpValue::Bool(Boolean(buf.get_u8() != 0)))
        }
        format::UBYTE => {
            if buf.is_empty() {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            Ok(AmqpValue::Ubyte(Ubyte(buf.get_u8())))
        }
        format::USHORT => {
            if buf.len() < 2 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 2 }));
            }
            Ok(AmqpValue::Ushort(Ushort(buf.get_u16())))
        }
        format::UINT0 => Ok(AmqpValue::Uint(Uint(0))),
        format::UINT_SMALL => {
            if buf.is_empty() {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            Ok(AmqpValue::Uint(Uint(buf.get_u8() as u32)))
        }
        format::UINT => {
            if buf.len() < 4 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 4 }));
            }
            Ok(AmqpValue::Uint(Uint(buf.get_u32())))
        }
        format::ULONG0 => Ok(AmqpValue::Ulong(Ulong(0))),
        format::ULONG_SMALL => {
            if buf.is_empty() {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            Ok(AmqpValue::Ulong(Ulong(buf.get_u8() as u64)))
        }
        format::ULONG => {
            if buf.len() < 8 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 8 }));
            }
            Ok(AmqpValue::Ulong(Ulong(buf.get_u64())))
        }
        format::BYTE => {
            if buf.is_empty() {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            Ok(AmqpValue::Byte(Byte(buf.get_i8())))
        }
        format::SHORT => {
            if buf.len() < 2 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 2 }));
            }
            Ok(AmqpValue::Short(Short(buf.get_i16())))
        }
        format::INT_SMALL => {
            if buf.is_empty() {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            Ok(AmqpValue::Int(Int(buf.get_i8() as i32)))
        }
        format::INT => {
            if buf.len() < 4 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 4 }));
            }
            Ok(AmqpValue::Int(Int(buf.get_i32())))
        }
        format::LONG_SMALL => {
            if buf.is_empty() {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            Ok(AmqpValue::Long(Long(buf.get_i8() as i64)))
        }
        format::LONG => {
            if buf.len() < 8 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 8 }));
            }
            Ok(AmqpValue::Long(Long(buf.get_i64())))
        }
        format::FLOAT => {
            if buf.len() < 4 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 4 }));
            }
            Ok(AmqpValue::Float(Float(buf.get_f32())))
        }
        format::DOUBLE => {
            if buf.len() < 8 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 8 }));
            }
            Ok(AmqpValue::Double(Double(buf.get_f64())))
        }
        format::CHAR => {
            if buf.len() < 4 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 4 }));
            }
            let c = char::from_u32(buf.get_u32()).ok_or_else(|| {
                ProtocolError::Frame(FrameError::InvalidFormat("Invalid Unicode codepoint in array".into()))
            })?;
            Ok(AmqpValue::Char(Char(c)))
        }
        format::TIMESTAMP => {
            if buf.len() < 8 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 8 }));
            }
            Ok(AmqpValue::Timestamp(Timestamp(buf.get_i64())))
        }
        format::UUID => {
            if buf.len() < 16 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 16 }));
            }
            let mut bytes = [0u8; 16];
            buf.copy_to_slice(&mut bytes);
            Ok(AmqpValue::Uuid(uuid::Uuid::from_bytes(bytes).into()))
        }
        format::BINARY8 => {
            if buf.is_empty() {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            let len = buf.get_u8() as usize;
            if buf.len() < len {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: len - buf.len() }));
            }
            let data = buf.split_to(len).freeze();
            Ok(AmqpValue::Binary(Binary(data)))
        }
        format::BINARY32 => {
            if buf.len() < 4 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 4 }));
            }
            let len = buf.get_u32() as usize;
            if buf.len() < len {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: len - buf.len() }));
            }
            let data = buf.split_to(len).freeze();
            Ok(AmqpValue::Binary(Binary(data)))
        }
        format::STRING8 => {
            if buf.is_empty() {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            let len = buf.get_u8() as usize;
            if buf.len() < len {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: len - buf.len() }));
            }
            let data = buf.split_to(len);
            let s = std::string::String::from_utf8(data.to_vec())
                .map_err(|e| ProtocolError::Frame(FrameError::InvalidFormat(format!("Invalid UTF-8 in array: {}", e))))?;
            Ok(AmqpValue::String(String(s)))
        }
        format::STRING32 => {
            if buf.len() < 4 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 4 }));
            }
            let len = buf.get_u32() as usize;
            if buf.len() < len {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: len - buf.len() }));
            }
            let data = buf.split_to(len);
            let s = std::string::String::from_utf8(data.to_vec())
                .map_err(|e| ProtocolError::Frame(FrameError::InvalidFormat(format!("Invalid UTF-8 in array: {}", e))))?;
            Ok(AmqpValue::String(String(s)))
        }
        format::SYMBOL8 => {
            if buf.is_empty() {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 1 }));
            }
            let len = buf.get_u8() as usize;
            if buf.len() < len {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: len - buf.len() }));
            }
            let data = buf.split_to(len);
            let s = std::string::String::from_utf8(data.to_vec())
                .map_err(|e| ProtocolError::Frame(FrameError::InvalidFormat(format!("Invalid symbol UTF-8 in array: {}", e))))?;
            Ok(AmqpValue::Symbol(Symbol(s)))
        }
        format::SYMBOL32 => {
            if buf.len() < 4 {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: 4 }));
            }
            let len = buf.get_u32() as usize;
            if buf.len() < len {
                return Err(ProtocolError::Frame(FrameError::Incomplete { need: len - buf.len() }));
            }
            let data = buf.split_to(len);
            let s = std::string::String::from_utf8(data.to_vec())
                .map_err(|e| ProtocolError::Frame(FrameError::InvalidFormat(format!("Invalid symbol UTF-8 in array: {}", e))))?;
            Ok(AmqpValue::Symbol(Symbol(s)))
        }
        _ => Err(ProtocolError::Frame(FrameError::InvalidFormat(
            format!("Unsupported array element type: 0x{:02X}", element_type)
        ))),
    }
}

/// Decodes a descriptor (the value after a 0x00 format code) from the buffer.
fn decode_descriptor(buf: &mut BytesMut) -> Result<Descriptor> {
    // The descriptor is itself an AMQP value (must be either ulong or symbol).
    let desc_value = decode_amqp_value(buf)?;
    match desc_value {
        AmqpValue::Ulong(code) => Ok(Descriptor::Ulong(code)),
        // Accept Uint and promote to Ulong (for compatibility with minor encoding bugs)
        AmqpValue::Uint(code) => Ok(Descriptor::Ulong(Ulong(code.0 as u64))),
        AmqpValue::Symbol(sym) => Ok(Descriptor::Symbol(sym)),
        _ => Err(ProtocolError::Frame(FrameError::InvalidFormat(
            "Descriptor must be ulong or symbol".into()
        ))),
    }
}

/// Decodes a described type (0x00 + descriptor + value) from the buffer.
/// 
/// # Arguments
/// * `buf` - Source buffer containing the described type (starting with 0x00).
/// 
/// # Returns
/// * `(Descriptor, AmqpValue)` - The decoded descriptor and associated value.
/// 
/// # Errors
/// Returns `InvalidFormat` if the buffer doesn't start with 0x00 or if the
/// descriptor is not a ulong or symbol.
pub fn decode_described_type(buf: &mut BytesMut) -> Result<(Descriptor, AmqpValue)> {
    if buf.is_empty() || buf[0] != format::DESCRIBED {
        return Err(ProtocolError::Frame(FrameError::InvalidFormat(
            "Expected described type marker 0x00".into()
        )));
    }
    buf.advance(1);
    
    // Debug: peek at next byte before decoding descriptor
    if cfg!(debug_assertions) && !buf.is_empty() {
        eprintln!("[DECODE] described_type: next byte=0x{:02x}", buf[0]);
    }
    
    let descriptor = decode_descriptor(buf)?;
    let value = decode_amqp_value(buf)?;
    
    Ok((descriptor, value))
}

