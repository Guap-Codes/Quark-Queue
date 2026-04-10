//! AMQP 1.0 primitive type system with newtype wrappers for type safety.
//!
//! AMQP defines a specific set of primitive types with precise ranges and
//! semantics. This module provides zero‑cost newtype wrappers that enforce
//! these constraints at compile time while allowing ergonomic conversions to
//! and from Rust’s native types.
//!
//! Each primitive type is represented by a tuple struct wrapping the
//! corresponding Rust type (e.g., `Ubyte(pub u8)`). The wrappers implement
//! common traits (`Debug`, `Clone`, `Copy`, `PartialEq`, `Eq`, `PartialOrd`,
//! `Ord`, `Hash`, `Serialize`, `Deserialize`) where appropriate, and provide
//! `From` conversions to/from the inner Rust type.
//!
//! The `AmqpValue` enum represents any AMQP value and is used extensively in
//! higher‑level structures (messages, described types, etc.).
//!
//! # Integer Types
//!
//! | AMQP Type | Rust Wrapper | Range                         |
//! |-----------|--------------|-------------------------------|
//! | `ubyte`   | `Ubyte`      | 0..=255                       |
//! | `ushort`  | `Ushort`     | 0..=65535                     |
//! | `uint`    | `Uint`       | 0..=4_294_967_295             |
//! | `ulong`   | `Ulong`      | 0..=18_446_744_073_709_551_615|
//! | `byte`    | `Byte`       | -128..=127                    |
//! | `short`   | `Short`      | -32_768..=32_767              |
//! | `int`     | `Int`        | -2_147_483_648..=2_147_483_647|
//! | `long`    | `Long`       | -9_223_372_036_854_775_808..=9_223_372_036_854_775_807|
//!
//! # Floating Point Types
//!
//! * `float`  – IEEE 754‑2008 binary32 (wrapped as `Float`)
//! * `double` – IEEE 754‑2008 binary64 (wrapped as `Double`)
//!
//! # Other Types
//!
//! * `boolean`   – `Boolean(pub bool)`
//! * `char`      – `Char(pub char)` (UTF‑32BE code point)
//! * `timestamp` – `Timestamp(pub i64)` milliseconds since Unix epoch
//! * `uuid`      – `Uuid(pub uuid::Uuid)` 128‑bit UUID
//! * `binary`    – `Binary(pub Bytes)` variable‑length byte array
//! * `string`    – `String(pub std::string::String)` UTF‑8 string
//! * `symbol`    – `Symbol(pub std::string::String)` ASCII symbolic name
//! * `list`      – `List(pub Vec<AmqpValue>)` ordered list
//! * `map`       – `Map(pub BTreeMap<AmqpValue, AmqpValue>)` key‑value map
//! * `varuint`   – `VarUint(pub u64)` variable‑width unsigned integer
//! * `varint`    – `VarInt(pub i64)` variable‑width signed integer

use std::convert::TryFrom;
use std::{fmt, cell::Cell};
use std::ops::{Deref, DerefMut};
use bytes::{Bytes, BytesMut};
use serde::{Serialize, Deserialize};
use serde::ser::{SerializeSeq, SerializeMap, Serializer};

use std::cmp::Ordering;

use crate::{Result, TypeError};
use crate::described_types::DescribedType;


thread_local! {
    static SERIALIZE_DEPTH: Cell<usize> = Cell::new(0);
}
const MAX_SERIALIZE_DEPTH: usize = 32;


/// AMQP `ubyte` - unsigned 8-bit integer (0..=255)
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct Ubyte(pub u8);

/// AMQP `ushort` - unsigned 16-bit integer (0..=65535)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct Ushort(pub u16);

/// AMQP `uint` - unsigned 32-bit integer (0..=4294967295)
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct Uint(pub u32);

/// AMQP `ulong` - unsigned 64-bit integer (0..=18446744073709551615)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct Ulong(pub u64);

/// AMQP `byte` - signed 8-bit integer (-128..=127)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct Byte(pub i8);

/// AMQP `short` - signed 16-bit integer (-32768..=32767)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct Short(pub i16);

/// AMQP `int` - signed 32-bit integer (-2147483648..=2147483647)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct Int(pub i32);

/// AMQP `long` - signed 64-bit integer (-9223372036854775808..=9223372036854775807)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct Long(pub i64);

/// AMQP `boolean` - true or false
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Boolean(pub bool);

/// AMQP `float` - IEEE 754-2008 binary32
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[repr(transparent)]
pub struct Float(pub f32);

/// AMQP `double` - IEEE 754-2008 binary64
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[repr(transparent)]
pub struct Double(pub f64);

/// AMQP `char` - UTF-32BE codepoint
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct Char(pub char);

/// AMQP `timestamp` - milliseconds since Unix epoch
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Timestamp(pub i64);

/// AMQP `uuid` - 128-bit UUID
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Uuid(pub uuid::Uuid);

/// AMQP `binary` - variable-length byte array
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Binary(pub Bytes);

/// AMQP `string` - UTF-8 encoded string
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct String(pub std::string::String);

/// AMQP `symbol` - ASCII-encoded symbolic name (e.g., for descriptors)
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Symbol(pub std::string::String);

/// AMQP `list` - ordered collection of values
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct List(pub Vec<AmqpValue>);

/// AMQP `map` - key-value collection with unique keys
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Map(pub std::collections::BTreeMap<AmqpValue, AmqpValue>);

/// AMQP `array` – a uniform‑type array.
///
/// An array is a list of values that all have the same AMQP type.
/// The type is indicated by the `element_type` field (a format code from the AMQP spec).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Array {
    /// Format code of the element type (e.g., `format::UBYTE`, `format::INT`).
    pub element_type: u8,
    /// The elements of the array.
    pub elements: Vec<AmqpValue>,
}

/// Variable-width unsigned integer (0-2^64-1, encoded in 1-9 bytes)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct VarUint(pub u64);

/// Variable-width signed integer (-2^63..2^63-1, encoded in 1-9 bytes)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct VarInt(pub i64);

/// AMQP value – any AMQP primitive or compound type.
///
/// This is the root enum for all AMQP values. It can represent `Null`,
/// booleans, integers, floats, timestamps, UUIDs, binary data, strings,
/// symbols, lists, maps, and variable‑width integers.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub enum AmqpValue {
    /// Null value
    Null,
    /// Boolean
    Bool(Boolean),
    /// Unsigned byte
    Ubyte(Ubyte),
    /// Unsigned short
    Ushort(Ushort),
    /// Unsigned int
    Uint(Uint),
    /// Unsigned long
    Ulong(Ulong),
    /// Signed byte
    Byte(Byte),
    /// Signed short
    Short(Short),
    /// Signed int
    Int(Int),
    /// Signed long
    Long(Long),
    /// Float
    Float(Float),
    /// Double
    Double(Double),
    /// Char
    Char(Char),
    /// Timestamp
    Timestamp(Timestamp),
    /// UUID
    Uuid(Uuid),
    /// Binary data
    Binary(Binary),
    /// UTF-8 string
    String(String),
    /// Symbol
    Symbol(Symbol),
    /// List
    List(List),
    /// Map
    Map(Map),
    /// Variable-width unsigned int
    VarUint(VarUint),
    /// Variable-width signed int
    VarInt(VarInt),
    /// Array (uniform type)
    Array(Array),
    /// Described type (descriptor + value)
    Described(DescribedType),
}

impl Uuid {
    /// Generate a new random UUID (version 4)
    pub fn new_v4() -> Self {
        Self(uuid::Uuid::new_v4())
    }
    
    /// Get the UUID as a string
    /// Returns the UUID as an AMQP `String`.
    pub fn to_string(&self) -> String {
       String(self.0.to_string())
    }
}

impl fmt::Display for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Display for String {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Display for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl Ord for AmqpValue {
    /// Compares two AMQP values according to the AMQP ordering rules:
    /// values of different types are ordered by their discriminant (see
    /// [`AmqpValue::discriminant`]), and values of the same type are compared
    /// in a type‑specific manner.
    fn cmp(&self, other: &Self) -> Ordering {
        // Order by variant discriminant first
        let self_disc = self.discriminant();
        let other_disc = other.discriminant();
        
        if self_disc != other_disc {
            return self_disc.cmp(&other_disc);
        }
        
        // Same variant, compare inner values
        match (self, other) {
            (AmqpValue::Null, AmqpValue::Null) => Ordering::Equal,
            (AmqpValue::Bool(a), AmqpValue::Bool(b)) => a.cmp(b),
            (AmqpValue::Ubyte(a), AmqpValue::Ubyte(b)) => a.cmp(b),
            (AmqpValue::Ushort(a), AmqpValue::Ushort(b)) => a.cmp(b),
            (AmqpValue::Uint(a), AmqpValue::Uint(b)) => a.cmp(b),
            (AmqpValue::Ulong(a), AmqpValue::Ulong(b)) => a.cmp(b),
            (AmqpValue::Byte(a), AmqpValue::Byte(b)) => a.cmp(b),
            (AmqpValue::Short(a), AmqpValue::Short(b)) => a.cmp(b),
            (AmqpValue::Int(a), AmqpValue::Int(b)) => a.cmp(b),
            (AmqpValue::Long(a), AmqpValue::Long(b)) => a.cmp(b),
            (AmqpValue::Float(a), AmqpValue::Float(b)) => a.0.to_bits().cmp(&b.0.to_bits()),
            (AmqpValue::Double(a), AmqpValue::Double(b)) => a.0.to_bits().cmp(&b.0.to_bits()),
            (AmqpValue::Char(a), AmqpValue::Char(b)) => a.cmp(b),
            (AmqpValue::Timestamp(a), AmqpValue::Timestamp(b)) => a.cmp(b),
            (AmqpValue::Uuid(a), AmqpValue::Uuid(b)) => a.cmp(b),
            (AmqpValue::Binary(a), AmqpValue::Binary(b)) => a.len().cmp(&b.len()).then_with(|| a.as_ref().cmp(b.as_ref())),
            (AmqpValue::String(a), AmqpValue::String(b)) => a.cmp(b),
            (AmqpValue::Symbol(a), AmqpValue::Symbol(b)) => a.cmp(b),
            (AmqpValue::List(a), AmqpValue::List(b)) => a.len().cmp(&b.len()),
            (AmqpValue::Map(a), AmqpValue::Map(b)) => a.len().cmp(&b.len()),
            (AmqpValue::Array(a), AmqpValue::Array(b)) => {
                a.element_type.cmp(&b.element_type).then_with(|| a.elements.cmp(&b.elements))
            },
            (AmqpValue::Described(a), AmqpValue::Described(b)) => {
                a.descriptor.cmp(&b.descriptor).then_with(|| a.value.cmp(&b.value))
            },
            (AmqpValue::VarUint(a), AmqpValue::VarUint(b)) => a.cmp(b),
            (AmqpValue::VarInt(a), AmqpValue::VarInt(b)) => a.cmp(b),
            _ => Ordering::Equal,
        }
    }
}

impl From<uuid::Uuid> for Uuid {
    fn from(v: uuid::Uuid) -> Self {
        Self(v)
    }
}

impl Eq for AmqpValue {}

impl PartialOrd for AmqpValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

// ──────────────────────────────────────────────────────────────────────
// Deref implementations for ergonomic access
// ──────────────────────────────────────────────────────────────────────

impl Deref for Binary {
    type Target = Bytes;
    fn deref(&self) -> &Self::Target { &self.0 }
}

impl Deref for String {
    type Target = std::string::String;
    fn deref(&self) -> &Self::Target { &self.0 }
}

impl Deref for Symbol {
    type Target = std::string::String;
    fn deref(&self) -> &Self::Target { &self.0 }
}

impl Deref for List {
    type Target = Vec<AmqpValue>;
    fn deref(&self) -> &Self::Target { &self.0 }
}

impl Deref for Map {
    type Target = std::collections::BTreeMap<AmqpValue, AmqpValue>;
    fn deref(&self) -> &Self::Target { &self.0 }
}


// Map implementations
// Conversions from compound types to AmqpValue
impl From<Map> for AmqpValue {
    fn from(map: Map) -> Self {
        AmqpValue::Map(map)
    }
}

impl From<List> for AmqpValue {
    fn from(list: List) -> Self {
        AmqpValue::List(list)
    }
}

impl From<Binary> for AmqpValue {
    fn from(binary: Binary) -> Self {
        AmqpValue::Binary(binary)
    }
}

impl From<String> for AmqpValue {
    fn from(string: String) -> Self {
        AmqpValue::String(string)
    }
}

impl From<Symbol> for AmqpValue {
    fn from(symbol: Symbol) -> Self {
        AmqpValue::Symbol(symbol)
    }
}

impl From<Bytes> for Binary {
    fn from(bytes: Bytes) -> Self {
        Binary(bytes)
    }
}

impl From<&[u8]> for Binary {
    fn from(data: &[u8]) -> Self {
        Binary(Bytes::copy_from_slice(data))
    }
}

// ──────────────────────────────────────────────────────────────────────
// Conversions: Rust ↔ AMQP primitives
// ──────────────────────────────────────────────────────────────────────

macro_rules! impl_from_rust {
    ($amqp:ty, $rust:ty) => {
        impl From<$rust> for $amqp {
            fn from(v: $rust) -> Self { Self(v) }
        }
        impl From<$amqp> for $rust {
            fn from(v: $amqp) -> Self { v.0 }
        }
    };
}

impl_from_rust!(Ubyte, u8);
impl_from_rust!(Ushort, u16);
impl_from_rust!(Uint, u32);
impl_from_rust!(Ulong, u64);
impl_from_rust!(Byte, i8);
impl_from_rust!(Short, i16);
impl_from_rust!(Int, i32);
impl_from_rust!(Long, i64);
impl_from_rust!(Boolean, bool);
impl_from_rust!(Float, f32);
impl_from_rust!(Double, f64);
impl_from_rust!(Char, char);

// Timestamp conversions with bounds checking
impl TryFrom<i64> for Timestamp {
    type Error = TypeError;
    fn try_from(v: i64) -> Result<Self> {
        // AMQP timestamps are milliseconds; reasonable bounds
        if v < 0 || v > 8_000_000_000_000_000_i64 { // Before year 2260
            Err(TypeError::InvalidTimestamp)
        } else {
            Ok(Timestamp(v))
        }
    }
}

impl From<Timestamp> for chrono::DateTime<chrono::Utc> {
    fn from(ts: Timestamp) -> Self {
        chrono::DateTime::from_timestamp_millis(ts.0).unwrap_or(chrono::Utc::now())
    }
}

impl From<chrono::DateTime<chrono::Utc>> for Timestamp {
    fn from(dt: chrono::DateTime<chrono::Utc>) -> Self {
        Timestamp(dt.timestamp_millis())
    }
}

// String conversions with validation
impl TryFrom<&str> for Symbol {
    type Error = TypeError;
    fn try_from(s: &str) -> Result<Self> {
        if s.is_ascii() {
            Ok(Symbol(s.to_string()))
        } else {
            Err(TypeError::MessageValidation("Symbol must be ASCII"))
        }
    }
}

// ──────────────────────────────────────────────────────────────────────
// Varint encoding/decoding helpers
// ──────────────────────────────────────────────────────────────────────

impl VarUint {
    /// Maximum number of bytes required to encode a `VarUint` (9).
    pub const MAX_ENCODED_SIZE: usize = 9;

    /// Encodes this `VarUint` to a byte vector using the AMQP variable‑width
    /// encoding (big‑endian, 7 bits per byte, continuation bit 0x80).
    pub fn encode(&self) -> Vec<u8> {
        let mut v = self.0;
        let mut buf = Vec::with_capacity(9);
        loop {
            let b = (v & 0x7F) as u8;
            v >>= 7;
            if v == 0 {
                buf.push(b);
                break;
            } else {
                buf.push(b | 0x80);
            }
        }
        buf
    }

    /// Decodes a `VarUint` from a byte slice, returning the value and the
    /// number of bytes consumed.
    ///
    /// # Errors
    /// Returns `TypeError::InvalidVarint` if the encoding is invalid
    /// (overflow, too many bytes, or incomplete input).
    pub fn decode(data: &[u8]) -> Result<(Self, usize)> {
        let mut result: u64 = 0;
        let mut shift = 0;
        let mut read = 0;

        for &byte in data {
            read += 1;
            if shift == 63 && byte > 0x7F {
                return Err(TypeError::InvalidVarint("VarUint overflow"));
            }
            result |= ((byte & 0x7F) as u64) << shift;
            if (byte & 0x80) == 0 {
                return Ok((VarUint(result), read));
            }
            shift += 7;
            if shift > 63 {
                return Err(TypeError::InvalidVarint("VarUint too long"));
            }
        }
        Err(TypeError::InvalidVarint("Incomplete VarUint"))
    }
}

impl VarInt {
    /// Encodes this `VarInt` to a byte vector using ZigZag encoding followed
    /// by the variable‑width unsigned encoding.
    pub fn encode(&self) -> Vec<u8> {
        let zigzag = ((self.0 << 1) ^ (self.0 >> 63)) as u64;
        VarUint(zigzag).encode()
    }

    /// Decodes a `VarInt` from a byte slice, returning the value and the
    /// number of bytes consumed.
    ///
    /// # Errors
    /// Propagates errors from `VarUint::decode`.
    pub fn decode(data: &[u8]) -> Result<(Self, usize)> {
        let (zigzag, read) = VarUint::decode(data)?;
        let v = zigzag.0;
        let signed = ((v >> 1) as i64) ^ (-((v & 1) as i64));
        Ok((VarInt(signed), read))
    }
}

// ──────────────────────────────────────────────────────────────────────
// Helper constructors
// ──────────────────────────────────────────────────────────────────────

impl AmqpValue {
    /// Creates an AMQP string value from a type that can be converted into a
    /// `std::string::String`.
    pub fn string(s: impl Into<std::string::String>) -> Self {
        AmqpValue::String(String(s.into()))
    }

    /// Creates an AMQP symbol value from a string slice.
    ///
    /// # Errors
    /// Returns `TypeError::MessageValidation` if the input is not valid ASCII.
    pub fn symbol(s: &str) -> Result<Self> {
        Ok(AmqpValue::Symbol(Symbol::try_from(s)?))
    }

    /// Creates an AMQP binary value from a type that can be converted into Bytes`.
    pub fn binary(b: impl Into<Bytes>) -> Self {
        AmqpValue::Binary(Binary(b.into()))
    }

    /// Convenience constructor for building an AMQP map from an iterator of
    /// key‑value pairs.
    ///
    /// # Errors
    /// Never fails, but returns `Result` for potential future validation.
    pub fn map_from<K, V>(iter: impl IntoIterator<Item = (K, V)>) -> Result<Self> 
    where
        K: Into<AmqpValue>,
        V: Into<AmqpValue>,
    {
        let mut map = std::collections::BTreeMap::new();
        for (k, v) in iter {
            map.insert(k.into(), v.into());
        }
        Ok(AmqpValue::Map(Map(map)))
    }

    /// Returns a discriminant value used for ordering.
    fn discriminant(&self) -> u8 {
        match self {
            AmqpValue::Null => 0,
            AmqpValue::Bool(_) => 1,
            AmqpValue::Ubyte(_) => 2,
            AmqpValue::Ushort(_) => 3,
            AmqpValue::Uint(_) => 4,
            AmqpValue::Ulong(_) => 5,
            AmqpValue::Byte(_) => 6,
            AmqpValue::Short(_) => 7,
            AmqpValue::Int(_) => 8,
            AmqpValue::Long(_) => 9,
            AmqpValue::Float(_) => 10,
            AmqpValue::Double(_) => 11,
            AmqpValue::Char(_) => 12,
            AmqpValue::Timestamp(_) => 13,
            AmqpValue::Uuid(_) => 14,
            AmqpValue::Binary(_) => 15,
            AmqpValue::String(_) => 16,
            AmqpValue::Symbol(_) => 17,
            AmqpValue::List(_) => 18,
            AmqpValue::Map(_) => 19,
            AmqpValue::VarUint(_) => 20,
            AmqpValue::VarInt(_) => 21,
            AmqpValue::Array(_) => 22,
            AmqpValue::Described(_) => 23,
        }
    }
}

// Conversions from Rust types to AmqpValue
macro_rules! impl_into_amqp {
    ($rust:ty, $variant:ident) => {
        impl From<$rust> for AmqpValue {
            fn from(v: $rust) -> Self {
                AmqpValue::$variant(v.into())
            }
        }
    };
}

impl_into_amqp!(bool, Bool);
impl_into_amqp!(u8, Ubyte);
impl_into_amqp!(u16, Ushort);
impl_into_amqp!(u32, Uint);
impl_into_amqp!(u64, Ulong);
impl_into_amqp!(i8, Byte);
impl_into_amqp!(i16, Short);
impl_into_amqp!(i32, Int);
impl_into_amqp!(i64, Long);
impl_into_amqp!(f32, Float);
impl_into_amqp!(f64, Double);
impl_into_amqp!(char, Char);
impl_into_amqp!(uuid::Uuid, Uuid);


// Manual Serialize impl
impl Serialize for AmqpValue {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        SERIALIZE_DEPTH.with(|depth| {
            let current = depth.get();
            if current > MAX_SERIALIZE_DEPTH {
                return serializer.serialize_str("<max depth exceeded>");
            }
            depth.set(current + 1);
            
            let result = match self {
                AmqpValue::Null => serializer.serialize_none(),
                AmqpValue::Bool(b) => serializer.serialize_bool(b.0),
                AmqpValue::Ubyte(b) => serializer.serialize_u8(b.0),
                AmqpValue::Ushort(s) => serializer.serialize_u16(s.0),
                AmqpValue::Uint(u) => serializer.serialize_u32(u.0),
                AmqpValue::Ulong(u) => serializer.serialize_u64(u.0),
                AmqpValue::Byte(b) => serializer.serialize_i8(b.0),
                AmqpValue::Short(s) => serializer.serialize_i16(s.0),
                AmqpValue::Int(i) => serializer.serialize_i32(i.0),
                AmqpValue::Long(l) => serializer.serialize_i64(l.0),
                AmqpValue::Float(f) => serializer.serialize_f32(f.0),
                AmqpValue::Double(d) => serializer.serialize_f64(d.0),
                AmqpValue::Char(c) => serializer.serialize_char(c.0),
                AmqpValue::Timestamp(t) => serializer.serialize_i64(t.0),
                AmqpValue::Uuid(u) => u.0.serialize(serializer),
                AmqpValue::Binary(b) => serializer.serialize_bytes(&b.0),
                AmqpValue::String(s) => serializer.serialize_str(&s.0),
                AmqpValue::Symbol(s) => serializer.serialize_str(&s.0),
                
                AmqpValue::List(l) => {
                    let mut seq = serializer.serialize_seq(Some(l.0.len()))?;
                    for item in &l.0 {
                        seq.serialize_element(item)?;
                    }
                    seq.end()
                }
                AmqpValue::Map(m) => {
                    let mut map = serializer.serialize_map(Some(m.0.len()))?;
                    for (k, v) in &m.0 {
                        map.serialize_entry(k, v)?;
                    }
                    map.end()
                }
                AmqpValue::Array(a) => {
                    let mut seq = serializer.serialize_seq(Some(a.elements.len()))?;
                    for item in &a.elements {
                        seq.serialize_element(item)?;
                    }
                    seq.end()
                }
                
                AmqpValue::VarUint(v) => serializer.serialize_u64(v.0),
                AmqpValue::VarInt(v) => serializer.serialize_i64(v.0),
                AmqpValue::Described(d) => d.serialize(serializer),
            };
            
            depth.set(current); // restore depth
            result
        })
    }
}
