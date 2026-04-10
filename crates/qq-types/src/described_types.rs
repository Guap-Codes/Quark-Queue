//! AMQP 1.0 described types – the mechanism for extending the type system.
//!
//! A *described type* is a composite of a **descriptor** (either a numeric code or
//! a symbolic name) and a **value** (any AMQP value). This pattern is used throughout
//! AMQP for message sections, delivery annotations, and custom extension types.
//!
//! The descriptor identifies the semantics of the value, allowing the receiver to
//! interpret it correctly. For example, a message properties section is a described
//! type with descriptor `0x73` and a list value containing the property fields.
//!
//! This module provides the core [`Descriptor`] and [`DescribedType`] structs,
//! along with a helper module [`sections`] that contains factory functions for
//! all standard AMQP message sections.

use crate::{primitives::*, Result, TypeError};
use serde::{Serialize, Deserialize};

/// A descriptor identifies the type of a described value.
///
/// In AMQP 1.0, a descriptor can be either a numeric code (a 64‑bit unsigned integer)
/// or a symbolic name (an ASCII string). The numeric codes are defined in the
/// specification for standard sections (e.g., `0x73` for properties), while symbolic
/// descriptors are used for vendor‑specific extensions.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Descriptor {
    /// Numeric descriptor, typically a fixed code from the AMQP specification.
    Ulong(Ulong),
    /// Symbolic descriptor, an ASCII string (e.g., `"amqp:properties:list"`).
    Symbol(Symbol),
}

impl From<u64> for Descriptor {
    /// Creates a numeric descriptor from a raw `u64`.
    fn from(v: u64) -> Self { Descriptor::Ulong(Ulong(v)) }
}

impl TryFrom<&str> for Descriptor {
    type Error = TypeError;

    /// Creates a symbolic descriptor from a string slice.
    ///
    /// The string must be valid ASCII; otherwise a [`TypeError`] is returned.
    fn try_from(s: &str) -> Result<Self> {
        Ok(Descriptor::Symbol(Symbol::try_from(s)?))
    }
}

/// A described type: a value accompanied by a descriptor.
///
/// This is the core building block for AMQP type extensions. Any value can be
/// wrapped with a descriptor to give it additional meaning. The descriptor
/// determines how the value should be interpreted.
///
/// # Examples
/// ```
/// use qq_types::{DescribedType, AmqpValue, Uint};
///
/// // Create a properties section with descriptor 0x73 and a list value.
/// let value = AmqpValue::List(vec![/* fields */]);
/// let props = DescribedType::with_code(0x73, value);
///
/// // Check if it matches the expected descriptor.
/// assert!(props.is_code(0x73));
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DescribedType {
    /// The type descriptor
    pub descriptor: Descriptor,
    /// The described value (any AMQP value)
    pub value: Box<AmqpValue>,
}

impl DescribedType {
    /// Creates a new described type from any value that can be converted into a
    /// [`Descriptor`] and any value that can be converted into an [`AmqpValue`].
    ///
    /// # Examples
    /// ```
    /// # use qq_types::{DescribedType, AmqpValue, Symbol, Ulong};
    /// let dt = DescribedType::new(0x73u64, AmqpValue::Null);
    /// let dt = DescribedType::new("amqp:properties:list", AmqpValue::Null);
    /// ```
    pub fn new(descriptor: impl Into<Descriptor>, value: impl Into<AmqpValue>) -> Self {
        Self {
            descriptor: descriptor.into(),
            value: Box::new(value.into()),
        }
    }

    /// Creates a new described type with a numeric descriptor.
    ///
    /// Equivalent to `DescribedType::new(Ulong(code), value)`.
    pub fn with_code(code: u64, value: impl Into<AmqpValue>) -> Self {
        Self::new(Descriptor::Ulong(Ulong(code)), value)
    }

    /// Creates a new described type with a symbolic descriptor.
    ///
    /// The symbol must be valid ASCII; otherwise an error is returned.
    pub fn with_symbol(symbol: &str, value: impl Into<AmqpValue>) -> Result<Self> {
        Ok(Self::new(Descriptor::try_from(symbol)?, value))
    }

    /// Check if this described type matches a numeric descriptor
    /// Returns `true` if the descriptor is a numeric code equal to `code`.
    pub fn is_code(&self, code: u64) -> bool {
        matches!(&self.descriptor, Descriptor::Ulong(Ulong(c)) if *c == code)
    }

    /// Check if this described type matches a symbolic descriptor
    /// Returns `true` if the descriptor is a symbolic name equal to `symbol`.
    pub fn is_symbol(&self, symbol: &str) -> bool {
        matches!(&self.descriptor, Descriptor::Symbol(Symbol(s)) if s == symbol)
    }

    /// Consumes the described type and returns the inner value if the descriptor
    /// matches the expected one. Otherwise, returns an error.
    ///
    /// # Errors
    /// Returns [`TypeError::InvalidDescriptor`] if the descriptor does not match.
    pub fn try_unwrap<D: Into<Descriptor>>(self, expected: D) -> Result<AmqpValue> {
        let expected = expected.into();
        if self.descriptor == expected {
            Ok(*self.value)
        } else {
            Err(TypeError::InvalidDescriptor(self.descriptor))
        }
    }
}

// ──────────────────────────────────────────────────────────────────────
// Common AMQP described type helpers
// ──────────────────────────────────────────────────────────────────────

/// Helper functions to create standard AMQP message sections.
///
/// Each function constructs a [`DescribedType`] with the correct numeric descriptor
/// for the corresponding section. The value must be an AMQP value of the appropriate
/// structure (typically a list or map).
pub mod sections {
    use super::*;

    /// Creates a message header section (descriptor `0x70`).
    pub fn header(value: AmqpValue) -> DescribedType {
        DescribedType::with_code(0x70, value)
    }

    /// Creates a delivery annotations section (descriptor `0x71`).
    pub fn delivery_annotations(value: AmqpValue) -> DescribedType {
        DescribedType::with_code(0x71, value)
    }

    /// Creates a message annotations section (descriptor `0x72`).
    pub fn message_annotations(value: AmqpValue) -> DescribedType {
        DescribedType::with_code(0x72, value)
    }

    /// Creates a message properties section (descriptor `0x73`).
    pub fn properties(value: AmqpValue) -> DescribedType {
        DescribedType::with_code(0x73, value)
    }

    /// Creates an application properties section (descriptor `0x74`).
    pub fn application_properties(value: AmqpValue) -> DescribedType {
        DescribedType::with_code(0x74, value)
    }

    /// Creates a data section (descriptor: 0x75)
    pub fn data(value: AmqpValue) -> DescribedType {
        DescribedType::with_code(0x75, value)
    }

    /// Creates an AMQP sequence section (descriptor `0x76`).
    pub fn amqp_sequence(value: AmqpValue) -> DescribedType {
        DescribedType::with_code(0x76, value)
    }

    /// Creates an AMQP value section (descriptor `0x77`).
    pub fn amqp_value(value: AmqpValue) -> DescribedType {
        DescribedType::with_code(0x77, value)
    }

    /// Creates a footer section (descriptor `0x78`).
    pub fn footer(value: AmqpValue) -> DescribedType {
        DescribedType::with_code(0x78, value)
    }
}

