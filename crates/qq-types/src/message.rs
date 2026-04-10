//! High-level AMQP 1.0 message model.
//!
//! An AMQP message consists of multiple optional sections, each a described type.
//! This module provides a builder pattern for ergonomic message construction.
//!
//! The message structure follows the AMQP 1.0 specification, which defines a
//! sequence of sections: header, delivery annotations, message annotations,
//! properties, application properties, body sections (data, amqp‑sequence,
//! amqp‑value), and footer. This module models that structure with strong types
//! and provides a convenient builder.

use crate::{primitives::*, described_types::*, Result, TypeError};
use serde::{Serialize, Deserialize};


/// An AMQP message section, representing one of the nine possible section types.
///
/// Each section is a described type with a specific descriptor code.
/// Sections appear in a defined order in a message; the order is enforced by
/// the `Message` struct (optional fields in the correct sequence).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Section {
    /// Header section (0x70) - delivery count, priority, durability
    Header(DescribedType),
    /// Delivery annotations (0x71) - infrastructure metadata
    DeliveryAnnotations(DescribedType),
    /// Message annotations (0x72) - application metadata
    MessageAnnotations(DescribedType),
    /// Properties (0x73) - standard message properties
    Properties(DescribedType),
    /// Application properties (0x74) - user-defined key-value pairs
    ApplicationProperties(DescribedType),
    /// Data section (0x75) - opaque binary data
    Data(DescribedType),
    /// AMQP sequence (0x76) - list of values
    AmqpSequence(DescribedType),
    /// AMQP value (0x77) - any AMQP type
    AmqpValue(DescribedType),
    /// Footer (0x78) - trailing annotations
    Footer(DescribedType),
}

impl Section {
    /// Get the descriptor code for this section
    /// Returns the descriptor code for this section.
    pub fn descriptor(&self) -> u64 {
        match self {
            Section::Header(_) => 0x70,
            Section::DeliveryAnnotations(_) => 0x71,
            Section::MessageAnnotations(_) => 0x72,
            Section::Properties(_) => 0x73,
            Section::ApplicationProperties(_) => 0x74,
            Section::Data(_) => 0x75,
            Section::AmqpSequence(_) => 0x76,
            Section::AmqpValue(_) => 0x77,
            Section::Footer(_) => 0x78,
        }
    }
    
    /// Get the underlying described type
    /// Returns a reference to the underlying described type.
    pub fn described_type(&self) -> &DescribedType {
        match self {
            Section::Header(dt) => dt,
            Section::DeliveryAnnotations(dt) => dt,
            Section::MessageAnnotations(dt) => dt,
            Section::Properties(dt) => dt,
            Section::ApplicationProperties(dt) => dt,
            Section::Data(dt) => dt,
            Section::AmqpSequence(dt) => dt,
            Section::AmqpValue(dt) => dt,
            Section::Footer(dt) => dt,
        }
    }
    
    /// Converts the section into its inner described type.
    pub fn into_described(self) -> DescribedType {
        match self {
            Section::Header(dt) => dt,
            Section::DeliveryAnnotations(dt) => dt,
            Section::MessageAnnotations(dt) => dt,
            Section::Properties(dt) => dt,
            Section::ApplicationProperties(dt) => dt,
            Section::Data(dt) => dt,
            Section::AmqpSequence(dt) => dt,
            Section::AmqpValue(dt) => dt,
            Section::Footer(dt) => dt,
        }
    }
    
    /// Check if this is a body section
    /// Returns `true` if this section is a body section (Data, AmqpSequence, or AmqpValue).
    pub fn is_body_section(&self) -> bool {
        matches!(
            self,
            Section::Data(_) | Section::AmqpSequence(_) | Section::AmqpValue(_)
        )
    }
    
    /// Tries to unwrap the section into its inner described type if the descriptor matches `expected`.
    ///
    /// # Errors
    /// Returns [`TypeError::InvalidDescriptor`] if the actual descriptor does not equal the expected one.
    pub fn try_unwrap<T: Into<Descriptor>>(self, expected: T) -> Result<DescribedType> {
        let expected_desc = expected.into();
        let actual_desc = Descriptor::Ulong(Ulong(self.descriptor()));
        
        if actual_desc == expected_desc {
            Ok(self.into_described())
        } else {
            Err(TypeError::InvalidDescriptor(actual_desc))
        }
    }
}

/// A complete AMQP message with all optional sections.
///
/// The message follows the AMQP 1.0 structure: a fixed order of sections,
/// ending with the body (which itself is an enum representing one of the three
/// possible body types). All sections except the body are optional.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Message {
    /// Header section (0x70) - delivery count, priority, durability
    pub header: Option<Section>,
    /// Delivery annotations (0x71) - infrastructure metadata
    pub delivery_annotations: Option<Section>,
    /// Message annotations (0x72) - application metadata
    pub message_annotations: Option<Section>,
    /// Properties (0x73) - standard message properties
    pub properties: Option<Section>,
    /// Application properties (0x74) - user-defined key-value pairs
    pub application_properties: Option<Section>,
    /// Message body (one or more sections)
    pub body: MessageBody,
    /// Footer (0x78) - trailing annotations
    pub footer: Option<Section>,
}


/// The body of an AMQP message, which can be one of three types.
///
/// According to the AMQP 1.0 specification, a message may contain:
/// * One or more `Data` sections (opaque binary)
/// * A single `AmqpSequence` section (a list of values)
/// * A single `AmqpValue` section (any AMQP type)
///
/// These three forms are mutually exclusive.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum MessageBody {
    /// One or more data sections containing opaque binary
    Data(Vec<Binary>),
    /// A single AMQP sequence (list of values)
    AmqpSequence(List),
    /// A single AMQP value (any AMQP type)
    AmqpValue(AmqpValue),
}

/// A builder for constructing a `Message` fluently.
///
/// Start with `Message::builder()`, chain methods to set each section,
/// and finish with `build()` which validates the message.
#[derive(Default, Serialize, Deserialize)]
pub struct MessageBuilder {
    header: Option<Section>,
    delivery_annotations: Option<Section>,
    message_annotations: Option<Section>,
    properties: Option<Section>,
    application_properties: Option<Section>,
    body: Option<MessageBody>,
    footer: Option<Section>,
}

impl Message {
    /// Creates a new empty message (no sections, empty body).
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a new `MessageBuilder` for constructing a message.
    pub fn builder() -> MessageBuilder {
        MessageBuilder::default()
    }

    /// Validates the message structure according to AMQP 1.0 rules.
    ///
    /// Validation checks:
    /// - Body must be present and not empty (AMQP 1.0 requires at least one body section)
    /// - Properties section (if present) must contain a List value
    /// - Footer (if present) must be the last section before the frame end
    ///
    /// # Errors
    /// Returns `TypeError::MessageValidation` if validation fails.
    pub fn validate(&self) -> Result<()> {
        // Body must be present and not empty
        if self.body.is_empty() {
            return Err(TypeError::MessageValidation("Message body cannot be empty"));
        }

        // If properties section exists, ensure it contains a list (required by AMQP 1.0 spec)
        if let Some(ref props) = self.properties {
            let value = props.described_type();
            if !matches!(value.value.as_ref(), AmqpValue::List(_)) {
                return Err(TypeError::MessageValidation(
                    "Properties section must contain a list value"
                ));
            }
        }

        // If application_properties exists, ensure it contains a Map
        if let Some(ref app_props) = self.application_properties {
            let value = app_props.described_type();
            if !matches!(value.value.as_ref(), AmqpValue::Map(_)) {
                return Err(TypeError::MessageValidation(
                    "Application properties section must contain a map value"
                ));
            }
        }

        Ok(())
    }

    /// Validates that the message doesn't contain excessively nested or circular structures.
    /// Returns an error if depth exceeds max_depth.
    pub fn validate_depth(&self, max_depth: usize) -> Result<()> {
        fn check_depth(value: &AmqpValue, current: usize, max: usize) -> Result<()> {
            if current > max {
                return Err(TypeError::MessageValidation("Message exceeds maximum nesting depth"));
            }
            match value {
                AmqpValue::List(l) => {
                    for item in &l.0 {
                        check_depth(item, current + 1, max)?;
                    }
                }
                AmqpValue::Map(m) => {
                    for (k, v) in &m.0 {
                        check_depth(k, current + 1, max)?;
                        check_depth(v, current + 1, max)?;
                    }
                }
                AmqpValue::Described(d) => {
                    check_depth(&d.value, current + 1, max)?;
                }
                // Primitives are safe
                _ => {}
            }
            Ok(())
        }
        
        const MAX_DEPTH: usize = 32;
        let limit = max_depth.min(MAX_DEPTH);
        
        // Check optional sections
        if let Some(h) = &self.header { check_depth(&h.described_type().value, 0, limit)?; }
        if let Some(da) = &self.delivery_annotations { check_depth(&da.described_type().value, 0, limit)?; }
        if let Some(ma) = &self.message_annotations { check_depth(&ma.described_type().value, 0, limit)?; }
        if let Some(p) = &self.properties { check_depth(&p.described_type().value, 0, limit)?; }
        if let Some(ap) = &self.application_properties { check_depth(&ap.described_type().value, 0, limit)?; }
        if let Some(f) = &self.footer { check_depth(&f.described_type().value, 0, limit)?; }
        
        // Check body
        match &self.body {
            MessageBody::Data(_) => {} // Binary data is flat/safe
            MessageBody::AmqpSequence(l) => check_depth(&AmqpValue::List(l.clone()), 0, limit)?,
            MessageBody::AmqpValue(v) => check_depth(v, 0, limit)?,
        }
        
        Ok(())
    }

    /// Get message ID if present in properties.
    ///
    /// In AMQP 1.0, the Properties section (0x73) is a list where:
    /// - Index 0: message-id (optional, can be any AMQP type)
    /// - Index 1: user-id (optional, binary)
    /// - Index 2: to (optional, string)
    /// - ...etc
    ///
    /// Returns `None` if properties section is missing, if the list is empty,
    /// or if the message-id field is Null.
    pub fn message_id(&self) -> Option<&AmqpValue> {
        self.properties.as_ref().and_then(|section| {
            let described = section.described_type();
            match described.value.as_ref() {
                AmqpValue::List(list) => list.get(0),
                _ => None,
            }
        }).filter(|v| !matches!(v, AmqpValue::Null))
    }

    /// Check if message is durable
    /// Returns whether the message is marked as durable.
    ///
    /// The durable flag is the first element of the header list (if present).
    /// If no header is present, the message is assumed not durable.
    pub fn is_durable(&self) -> bool {
        self.header.as_ref()
            .and_then(|h| match &*h.described_type().value {
                AmqpValue::List(list) => list.get(0).and_then(|v| match v {
                    AmqpValue::Bool(Boolean(b)) => Some(*b),
                    _ => None,
                }),
                _ => None,
            })
            .unwrap_or(false)
    }
    
    /// Returns a vector of references to all present sections, in the correct AMQP order.
    ///
    /// The order follows the AMQP 1.0 specification:
    /// header → delivery-annotations → message-annotations → properties → 
    /// application-properties → footer
    ///
    /// Note: Body sections are NOT included in this list (use `body` field directly).
    /// Use `all_sections()` to include body sections expanded from `MessageBody`.
    pub fn sections(&self) -> Vec<&Section> {
        let mut sections = Vec::with_capacity(6);
        
        if let Some(ref h) = self.header {
            sections.push(h);
        }
        if let Some(ref da) = self.delivery_annotations {
            sections.push(da);
        }
        if let Some(ref ma) = self.message_annotations {
            sections.push(ma);
        }
        if let Some(ref p) = self.properties {
            sections.push(p);
        }
        if let Some(ref ap) = self.application_properties {
            sections.push(ap);
        }
        if let Some(ref f) = self.footer {
            sections.push(f);
        }
        
        sections
    }

    /// Returns all sections including body sections expanded from MessageBody.
    ///
    /// This is useful for serialization/transmission where body sections need
    /// to be interleaved with other sections.
    pub fn all_sections(&self) -> Vec<Section> {
        let mut sections = Vec::with_capacity(8);
        
        if let Some(ref h) = self.header {
            sections.push(h.clone());
        }
        if let Some(ref da) = self.delivery_annotations {
            sections.push(da.clone());
        }
        if let Some(ref ma) = self.message_annotations {
            sections.push(ma.clone());
        }
        if let Some(ref p) = self.properties {
            sections.push(p.clone());
        }
        if let Some(ref ap) = self.application_properties {
            sections.push(ap.clone());
        }
        
        // Expand body sections based on MessageBody type
        match &self.body {
            MessageBody::Data(binaries) => {
                for binary in binaries {
                    sections.push(Section::Data(
                        crate::described_types::sections::data(
                            AmqpValue::Binary(binary.clone())
                        )
                    ));
                }
            }
            MessageBody::AmqpSequence(list) => {
                sections.push(Section::AmqpSequence(
                    crate::described_types::sections::amqp_sequence(
                        AmqpValue::List(list.clone())
                    )
                ));
            }
            MessageBody::AmqpValue(value) => {
                sections.push(Section::AmqpValue(
                    crate::described_types::sections::amqp_value(value.clone())
                ));
            }
        }
        
        if let Some(ref f) = self.footer {
            sections.push(f.clone());
        }
        
        sections
    }
}

impl Default for Message {
    fn default() -> Self {
        Self {
            header: None,
            delivery_annotations: None,
            message_annotations: None,
            properties: None,
            application_properties: None,
            body: MessageBody::Data(vec![]),
            footer: None,
        }
    }
}

impl MessageBody {
    /// Check if body is empty
    /// Returns `true` if the body contains no data.
    pub fn is_empty(&self) -> bool {
        match self {
            MessageBody::Data(sections) => sections.is_empty(),
            MessageBody::AmqpSequence(list) => list.is_empty(),
            MessageBody::AmqpValue(_) => false,
        }
    }

    /// If the body is `Data`, returns a slice of the contained `Binary` sections.
    /// Otherwise returns `None`.
    pub fn as_data(&self) -> Option<&[Binary]> {
        match self {
            MessageBody::Data(sections) => Some(sections),
            _ => None,
        }
    }
    
    /// Converts the body into a corresponding `Section` if it can be represented as a single section.
    ///
    /// Returns `Some(Section::Data)` for a single‑data body,
    /// `Some(Section::AmqpSequence)` for a sequence body,
    /// `Some(Section::AmqpValue)` for a value body,
    /// and `None` for a multi‑data body (which would be represented as multiple sections).
    pub fn to_section(&self) -> Option<Section> {
        match self {
            MessageBody::Data(sections) if sections.len() == 1 => {
                Some(Section::Data(sections::data(AmqpValue::Binary(sections[0].clone()))))
            }
            MessageBody::AmqpSequence(list) => {
                Some(Section::AmqpSequence(sections::amqp_sequence(AmqpValue::List(list.clone()))))
            }
            MessageBody::AmqpValue(value) => {
                Some(Section::AmqpValue(sections::amqp_value(value.clone())))
            }
            _ => None,
        }
    }
}

// ──────────────────────────────────────────────────────────────────────
// MessageBuilder implementation
// ──────────────────────────────────────────────────────────────────────

impl MessageBuilder {
    /// Sets the header section using a `MessageHeader`.
    pub fn header(mut self, header: MessageHeader) -> Self {
        self.header = Some(Section::Header(sections::header(header.into())));
        self
    }

    /// Set delivery annotations section.
    pub fn delivery_annotations(mut self, annotations: Map) -> Self {
        self.delivery_annotations = Some(Section::DeliveryAnnotations(
            sections::delivery_annotations(annotations.into())
        ));
        self
    }

    /// Sets the message annotations section.
    pub fn message_annotations(mut self, annotations: Map) -> Self {
        self.message_annotations = Some(Section::MessageAnnotations(
            sections::message_annotations(annotations.into())
        ));
        self
    }

    /// Sets the properties section using a `MessageProperties`.
    pub fn properties(mut self, props: MessageProperties) -> Self {
        self.properties = Some(Section::Properties(sections::properties(props.into())));
        self
    }

    /// Sets the application properties section.
    pub fn application_properties(mut self, props: Map) -> Self {
        self.application_properties = Some(Section::ApplicationProperties(
            sections::application_properties(props.into())
        ));
        self
    }

    /// Sets a single‑data body.
    pub fn data(mut self, data: impl Into<Binary>) -> Self {
        self.body = Some(MessageBody::Data(vec![data.into()]));
        self
    }

    /// Sets a multi‑data body with multiple `Binary` sections.
    pub fn data_sections(mut self, sections: Vec<Binary>) -> Self {
        self.body = Some(MessageBody::Data(sections));
        self
    }

    /// Set AMQP sequence body
    pub fn sequence(mut self, list: List) -> Self {
        self.body = Some(MessageBody::AmqpSequence(list));
        self
    }

    /// Set AMQP value body
    pub fn value(mut self, value: impl Into<AmqpValue>) -> Self {
        self.body = Some(MessageBody::AmqpValue(value.into()));
        self
    }

    /// Sets the footer section.
    pub fn footer(mut self, footer: Map) -> Self {
        self.footer = Some(Section::Footer(sections::footer(footer.into())));
        self
    }

    /// Builds the message, consuming the builder.
    ///
    /// # Errors
    /// Returns `TypeError::MessageValidation` if the body is missing (i.e., never set)
    /// or if validation fails.
    pub fn build(self) -> Result<Message> {
        let msg = Message {
            header: self.header,
            delivery_annotations: self.delivery_annotations,
            message_annotations: self.message_annotations,
            properties: self.properties,
            application_properties: self.application_properties,
            body: self.body.ok_or(TypeError::MessageValidation("Body required"))?,
            footer: self.footer,
        };
        msg.validate()?;
        Ok(msg)
    }
}

// ──────────────────────────────────────────────────────────────────────
// Helper types for message sections
// ──────────────────────────────────────────────────────────────────────

/// Fields of the AMQP message header section.
///
/// The header section (descriptor `0x70`) is a list with the following elements:
/// * durable (boolean)
/// * priority (ubyte)
/// * ttl (uint, optional)
/// * first_acquirer (boolean)
/// * delivery_count (uint)
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MessageHeader {
    /// Whether the message is durable (survives broker restarts).
    pub durable: bool,
    /// Message priority (0‑9, higher = more important).
    pub priority: Ubyte,
    /// Time‑to‑live in milliseconds (optional).
    pub ttl: Option<Uint>,
    /// If true, this message was acquired by the first consumer.
    pub first_acquirer: bool,
    /// Number of delivery attempts.
    pub delivery_count: Uint,
}

impl From<MessageHeader> for AmqpValue {
    fn from(h: MessageHeader) -> Self {
        let mut list = Vec::new();
        list.push(AmqpValue::Bool(Boolean(h.durable)));
        list.push(AmqpValue::Ubyte(h.priority));
        list.push(h.ttl.map(AmqpValue::Uint).unwrap_or(AmqpValue::Null));
        list.push(AmqpValue::Bool(Boolean(h.first_acquirer)));
        list.push(AmqpValue::Uint(h.delivery_count));
        AmqpValue::List(List(list))
    }
}

/// Standard message properties as defined in AMQP 1.0.
///
/// The properties section (descriptor `0x73`) is a list with the following
/// optional fields:
/// * message_id
/// * user_id
/// * reply_to
/// * correlation_id
/// * content_type
/// * content_encoding
/// * absolute_expiry_time
/// * creation_time
/// * group_id
/// * group_sequence
/// * reply_to_group_id
///
/// Each field is optional and defaults to `Null`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MessageProperties {
    /// Application-defined message ID
    pub message_id: Option<AmqpValue>,
    /// User ID for authentication
    pub user_id: Option<Binary>,
    /// routing key (target address)
    pub to: Option<String>,           
    /// Optional subject
    pub subject: Option<String>,       
    /// Address to send replies
    pub reply_to: Option<String>,
    /// Correlation ID for request-response
    pub correlation_id: Option<AmqpValue>,
    /// Content type (e.g., "application/json")
    pub content_type: Option<Symbol>,
    /// Content encoding (e.g., "gzip")
    pub content_encoding: Option<Symbol>,
    /// Absolute expiry time
    pub absolute_expiry_time: Option<Timestamp>,
    /// Creation time
    pub creation_time: Option<Timestamp>,
    /// Group ID for message grouping
    pub group_id: Option<String>,
    /// Group sequence number
    pub group_sequence: Option<Uint>,
    /// Reply-to group ID
    pub reply_to_group_id: Option<String>,
}

impl From<MessageProperties> for AmqpValue {
    fn from(props: MessageProperties) -> Self {
        let mut list = Vec::new();
        list.push(props.message_id.unwrap_or(AmqpValue::Null));
        list.push(props.user_id.map(AmqpValue::Binary).unwrap_or(AmqpValue::Null));
        list.push(props.to.map(|s| AmqpValue::String(s.into())).unwrap_or(AmqpValue::Null));
        list.push(props.subject.map(|s| AmqpValue::String(s.into())).unwrap_or(AmqpValue::Null));
        list.push(props.reply_to.map(|s| AmqpValue::String(s.into())).unwrap_or(AmqpValue::Null));
        list.push(props.correlation_id.unwrap_or(AmqpValue::Null));
        list.push(props.content_type.map(|s| AmqpValue::Symbol(s)).unwrap_or(AmqpValue::Null));
        list.push(props.content_encoding.map(|s| AmqpValue::Symbol(s)).unwrap_or(AmqpValue::Null));
        list.push(props.absolute_expiry_time.map(|t| AmqpValue::Timestamp(t)).unwrap_or(AmqpValue::Null));
        list.push(props.creation_time.map(|t| AmqpValue::Timestamp(t)).unwrap_or(AmqpValue::Null));
        list.push(props.group_id.map(|s| AmqpValue::String(s.into())).unwrap_or(AmqpValue::Null));
        list.push(props.group_sequence.map(|v| AmqpValue::Uint(v)).unwrap_or(AmqpValue::Null));
        list.push(props.reply_to_group_id.map(|s| AmqpValue::String(s.into())).unwrap_or(AmqpValue::Null));
        AmqpValue::List(List(list))
    }
}
