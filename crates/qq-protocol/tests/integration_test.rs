//! Integration tests for the entire protocol layer.

use qq_protocol::*;
use qq_types::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use bytes::BytesMut;

#[tokio::test]
async fn test_frame_codec_pipeline() {
    // Create a mock memory transport
    let (mut client, mut server) = tokio::io::duplex(64 * 1024);

    // Spawn client task
    tokio::spawn(async move {
        let mut codec = framed(client);
        let frame = Frame::protocol_header(1, 0, 0);
        codec.send(frame).await.unwrap();
    });

    // Server reads
    let mut codec = framed(server);
    let frame = codec.next().await.unwrap().unwrap();
    
    assert!(matches!(frame.body, FrameBody::ProtocolHeader { major: 1, .. }));
}

#[test]
fn test_sasl_plain_integration() {
    let plain = sasl::SaslPlain::new("user", "pass");
    let response = plain.authenticate().unwrap();
    
    // Verify format: \0user\0pass
    assert!(response.starts_with(b"\0user\0"));
    assert!(response.ends_with(b"pass"));
}

#[test]
fn test_varint_over_wire() {
    let values = [0i64, -1, 1, i64::MIN, i64::MAX];
    
    for val in values {
        let varint = primitives::VarInt(val);
        let encoded = varint.encode();
        
        // Simulate wire transfer
        let mut wire = BytesMut::new();
        wire.extend_from_slice(&encoded);
        
        let (decoded, read) = primitives::VarInt::decode(&wire).unwrap();
        assert_eq!(decoded.0, val);
        assert_eq!(read, encoded.len());
    }
}
