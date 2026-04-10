//! Simple example: connect to broker and publish a message.

use qq_client::{Connection, Session, Result};
use tokio;

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt::init();

    // Connect to broker
    println!("Connecting to broker...");
    let mut conn = Connection::open("example-publisher", "amqp://localhost:5672").await?;

    // Begin session
    println!("Starting session...");
    let mut session = Session::begin(&mut conn).await?;

    // Create sender
    println!("Creating sender...");
    let sender = session.create_sender("orders").await?;

    // Send messages
    for i in 0..10 {
        let payload = format!("Order #{}", i);
        println!("Sending: {}", payload);
        sender.send_str(&payload).await?;
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    }

    // Cleanup
    sender.close().await?;
    session.end().await?;
    conn.close().await?;

    println!("Done!");
    Ok(())
}
