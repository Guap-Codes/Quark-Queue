//! Integration tests for the full broker

use qq_broker::{Broker, BrokerConfig};
use tokio;
use std::sync::Arc;

#[tokio::test]
async fn test_broker_startup() {
    let mut config = BrokerConfig::default_config();
    config.server.amqp_port = 0; // Use random port
    config.management.port = 0;
    
    let broker = Broker::new(config).await.unwrap();
    let handle = broker.clone();
    
    tokio::spawn(async move {
        handle.run().await.unwrap();
    });
    
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    
    // Test management API
    let stats = broker.stats().await;
    assert_eq!(stats.state, qq_broker::BrokerState::Running);
    assert!(stats.exchanges >= 4); // Default exchanges
    
    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_create_queue_and_exchange() {
    let broker = create_test_broker().await;
    
    // Create queue
    broker.create_queue(
        "test-queue".to_string(),
        false, // durable
        false, // exclusive
        false, // auto_delete
        None,  // arguments
    ).await.unwrap();
    
    assert!(broker.queues().contains_key("test-queue"));
    
    // Create exchange
    broker.create_exchange(
        "test-exchange".to_string(),
        qq_broker::exchange::ExchangeType::Direct,
        false, // durable
        false, // auto_delete
        None,  // arguments
    ).await.unwrap();
    
    assert!(broker.exchanges().contains_key("test-exchange"));
    
    // Bind queue to exchange
    broker.bind_queue(
        "test-exchange",
        "test-queue",
        "test-routing-key".to_string(),
        None,
    ).await.unwrap();
}

async fn create_test_broker() -> Arc<Broker> {
    let mut config = BrokerConfig::default_config();
    config.server.amqp_port = 0;
    config.management.port = 0;
    config.cluster.enabled = false;
    
    Broker::new(config).await.unwrap()
}
