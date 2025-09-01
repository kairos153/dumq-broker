use dumq_mqtt::{
    client::{Client, ClientConfig},
    protocol::{QoS, ConnectOptions, PublishOptions},
    types::Message,
};
use log::{info, error};
use tokio::time::{sleep, Duration};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize logging
    env_logger::init();

    info!("Starting MQTT test client");

    // Create client configuration
    let config = ClientConfig::new("127.0.0.1:1883");
    let mut client = Client::new(config);

    // Connect to broker
    let connect_options = ConnectOptions::new("test_client")
        .clean_session(true);

    client = client.connect(connect_options).await?;
    info!("Connected to broker");

    // Subscribe to test topic
    client.subscribe("test/topic", QoS::AtLeastOnce).await?;
    info!("Subscribed to test/topic");

    // Set message handler
    let message_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let message_count_clone = message_count.clone();
    
    client = client.set_message_handler(move |message: Message| {
        info!("Received message: topic={}, payload={:?}", 
              message.topic, String::from_utf8_lossy(&message.payload));
        message_count_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });

    // Spawn listener in background
    let client_handle = tokio::spawn(async move {
        if let Err(e) = client.listen().await {
            error!("Client error: {}", e);
        }
    });

    // Wait a bit for subscription to be processed
    sleep(Duration::from_millis(100)).await;

    // Publish a test message
    let payload = "Hello from test client!";
    let publish_options = PublishOptions {
        topic: "test/topic".to_string(),
        payload: payload.as_bytes().to_vec(),
        qos: QoS::AtLeastOnce,
        retain: false,
        dup: false,
        packet_id: None,
    };

    // Note: In a real implementation, you would publish through the client
    // For now, we'll just log that we would publish
    info!("Would publish message: {}", payload);

    // Keep the client running for a while to receive messages
    sleep(Duration::from_secs(10)).await;

    info!("Test completed. Received {} messages", message_count.load(std::sync::atomic::Ordering::SeqCst));

    Ok(())
}
