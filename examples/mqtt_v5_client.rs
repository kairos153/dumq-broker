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

    info!("Starting MQTT 5.0 test client");

    // Create client configuration
    let config = ClientConfig::new("127.0.0.1:1883");
    let mut client = Client::new(config);

    // Connect to broker
    let connect_options = ConnectOptions::new("mqtt_v5_test_client")
        .clean_session(true);

    client = client.connect(connect_options).await?;
    info!("Connected to broker");

    // Subscribe to test topics including shared subscription
    client.subscribe("test/topic", QoS::AtLeastOnce).await?;
    info!("Subscribed to test/topic");

    // Subscribe to shared subscription
    client.subscribe("$share/group1/test/shared", QoS::AtLeastOnce).await?;
    info!("Subscribed to shared topic: $share/group1/test/shared");

    // Set message handler
    let message_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let message_count_clone = message_count.clone();
    
    client = client.set_message_handler(move |message: Message| {
        info!("Received message: topic={}, payload={:?}", 
              message.topic, String::from_utf8_lossy(&message.payload));
        message_count_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });

    // Spawn listener in background
    let _client_handle = tokio::spawn(async move {
        if let Err(e) = client.listen().await {
            error!("Client error: {}", e);
        }
    });

    // Wait a bit for subscription to be processed
    sleep(Duration::from_millis(100)).await;

    // Test MQTT 5.0 features via HTTP API
    info!("Testing MQTT 5.0 features via HTTP API...");

    // Test 1: Publish with user properties
    let user_properties = serde_json::json!({
        "topic": "test/mqtt5/features",
        "payload": "Testing MQTT 5.0 User Properties",
        "qos": 1,
        "retain": false,
        "user_properties": [
            {"key": "device_id", "value": "sensor_001"},
            {"key": "timestamp", "value": "2024-01-01T00:00:00Z"},
            {"key": "version", "value": "5.0"}
        ]
    });

    let response = reqwest::Client::new()
        .post("http://localhost:8080/publish")
        .json(&user_properties)
        .send()
        .await?;

    if response.status().is_success() {
        info!("Successfully published message with user properties");
    } else {
        error!("Failed to publish message: {}", response.status());
    }

    // Test 2: Publish with message expiry
    let message_with_expiry = serde_json::json!({
        "topic": "test/mqtt5/expiry",
        "payload": "This message will expire in 60 seconds",
        "qos": 1,
        "retain": false,
        "message_expiry_interval": 60
    });

    let response = reqwest::Client::new()
        .post("http://localhost:8080/publish")
        .json(&message_with_expiry)
        .send()
        .await?;

    if response.status().is_success() {
        info!("Successfully published message with expiry");
    } else {
        error!("Failed to publish message with expiry: {}", response.status());
    }

    // Test 3: Publish with response topic and correlation data
    let response_message = serde_json::json!({
        "topic": "test/mqtt5/response",
        "payload": "Request message with response topic",
        "qos": 1,
        "retain": false,
        "response_topic": "test/mqtt5/response/ack",
        "correlation_data": "req_12345"
    });

    let response = reqwest::Client::new()
        .post("http://localhost:8080/publish")
        .json(&response_message)
        .send()
        .await?;

    if response.status().is_success() {
        info!("Successfully published message with response topic");
    } else {
        error!("Failed to publish message with response topic: {}", response.status());
    }

    // Test 4: Subscribe via HTTP API
    let subscribe_request = serde_json::json!({
        "topic": "test/mqtt5/http_sub",
        "qos": 1,
        "subscription_id": 123,
        "no_local": false,
        "retain_as_published": true,
        "retain_handling": 0,
        "shared_name": "http_group"
    });

    let response = reqwest::Client::new()
        .post("http://localhost:8080/subscribe")
        .json(&subscribe_request)
        .send()
        .await?;

    if response.status().is_success() {
        info!("Successfully subscribed via HTTP API");
    } else {
        error!("Failed to subscribe via HTTP API: {}", response.status());
    }

    // Keep the client running for a while to receive messages
    sleep(Duration::from_secs(10)).await;

    // Check broker statistics
    let stats_response = reqwest::Client::new()
        .get("http://localhost:8080/stats")
        .send()
        .await?;

    if stats_response.status().is_success() {
        let stats: serde_json::Value = stats_response.json().await?;
        info!("Broker statistics: {:?}", stats);
    }

    // Check shared subscriptions
    let shared_subs_response = reqwest::Client::new()
        .get("http://localhost:8080/shared-subscriptions")
        .send()
        .await?;

    if shared_subs_response.status().is_success() {
        let shared_subs: serde_json::Value = shared_subs_response.json().await?;
        info!("Shared subscriptions: {:?}", shared_subs);
    }

    info!("MQTT 5.0 test completed. Received {} messages", 
          message_count.load(std::sync::atomic::Ordering::SeqCst));

    Ok(())
}
