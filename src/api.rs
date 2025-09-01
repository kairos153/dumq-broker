use axum::{
    routing::{get, post},
    response::Json,
    Router,
    extract::State,
};
use serde::{Serialize, Deserialize};
use std::sync::Arc;
use tokio::net::TcpListener;
use log::info;

use crate::broker::{Broker, UserProperty, MessageProperties, EnhancedMessage};

#[derive(Serialize, Deserialize, Clone)]
pub struct ApiResponse<T> {
    pub success: bool,
    pub data: Option<T>,
    pub error: Option<String>,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct PublishRequest {
    pub topic: String,
    pub payload: String,
    pub qos: u8,
    pub retain: bool,
    pub content_type: Option<String>,
    pub response_topic: Option<String>,
    pub correlation_data: Option<String>,
    pub message_expiry_interval: Option<u32>,
    pub topic_alias: Option<u16>,
    pub user_properties: Option<Vec<UserPropertyRequest>>,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct UserPropertyRequest {
    pub key: String,
    pub value: String,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct SubscribeRequest {
    pub topic: String,
    pub qos: u8,
    pub subscription_id: Option<u32>,
    pub no_local: Option<bool>,
    pub retain_as_published: Option<bool>,
    pub retain_handling: Option<u8>,
    pub shared_name: Option<String>,
}

/// HTTP API server for broker monitoring
pub struct ApiServer {
    broker: Arc<Broker>,
    port: u16,
}

impl ApiServer {
    pub fn new(broker: Arc<Broker>, port: u16) -> Self {
        Self { broker, port }
    }

    pub async fn start(&self) -> Result<(), Box<dyn std::error::Error>> {
        let app = Router::new()
            .route("/health", get(health_check))
            .route("/stats", get(get_broker_stats))
            .route("/clients", get(get_clients))
            .route("/subscriptions", get(get_subscriptions))
            .route("/shared-subscriptions", get(get_shared_subscriptions))
            .route("/retained", get(get_retained_messages))
            .route("/topic-aliases/:client_id", get(get_topic_aliases))
            .route("/publish", post(publish_message))
            .route("/subscribe", post(subscribe_topic))
            .with_state(self.broker.clone());

        let listener = TcpListener::bind(format!("127.0.0.1:{}", self.port)).await?;
        
        info!("HTTP API server started on port {}", self.port);
        info!("Available endpoints:");
        info!("  GET  /health              - Health check");
        info!("  GET  /stats               - Broker statistics");
        info!("  GET  /clients             - Connected clients");
        info!("  GET  /subscriptions       - Active subscriptions");
        info!("  GET  /shared-subscriptions - Shared subscriptions");
        info!("  GET  /retained            - Retained messages");
        info!("  GET  /topic-aliases/:id   - Topic aliases for client");
        info!("  POST /publish             - Publish message");
        info!("  POST /subscribe           - Subscribe to topic");

        axum::serve(listener, app).await?;
        Ok(())
    }
}

/// Health check endpoint
async fn health_check() -> Json<ApiResponse<String>> {
    Json(ApiResponse {
        success: true,
        data: Some("OK".to_string()),
        error: None,
    })
}

/// Get broker statistics
async fn get_broker_stats(
    State(broker): State<Arc<Broker>>,
) -> Json<ApiResponse<serde_json::Value>> {
    let stats = broker.get_stats().await;
    let stats_json = serde_json::json!({
        "total_connections": stats.total_connections,
        "current_connections": stats.current_connections,
        "total_messages_published": stats.total_messages_published,
        "total_messages_delivered": stats.total_messages_delivered,
        "total_subscriptions": stats.total_subscriptions,
        "shared_subscriptions": stats.shared_subscriptions,
        "topic_aliases_created": stats.topic_aliases_created,
        "user_properties_processed": stats.user_properties_processed,
        "expired_messages": stats.expired_messages,
        "uptime_seconds": stats.uptime.as_secs(),
    });
    
    Json(ApiResponse {
        success: true,
        data: Some(stats_json),
        error: None,
    })
}

/// Get connected clients
async fn get_clients(
    State(broker): State<Arc<Broker>>,
) -> Json<ApiResponse<Vec<serde_json::Value>>> {
    let clients = broker.get_clients().await;
    let clients_json: Vec<serde_json::Value> = clients
        .into_iter()
        .map(|client| {
            serde_json::json!({
                "client_id": client.client_id,
                "username": client.username,
                "connected_at": client.connected_at.elapsed().as_secs(),
                "last_seen": client.last_seen.elapsed().as_secs(),
                "subscriptions_count": client.subscriptions.len(),
                "protocol_version": client.protocol_version,
                "max_topic_alias": client.max_topic_alias,
                "max_message_size": client.max_message_size,
                "max_inflight": client.max_inflight,
                "receive_maximum": client.receive_maximum,
                "session_expiry_interval": client.session_expiry_interval,
            })
        })
        .collect();

    Json(ApiResponse {
        success: true,
        data: Some(clients_json),
        error: None,
    })
}

/// Get active subscriptions
async fn get_subscriptions(
    State(broker): State<Arc<Broker>>,
) -> Json<ApiResponse<serde_json::Value>> {
    let subscriptions = broker.get_subscriptions().await;
    let mut topics = Vec::new();
    
    for (topic, subs) in subscriptions {
        let subscribers: Vec<serde_json::Value> = subs
            .into_iter()
            .map(|sub| {
                serde_json::json!({
                    "client_id": sub.client_id,
                    "qos": sub.qos as u8,
                    "subscription_id": sub.subscription_id,
                    "no_local": sub.no_local,
                    "retain_as_published": sub.retain_as_published,
                    "retain_handling": sub.retain_handling,
                    "shared_name": sub.shared_name,
                })
            })
            .collect();

        topics.push(serde_json::json!({
            "topic": topic,
            "subscribers": subscribers,
        }));
    }

    Json(ApiResponse {
        success: true,
        data: Some(serde_json::json!({ "topics": topics })),
        error: None,
    })
}

/// Get shared subscriptions
async fn get_shared_subscriptions(
    State(broker): State<Arc<Broker>>,
) -> Json<ApiResponse<Vec<serde_json::Value>>> {
    let shared_subs = broker.get_shared_subscriptions().await;
    let shared_subscriptions: Vec<serde_json::Value> = shared_subs
        .into_iter()
        .map(|(name, shared_sub)| {
            serde_json::json!({
                "name": name,
                "topic": shared_sub.topic,
                "subscribers": shared_sub.subscribers,
                "round_robin_index": shared_sub.round_robin_index,
            })
        })
        .collect();

    Json(ApiResponse {
        success: true,
        data: Some(shared_subscriptions),
        error: None,
    })
}

/// Get retained messages
async fn get_retained_messages(
    State(broker): State<Arc<Broker>>,
) -> Json<ApiResponse<Vec<serde_json::Value>>> {
    let retained = broker.get_retained_messages().await;
    let messages: Vec<serde_json::Value> = retained
        .into_iter()
        .map(|(topic, enhanced_message)| {
            serde_json::json!({
                "topic": topic,
                "payload": String::from_utf8_lossy(&enhanced_message.message.payload),
                "qos": enhanced_message.message.qos as u8,
                "retain": enhanced_message.message.retain,
                "dup": enhanced_message.message.dup,
                "content_type": enhanced_message.properties.content_type,
                "response_topic": enhanced_message.properties.response_topic,
                "correlation_data": enhanced_message.properties.correlation_data.as_ref().map(|d| String::from_utf8_lossy(d)),
                "message_expiry_interval": enhanced_message.properties.message_expiry_interval,
                "topic_alias": enhanced_message.properties.topic_alias,
                "user_properties": enhanced_message.properties.user_properties,
            })
        })
        .collect();

    Json(ApiResponse {
        success: true,
        data: Some(messages),
        error: None,
    })
}

/// Get topic aliases for a client
async fn get_topic_aliases(
    State(broker): State<Arc<Broker>>,
    axum::extract::Path(client_id): axum::extract::Path<String>,
) -> Json<ApiResponse<serde_json::Value>> {
    let aliases = broker.get_topic_aliases(&client_id).await;
    
    Json(ApiResponse {
        success: true,
        data: Some(serde_json::json!({
            "client_id": client_id,
            "aliases": aliases,
        })),
        error: None,
    })
}

/// Publish message via HTTP API
async fn publish_message(
    State(broker): State<Arc<Broker>>,
    Json(request): Json<PublishRequest>,
) -> Json<ApiResponse<String>> {
    use dumq_mqtt::types::Message;
    use dumq_mqtt::protocol::QoS;

    let qos = match request.qos {
        0 => QoS::AtMostOnce,
        1 => QoS::AtLeastOnce,
        2 => QoS::ExactlyOnce,
        _ => {
            return Json(ApiResponse {
                success: false,
                data: None,
                error: Some("Invalid QoS level. Must be 0, 1, or 2.".to_string()),
            });
        }
    };

    // Convert user properties
    let user_properties = request.user_properties
        .unwrap_or_default()
        .into_iter()
        .map(|up| UserProperty {
            key: up.key,
            value: up.value,
        })
        .collect();

    // Create message properties
    let properties = MessageProperties {
        content_type: request.content_type,
        response_topic: request.response_topic,
        correlation_data: request.correlation_data.map(|s| s.into_bytes()),
        message_expiry_interval: request.message_expiry_interval,
        topic_alias: request.topic_alias,
        user_properties,
    };

    let message = Message {
        topic: request.topic.clone(),
        payload: request.payload.into_bytes().into(),
        qos: qos as u8,
        retain: request.retain,
        dup: false,
        packet_id: None,
    };

    match broker.handle_publish(message, Some(properties)).await {
        Ok(_) => {
            Json(ApiResponse {
                success: true,
                data: Some(format!("Message published to topic: {}", request.topic)),
                error: None,
            })
        }
        Err(e) => {
            Json(ApiResponse {
                success: false,
                data: None,
                error: Some(format!("Failed to publish message: {}", e)),
            })
        }
    }
}

/// Subscribe to topic via HTTP API
async fn subscribe_topic(
    State(broker): State<Arc<Broker>>,
    Json(request): Json<SubscribeRequest>,
) -> Json<ApiResponse<String>> {
    use dumq_mqtt::protocol::QoS;

    let qos = match request.qos {
        0 => QoS::AtMostOnce,
        1 => QoS::AtLeastOnce,
        2 => QoS::ExactlyOnce,
        _ => {
            return Json(ApiResponse {
                success: false,
                data: None,
                error: Some("Invalid QoS level. Must be 0, 1, or 2.".to_string()),
            });
        }
    };

    // For HTTP API, we'll use a default client ID
    let client_id = "http_api_client";

    match broker.handle_subscribe(
        client_id,
        request.topic.clone(),
        qos,
        request.subscription_id,
        request.no_local.unwrap_or(false),
        request.retain_as_published.unwrap_or(false),
        request.retain_handling.unwrap_or(0),
        request.shared_name,
    ).await {
        Ok(_) => {
            Json(ApiResponse {
                success: true,
                data: Some(format!("Subscribed to topic: {}", request.topic)),
                error: None,
            })
        }
        Err(e) => {
            Json(ApiResponse {
                success: false,
                data: None,
                error: Some(format!("Failed to subscribe: {}", e)),
            })
        }
    }
}
