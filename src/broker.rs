use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use log::{info, debug};
use dumq_mqtt::{
    protocol::QoS,
    types::Message,
    error::Result,
};

/// MQTT 5.0 User Property
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct UserProperty {
    pub key: String,
    pub value: String,
}

/// MQTT 5.0 Message Properties
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MessageProperties {
    pub content_type: Option<String>,
    pub response_topic: Option<String>,
    pub correlation_data: Option<Vec<u8>>,
    pub message_expiry_interval: Option<u32>,
    pub topic_alias: Option<u16>,
    pub user_properties: Vec<UserProperty>,
}

/// Enhanced Message with MQTT 5.0 properties
#[derive(Debug, Clone)]
pub struct EnhancedMessage {
    pub message: Message,
    pub properties: MessageProperties,
}

/// Client connection information with MQTT 5.0 support
#[derive(Debug, Clone)]
pub struct ClientInfo {
    pub client_id: String,
    pub username: Option<String>,
    pub connected_at: std::time::Instant,
    pub last_seen: std::time::Instant,
    pub subscriptions: Vec<String>,
    pub protocol_version: u8, // 4 for MQTT 3.1.1, 5 for MQTT 5.0
    pub topic_aliases: HashMap<u16, String>, // Topic alias mapping
    pub max_topic_alias: u16,
    pub max_message_size: Option<u32>,
    pub max_inflight: Option<u16>,
    pub receive_maximum: Option<u16>,
    pub session_expiry_interval: Option<u32>,
}

/// Subscription information with MQTT 5.0 support
#[derive(Debug, Clone)]
pub struct Subscription {
    pub client_id: String,
    pub topic: String,
    pub qos: QoS,
    pub subscription_id: Option<u32>,
    pub no_local: bool,
    pub retain_as_published: bool,
    pub retain_handling: u8, // 0, 1, 2
    pub shared_name: Option<String>, // For shared subscriptions
}

/// Shared subscription group
#[derive(Debug, Clone)]
pub struct SharedSubscription {
    pub name: String,
    pub topic: String,
    pub subscribers: Vec<String>, // client_ids
    pub round_robin_index: usize, // For load balancing
}

/// Broker statistics with MQTT 5.0 metrics
#[derive(Debug, Clone)]
pub struct BrokerStats {
    pub total_connections: usize,
    pub current_connections: usize,
    pub total_messages_published: usize,
    pub total_messages_delivered: usize,
    pub total_subscriptions: usize,
    pub shared_subscriptions: usize,
    pub topic_aliases_created: usize,
    pub user_properties_processed: usize,
    pub expired_messages: usize,
    pub uptime: std::time::Duration,
}

/// MQTT Broker implementation with MQTT 5.0 support
pub struct Broker {
    clients: Arc<RwLock<HashMap<String, ClientInfo>>>,
    subscriptions: Arc<RwLock<HashMap<String, Vec<Subscription>>>>,
    shared_subscriptions: Arc<RwLock<HashMap<String, SharedSubscription>>>,
    retained_messages: Arc<RwLock<HashMap<String, EnhancedMessage>>>,
    topic_aliases: Arc<RwLock<HashMap<String, HashMap<u16, String>>>>, // client_id -> (alias -> topic)
    stats: Arc<RwLock<BrokerStats>>,
    start_time: std::time::Instant,
}

impl Broker {
    pub fn new() -> Self {
        Self {
            clients: Arc::new(RwLock::new(HashMap::new())),
            subscriptions: Arc::new(RwLock::new(HashMap::new())),
            shared_subscriptions: Arc::new(RwLock::new(HashMap::new())),
            retained_messages: Arc::new(RwLock::new(HashMap::new())),
            topic_aliases: Arc::new(RwLock::new(HashMap::new())),
            stats: Arc::new(RwLock::new(BrokerStats {
                total_connections: 0,
                current_connections: 0,
                total_messages_published: 0,
                total_messages_delivered: 0,
                total_subscriptions: 0,
                shared_subscriptions: 0,
                topic_aliases_created: 0,
                user_properties_processed: 0,
                expired_messages: 0,
                uptime: std::time::Duration::from_secs(0),
            })),
            start_time: std::time::Instant::now(),
        }
    }

    /// Handle client connection with MQTT 5.0 support
    pub async fn handle_connect(&self, client_id: String, username: Option<String>, protocol_version: u8) -> Result<()> {
        let client_info = ClientInfo {
            client_id: client_id.clone(),
            username,
            connected_at: std::time::Instant::now(),
            last_seen: std::time::Instant::now(),
            subscriptions: Vec::new(),
            protocol_version,
            topic_aliases: HashMap::new(),
            max_topic_alias: if protocol_version == 5 { 10 } else { 0 },
            max_message_size: if protocol_version == 5 { Some(1024 * 1024) } else { None },
            max_inflight: if protocol_version == 5 { Some(20) } else { None },
            receive_maximum: if protocol_version == 5 { Some(65535) } else { None },
            session_expiry_interval: if protocol_version == 5 { Some(0) } else { None },
        };

        {
            let mut clients = self.clients.write().await;
            clients.insert(client_id.clone(), client_info);
        }

        {
            let mut stats = self.stats.write().await;
            stats.total_connections += 1;
            stats.current_connections += 1;
        }

        info!("Client connected: {} (MQTT v{})", client_id, protocol_version);
        Ok(())
    }

    /// Handle client disconnection
    pub async fn handle_disconnect(&self, client_id: &str) -> Result<()> {
        // Remove client subscriptions
        {
            let mut subscriptions = self.subscriptions.write().await;
            subscriptions.retain(|_, subs| {
                subs.retain(|sub| sub.client_id != client_id);
                !subs.is_empty()
            });
        }

        // Remove shared subscriptions
        {
            let mut shared_subs = self.shared_subscriptions.write().await;
            shared_subs.retain(|_, shared_sub| {
                shared_sub.subscribers.retain(|sub_id| sub_id != client_id);
                !shared_sub.subscribers.is_empty()
            });
        }

        // Remove topic aliases
        {
            let mut aliases = self.topic_aliases.write().await;
            aliases.remove(client_id);
        }

        // Remove client
        {
            let mut clients = self.clients.write().await;
            if let Some(client) = clients.remove(client_id) {
                let mut stats = self.stats.write().await;
                stats.current_connections = stats.current_connections.saturating_sub(1);
                stats.total_subscriptions = stats.total_subscriptions.saturating_sub(client.subscriptions.len());
            }
        }

        info!("Client disconnected: {}", client_id);
        Ok(())
    }

    /// Handle client subscription with MQTT 5.0 features
    pub async fn handle_subscribe(&self, client_id: &str, topic: String, qos: QoS, 
                                 subscription_id: Option<u32>, no_local: bool, 
                                 retain_as_published: bool, retain_handling: u8,
                                 shared_name: Option<String>) -> Result<()> {
        
        let topic_clone = topic.clone();
        
        // Handle shared subscriptions
        if let Some(shared_name) = &shared_name {
            let shared_topic = format!("$share/{}/{}", shared_name, topic_clone);
            let subscription = Subscription {
                client_id: client_id.to_string(),
                topic: shared_topic.clone(),
                qos,
                subscription_id,
                no_local,
                retain_as_published,
                retain_handling,
                shared_name: Some(shared_name.clone()),
            };

            // Add to shared subscriptions
            {
                let mut shared_subs = self.shared_subscriptions.write().await;
                shared_subs.entry(shared_name.clone()).or_insert_with(|| SharedSubscription {
                    name: shared_name.clone(),
                    topic: topic_clone.clone(),
                    subscribers: Vec::new(),
                    round_robin_index: 0,
                }).subscribers.push(client_id.to_string());
            }

            // Add to regular subscriptions
            {
                let mut subscriptions = self.subscriptions.write().await;
                subscriptions.entry(shared_topic).or_insert_with(Vec::new).push(subscription);
            }
        } else {
            // Regular subscription
            let subscription = Subscription {
                client_id: client_id.to_string(),
                topic: topic_clone.clone(),
                qos,
                subscription_id,
                no_local,
                retain_as_published,
                retain_handling,
                shared_name: None,
            };

            {
                let mut subscriptions = self.subscriptions.write().await;
                subscriptions.entry(topic_clone.clone()).or_insert_with(Vec::new).push(subscription);
            }
        }

        // Update client info
        {
            let mut clients = self.clients.write().await;
            if let Some(client) = clients.get_mut(client_id) {
                if !client.subscriptions.contains(&topic) {
                    client.subscriptions.push(topic.clone());
                }
                client.last_seen = std::time::Instant::now();
            }
        }

        {
            let mut stats = self.stats.write().await;
            stats.total_subscriptions += 1;
            if shared_name.is_some() {
                stats.shared_subscriptions += 1;
            }
        }

        info!("Client {} subscribed to {} with QoS {:?} (shared: {:?})", 
              client_id, topic_clone, qos, shared_name);
        Ok(())
    }

    /// Handle client unsubscription
    pub async fn handle_unsubscribe(&self, client_id: &str, topic: &str) -> Result<()> {
        // Remove subscription
        {
            let mut subscriptions = self.subscriptions.write().await;
            if let Some(subs) = subscriptions.get_mut(topic) {
                subs.retain(|sub| sub.client_id != client_id);
                if subs.is_empty() {
                    subscriptions.remove(topic);
                }
            }
        }

        // Remove from shared subscriptions if applicable
        if topic.starts_with("$share/") {
            let mut shared_subs = self.shared_subscriptions.write().await;
            shared_subs.retain(|_, shared_sub| {
                shared_sub.subscribers.retain(|sub_id| sub_id != client_id);
                !shared_sub.subscribers.is_empty()
            });
        }

        // Update client info
        {
            let mut clients = self.clients.write().await;
            if let Some(client) = clients.get_mut(client_id) {
                client.subscriptions.retain(|t| t != topic);
                client.last_seen = std::time::Instant::now();
            }
        }

        info!("Client {} unsubscribed from {}", client_id, topic);
        Ok(())
    }

    /// Handle message publishing with MQTT 5.0 properties
    pub async fn handle_publish(&self, message: Message, properties: Option<MessageProperties>) -> Result<()> {
        let topic = message.topic.clone();
        let retain = message.retain;

        // Create enhanced message
        let enhanced_message = EnhancedMessage {
            message: message.clone(),
            properties: properties.unwrap_or_else(|| MessageProperties {
                content_type: None,
                response_topic: None,
                correlation_data: None,
                message_expiry_interval: None,
                topic_alias: None,
                user_properties: Vec::new(),
            }),
        };

        // Store retained message if requested
        if retain {
            let mut retained = self.retained_messages.write().await;
            retained.insert(topic.clone(), enhanced_message.clone());
            info!("Retained message stored for topic: {}", topic);
        }

        // Check message expiry
        if let Some(expiry) = enhanced_message.properties.message_expiry_interval {
            if expiry > 0 {
                // In a real implementation, you would schedule message deletion
                debug!("Message with expiry {} seconds for topic: {}", expiry, topic);
            }
        }

        // Process user properties
        if !enhanced_message.properties.user_properties.is_empty() {
            let mut stats = self.stats.write().await;
            stats.user_properties_processed += enhanced_message.properties.user_properties.len();
        }

        // Route message to subscribers
        let delivered = self.route_message(&enhanced_message).await?;

        // Update statistics
        {
            let mut stats = self.stats.write().await;
            stats.total_messages_published += 1;
            stats.total_messages_delivered += delivered;
        }

        info!("Message published to topic {}: {} bytes, delivered to {} clients", 
              topic, message.payload.len(), delivered);

        Ok(())
    }

    /// Route message to subscribers with MQTT 5.0 features
    async fn route_message(&self, enhanced_message: &EnhancedMessage) -> Result<usize> {
        let topic = &enhanced_message.message.topic;
        let mut delivered = 0;

        // Get subscriptions for this topic
        let subscriptions = {
            let subs = self.subscriptions.read().await;
            subs.get(topic).cloned().unwrap_or_default()
        };

        // Deliver message to each subscriber
        for subscription in subscriptions {
            // Check no_local flag
            if subscription.no_local && subscription.client_id == "current_client" {
                continue; // Skip local delivery
            }

            // Check retain handling
            if enhanced_message.message.retain && subscription.retain_handling == 2 {
                continue; // Don't send retained messages
            }

            debug!("Routing message to client {} on topic {} with QoS {:?}", 
                   subscription.client_id, subscription.topic, subscription.qos);
            delivered += 1;
        }

        // Check for wildcard subscriptions
        let wildcard_deliveries = self.route_wildcard_message(enhanced_message).await?;
        delivered += wildcard_deliveries;

        // Check for shared subscriptions
        let shared_deliveries = self.route_shared_message(enhanced_message).await?;
        delivered += shared_deliveries;

        Ok(delivered)
    }

    /// Route message to wildcard subscribers
    async fn route_wildcard_message(&self, enhanced_message: &EnhancedMessage) -> Result<usize> {
        let topic = &enhanced_message.message.topic;
        let mut delivered = 0;

        let subscriptions = {
            let subs = self.subscriptions.read().await;
            subs.clone()
        };

        for (sub_topic, subs) in subscriptions {
            if self.topic_matches_wildcard(topic, &sub_topic) {
                for subscription in subs {
                    debug!("Routing wildcard message to client {} on topic {} with QoS {:?}", 
                           subscription.client_id, subscription.topic, subscription.qos);
                    delivered += 1;
                }
            }
        }

        Ok(delivered)
    }

    /// Route message to shared subscription subscribers
    async fn route_shared_message(&self, enhanced_message: &EnhancedMessage) -> Result<usize> {
        let topic = &enhanced_message.message.topic;
        let mut delivered = 0;

        let shared_subs = {
            let subs = self.shared_subscriptions.read().await;
            subs.clone()
        };

        for (shared_name, shared_sub) in shared_subs {
            if self.topic_matches_wildcard(topic, &shared_sub.topic) {
                // Round-robin load balancing for shared subscriptions
                if !shared_sub.subscribers.is_empty() {
                    let subscriber = &shared_sub.subscribers[shared_sub.round_robin_index % shared_sub.subscribers.len()];
                    debug!("Routing shared message to client {} on shared topic {} with QoS {:?}", 
                           subscriber, shared_sub.topic, enhanced_message.message.qos);
                    delivered += 1;
                }
            }
        }

        Ok(delivered)
    }

    /// Check if a topic matches a wildcard pattern
    fn topic_matches_wildcard(&self, topic: &str, pattern: &str) -> bool {
        let topic_parts: Vec<&str> = topic.split('/').collect();
        let pattern_parts: Vec<&str> = pattern.split('/').collect();

        if pattern_parts.len() > topic_parts.len() && !pattern_parts.last().unwrap().eq(&"#") {
            return false;
        }

        for (i, pattern_part) in pattern_parts.iter().enumerate() {
            if i >= topic_parts.len() {
                return false;
            }

            match *pattern_part {
                "+" => continue, // Single level wildcard
                "#" => return true, // Multi level wildcard
                _ => {
                    if pattern_part != &topic_parts[i] {
                        return false;
                    }
                }
            }
        }

        topic_parts.len() == pattern_parts.len()
    }

    /// Handle topic alias for MQTT 5.0
    pub async fn handle_topic_alias(&self, client_id: &str, alias: u16, topic: String) -> Result<()> {
        let mut aliases = self.topic_aliases.write().await;
        let client_aliases = aliases.entry(client_id.to_string()).or_insert_with(HashMap::new);
        client_aliases.insert(alias, topic.clone());

        {
            let mut stats = self.stats.write().await;
            stats.topic_aliases_created += 1;
        }

        debug!("Topic alias {} -> {} created for client {}", alias, topic, client_id);
        Ok(())
    }

    /// Get broker statistics
    pub async fn get_stats(&self) -> BrokerStats {
        let mut stats = self.stats.read().await.clone();
        stats.uptime = self.start_time.elapsed();
        stats
    }

    /// Get current clients
    pub async fn get_clients(&self) -> Vec<ClientInfo> {
        let clients = self.clients.read().await;
        clients.values().cloned().collect()
    }

    /// Get current subscriptions
    pub async fn get_subscriptions(&self) -> HashMap<String, Vec<Subscription>> {
        let subscriptions = self.subscriptions.read().await;
        subscriptions.clone()
    }

    /// Get shared subscriptions
    pub async fn get_shared_subscriptions(&self) -> HashMap<String, SharedSubscription> {
        let shared_subs = self.shared_subscriptions.read().await;
        shared_subs.clone()
    }

    /// Get retained messages
    pub async fn get_retained_messages(&self) -> HashMap<String, EnhancedMessage> {
        let retained = self.retained_messages.read().await;
        retained.clone()
    }

    /// Get topic aliases for a client
    pub async fn get_topic_aliases(&self, client_id: &str) -> HashMap<u16, String> {
        let aliases = self.topic_aliases.read().await;
        aliases.get(client_id).cloned().unwrap_or_default()
    }
}
