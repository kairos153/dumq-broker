use clap::Parser;
use dumq_mqtt::{
    server::{Server, ServerConfig, Authentication},
    error::Result,
};
use log::error;
use std::sync::Arc;
use tokio::time::{sleep, Duration};

use dumq_broker::{Broker, ApiServer};

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// MQTT broker bind address
    #[arg(long, default_value = "127.0.0.1")]
    host: String,

    /// MQTT broker port
    #[arg(short, long, default_value_t = 1883)]
    port: u16,

    /// HTTP API port
    #[arg(long, default_value_t = 8080)]
    api_port: u16,

    /// Maximum number of connections
    #[arg(long, default_value_t = 100)]
    max_connections: usize,

    /// Maximum packet size in bytes
    #[arg(long, default_value_t = 1024 * 1024)]
    max_packet_size: usize,

    /// Allow anonymous connections
    #[arg(short, long, default_value_t = true)]
    allow_anonymous: bool,

    /// Enable authentication
    #[arg(short, long)]
    enable_auth: bool,

    /// Enable HTTP API
    #[arg(long, default_value_t = true)]
    enable_api: bool,

    /// MQTT protocol version (4 for 3.1.1, 5 for 5.0)
    #[arg(long, default_value_t = 5)]
    protocol_version: u8,

    /// Enable MQTT 5.0 features
    #[arg(long, default_value_t = true)]
    enable_mqtt_v5: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    // Parse command line arguments
    let args = Args::parse();

    // Validate protocol version
    if args.protocol_version != 4 && args.protocol_version != 5 {
        eprintln!("Error: Protocol version must be 4 (MQTT 3.1.1) or 5 (MQTT 5.0)");
        std::process::exit(1);
    }

    // Initialize logging with log4rs
    log4rs::init_file("log4rs.yaml", Default::default()).expect("Failed to initialize logging");

    println!("DumQ MQTT Broker");
    println!("================");
    println!("Version: {}", env!("CARGO_PKG_VERSION"));
    println!("MQTT Bind Address: {}:{}", args.host, args.port);
    println!("HTTP API Port: {}", args.api_port);
    println!("MQTT Protocol Version: {}", if args.protocol_version == 5 { "5.0" } else { "3.1.1" });
    println!("MQTT 5.0 Features: {}", if args.enable_mqtt_v5 { "Enabled" } else { "Disabled" });
    println!("Max Connections: {}", args.max_connections);
    println!("Max Packet Size: {} bytes", args.max_packet_size);
    println!("Allow Anonymous: {}", args.allow_anonymous);
    println!("Authentication: {}", if args.enable_auth { "Enabled" } else { "Disabled" });
    println!("HTTP API: {}", if args.enable_api { "Enabled" } else { "Disabled" });
    println!("==================");

    // Create broker instance
    let broker = Arc::new(Broker::new());

    // Create authentication if enabled
    let auth = if args.enable_auth {
        let mut auth = Authentication::new();
        auth = auth.add_user("admin".to_string(), "admin123".to_string());
        auth = auth.add_user("user".to_string(), "password".to_string());
        Some(auth)
    } else {
        None
    };

    // Create server configuration
    let mut config = ServerConfig::new(format!("{}:{}", args.host, args.port))
        .max_connections(args.max_connections)
        .max_packet_size(args.max_packet_size)
        .protocol_version(args.protocol_version)
        .allow_anonymous(args.allow_anonymous);

    // Add authentication if enabled
    if let Some(auth) = auth {
        config = config.authentication(auth);
        println!("Authentication enabled:");
        println!("  - admin/admin123");
        println!("  - user/password");
    }

    // Create server
    let mut server = Server::new(config);

    // Start HTTP API server if enabled
    if args.enable_api {
        let api_server = ApiServer::new(broker.clone(), args.api_port);
        
        // Spawn API server in background
        let _api_handle = tokio::spawn(async move {
            if let Err(e) = api_server.start().await {
                error!("HTTP API server error: {}", e);
            }
        });

        // Wait a bit for API server to start
        sleep(Duration::from_millis(100)).await;
        
        println!("\nHTTP API endpoints:");
        println!("  http://127.0.0.1:{}/health", args.api_port);
        println!("  http://127.0.0.1:{}/stats", args.api_port);
        println!("  http://127.0.0.1:{}/clients", args.api_port);
        println!("  http://127.0.0.1:{}/subscriptions", args.api_port);
        println!("  http://127.0.0.1:{}/shared-subscriptions", args.api_port);
        println!("  http://127.0.0.1:{}/retained", args.api_port);
        println!("  http://127.0.0.1:{}/topic-aliases/:client_id", args.api_port);
        println!("  http://127.0.0.1:{}/publish", args.api_port);
        println!("  http://127.0.0.1:{}/subscribe", args.api_port);
    }

    if args.protocol_version == 5 && args.enable_mqtt_v5 {
        println!("\nMQTT 5.0 Features Enabled:");
        println!("  - User Properties");
        println!("  - Message Expiry Interval");
        println!("  - Topic Alias");
        println!("  - Response Topic & Correlation Data");
        println!("  - Subscription Identifier");
        println!("  - Content Type");
        println!("  - Shared Subscriptions");
        println!("  - Enhanced Message Properties");
    }

    println!("\nStarting MQTT broker...");
    println!("Press Ctrl+C to stop the broker");

    // Start the MQTT server
    server.start().await?;

    Ok(())
}
