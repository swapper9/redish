#![cfg(feature = "server")]

mod client;

use clap::Parser;
use log::{error, info};
use redish::config::{
    DEFAULT_BLOOM_FILTER_ERROR_PROBABILITY, DEFAULT_INDEX_CACHE_LRU_MAX_CAPACITY,
    DEFAULT_INDEX_CACHE_MEMORY_LIMIT, DEFAULT_MEM_TABLE_SIZE, DEFAULT_WAL_MAX_SIZE,
};
use std::collections::HashSet;
use redish::auth::{AuthError, AuthStore, Role, SafeAuthSessionStore, SafeTree};
use redish::tree::{
    handle_connection, CompressionConfig, ServerSettings, Tree, ADMIN_DEFAULT_PASSWORD,
    ADMIN_USERNAME,
};
use redish::TreeSettingsBuilder;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::RwLock;

#[derive(Parser)]
#[command(name = "redish-server")]
#[command(about = "Redish database TCP server")]
struct Args {
    #[arg(long, default_value = "127.0.0.1")]
    host: String,

    #[arg(long, default_value_t = 6330)]
    port: u16,

    #[arg(long, default_value = "./db")]
    database_path: String,

    #[arg(long)]
    tls_cert: Option<String>,

    #[arg(long)]
    tls_key: Option<String>,

    #[arg(long, default_value_t = 1000)]
    max_connections: usize,

    #[arg(long, default_value_t = DEFAULT_MEM_TABLE_SIZE as usize)]
    mem_table_max_size: usize,

    #[arg(long, default_value_t = DEFAULT_BLOOM_FILTER_ERROR_PROBABILITY)]
    bloom_filter_error_probability: f64,

    #[arg(long, default_value_t = true)]
    enable_bloom_filter_cache: bool,

    #[arg(long, default_value_t = true)]
    enable_index_cache: bool,

    #[arg(long, default_value_t = DEFAULT_INDEX_CACHE_MEMORY_LIMIT)]
    index_cache_memory_limit: usize,

    #[arg(long, default_value_t = DEFAULT_INDEX_CACHE_LRU_MAX_CAPACITY)]
    index_cache_max_capacity: usize,

    #[arg(long, default_value_t = true)]
    enable_value_cache: bool,

    #[arg(long, default_value_t = DEFAULT_INDEX_CACHE_MEMORY_LIMIT)]
    value_cache_memory_limit: usize,

    #[arg(long, default_value_t = DEFAULT_INDEX_CACHE_LRU_MAX_CAPACITY)]
    value_cache_max_capacity: usize,

    #[arg(long, default_value_t = true)]
    enable_wal: bool,

    #[arg(long, default_value_t = DEFAULT_WAL_MAX_SIZE)]
    wal_max_size: u64,

    #[arg(long, default_value = "none")]
    compressor: String,

    #[arg(long, default_value_t = 30)]
    read_timeout_seconds: u64,

    #[arg(long, default_value_t = 1024 * 1024)]
    max_key_size: usize,

    #[arg(long, default_value_t = 100 * 1024 * 1024)]
    max_value_size: usize,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    info!("Redish server starting on {}:{}", args.host, args.port);
    info!("Database path: {}", args.database_path);

    let compression_config = match args.compressor.as_str() {
        "fast" => CompressionConfig::fast(),
        "balanced" => CompressionConfig::balanced(),
        "best" => CompressionConfig::best(),
        "ultra" => CompressionConfig::ultra(),
        "none" => CompressionConfig::none(),
        _ => CompressionConfig::none(),
    };

    let tree = Tree::load_with_settings(
        TreeSettingsBuilder::new()
            .db_path(&args.database_path)
            .mem_table_max_size(args.mem_table_max_size)
            .bloom_filter_error_probability(args.bloom_filter_error_probability)
            .bloom_filter_cache(args.enable_bloom_filter_cache)
            .index_cache(args.enable_index_cache)
            .index_cache_memory_limit(args.index_cache_memory_limit)
            .index_cache_max_capacity(args.index_cache_max_capacity)
            .value_cache(args.enable_value_cache)
            .value_cache_memory_limit(args.value_cache_memory_limit)
            .value_cache_max_capacity(args.value_cache_max_capacity)
            .wal(args.enable_wal)
            .wal_max_size(args.wal_max_size)
            .compressor(compression_config)
            .build(),
    )?;
    let safe_tree: SafeTree = Arc::new(RwLock::new(tree));
    let auth_store = AuthStore::new(safe_tree.clone());
    let safe_auth_store: SafeAuthSessionStore = Arc::new(RwLock::new(auth_store));

    {
        let auth_guard = safe_auth_store.read().await;
        let admin_roles = [Role::Admin].iter().cloned().collect();
        let all_namespaces = HashSet::new();

        if let Err(e) = auth_guard
            .add_user(
                ADMIN_USERNAME.to_string(),
                ADMIN_DEFAULT_PASSWORD,
                admin_roles,
                all_namespaces,
            )
            .await
        {
            if !matches!(e, AuthError::UserExists) {
                error!("Failed to create default admin user: {}", e);
            }
        }
    }

    let address = format!("{}:{}", args.host, args.port);
    let server_settings = ServerSettings {
        read_timeout_seconds: args.read_timeout_seconds,
        max_key_size: args.max_key_size,
        max_value_size: args.max_value_size,
    };

    info!("Redish server listening on: {}", address);
    start_plain_server(address, safe_tree.clone(), safe_auth_store, server_settings).await?;

    Ok(())
}

async fn start_plain_server(
    addr: String,
    tree: SafeTree,
    auth_store: SafeAuthSessionStore,
    server_settings: ServerSettings,
) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(&addr).await?;
    info!("Server listening on {}", addr);

    loop {
        let (stream, peer_addr) = listener.accept().await?;
        info!("New client connected: {}", peer_addr);

        let tree = tree.clone();
        let auth_store = auth_store.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_connection(stream, tree, auth_store, server_settings).await {
                error!("Error handling connection from {}: {}", peer_addr, e);
            }
        });
    }
}
