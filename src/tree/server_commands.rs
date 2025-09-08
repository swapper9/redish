use crate::tree::Tree;
use crc32fast::Hasher;
use log::{error, info, warn};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::RwLock;
use tokio::time::timeout;

pub type SafeTree = Arc<RwLock<Tree>>;

#[derive(Debug, Clone, Copy)]
pub struct ServerSettings {
    pub read_timeout_seconds: u64,
    pub max_key_size: usize,
    pub max_value_size: usize,
}

pub const OK_RESPONSE: &[u8] = b"OK\n";
pub const OK_PREFIX: &[u8] = b"OK:";
pub const NOT_FOUND_RESPONSE: &[u8] = b"NOT_FOUND\n";
pub const EXISTS_RESPONSE: &[u8] = b"EXISTS\n";
pub const NOT_EXISTS_RESPONSE: &[u8] = b"NOT_EXISTS\n";
pub const CHECKSUM_ERROR_RESPONSE: &[u8] = b"CHECKSUM_ERROR\n";
pub const UNKNOWN_COMMAND_RESPONSE: &[u8] = b"UNKNOWN_COMMAND\n";
pub const TTL_NONE_RESPONSE: &[u8] = b"TTL:NONE\n";
pub const UPDATED_RESPONSE: &[u8] = b"UPDATED\n";
pub const TIMEOUT_ERROR_RESPONSE: &[u8] = b"TIMEOUT_ERROR\n";
pub const KEY_TOO_LARGE_RESPONSE: &[u8] = b"KEY_TOO_LARGE\n";
pub const VALUE_TOO_LARGE_RESPONSE: &[u8] = b"VALUE_TOO_LARGE\n";
pub const READ_KEY_ERROR_RESPONSE: &[u8] = b"READ_KEY_ERROR\n";
pub const READ_VALUE_ERROR_RESPONSE: &[u8] = b"READ_VALUE_ERROR\n";
pub const KEY_READ_TIMEOUT_RESPONSE: &[u8] = b"KEY_READ_TIMEOUT\n";
pub const VALUE_READ_TIMEOUT_RESPONSE: &[u8] = b"VALUE_READ_TIMEOUT\n";

pub const CMD_GET: u8 = 1;
pub const CMD_GET_JSON: u8 = 2;
pub const CMD_MULTI_GET_JSON: u8 = 3;

pub const CMD_PUT: u8 = 11;
pub const CMD_PUT_TTL: u8 = 12;
pub const CMD_PUT_JSON: u8 = 13;
pub const CMD_PUT_JSON_TTL: u8 = 14;

pub const CMD_DELETE: u8 = 21;

pub const CMD_EXISTS: u8 = 31;
pub const CMD_CLEANUP_EXPIRED: u8 = 32;
pub const CMD_CONTAINS_KEY: u8 = 33;
pub const CMD_LEN: u8 = 34;
pub const CMD_GET_TTL: u8 = 35;
pub const CMD_UPDATE_TTL: u8 = 36;

pub const CMD_CLEAR_MEM_TABLE: u8 = 41;
pub const CMD_CLEAR_ALL: u8 = 42;
pub const CMD_FLUSH: u8 = 43;

pub const CMD_CLOSE: u8 = 255;

#[derive(Debug)]
enum ReadError {
    IoError(std::io::Error),
    Timeout,
    ConnectionClosed,
}

impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReadError::IoError(e) => write!(f, "IO error: {}", e),
            ReadError::Timeout => write!(f, "Read timeout"),
            ReadError::ConnectionClosed => write!(f, "Connection closed"),
        }
    }
}

impl std::error::Error for ReadError {}

pub async fn handle_connection(
    mut stream: TcpStream,
    tree: SafeTree,
    server_settings: ServerSettings,
) -> Result<(), Box<dyn std::error::Error>> {
    let (mut reader, mut writer) = stream.split();
    let read_timeout = Duration::from_secs(server_settings.read_timeout_seconds);

    loop {
        let header_buf = match timeout(read_timeout, async {
            let mut header_buf = [0u8; 21];
            reader.read_exact(&mut header_buf).await?;
            Ok::<[u8; 21], std::io::Error>(header_buf)
        }).await {
            Ok(Ok(buf)) => buf,
            Ok(Err(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                break;
            },
            Ok(Err(e)) => {
                warn!("IO error reading header: {}", e);
                return Err(e.into());
            },
            Err(_) => {
                warn!("Timeout reading header");
                if writer.write_all(TIMEOUT_ERROR_RESPONSE).await.is_ok() {
                    writer.flush().await.ok();
                }
                break;
            }
        };

        let command_type = header_buf[0];
        let key_len = u32::from_be_bytes(header_buf[1..5].try_into().map_err(|_| "Invalid header format")?);
        let value_len = u32::from_be_bytes(header_buf[5..9].try_into().map_err(|_| "Invalid header format")?);
        let ttl_seconds = u64::from_be_bytes(header_buf[9..17].try_into().map_err(|_| "Invalid header format")?);
        let expected_checksum = u32::from_be_bytes(header_buf[17..21].try_into().map_err(|_| "Invalid header format")?);

        if key_len as usize > server_settings.max_key_size {
            warn!("Key size too large: {} bytes", key_len);
            if writer.write_all(KEY_TOO_LARGE_RESPONSE).await.is_ok() {
                writer.flush().await.ok();
            }
            continue;
        }

        if value_len as usize > server_settings.max_value_size {
            warn!("Value size too large: {} bytes", value_len);
            if writer.write_all(VALUE_TOO_LARGE_RESPONSE).await.is_ok() {
                writer.flush().await.ok();
            }
            continue;
        }

        let key = if key_len > 0 {
            let mut key_buf = vec![0u8; key_len as usize];
            match read_exact_with_timeout(&mut reader, &mut key_buf, read_timeout).await {
                Ok(_) => key_buf,
                Err(ReadError::ConnectionClosed) => {
                    warn!("Connection closed while reading key");
                    break;
                },
                Err(ReadError::IoError(e)) => {
                    warn!("IO error reading key: {}", e);
                    if writer.write_all(READ_KEY_ERROR_RESPONSE).await.is_ok() {
                        writer.flush().await.ok();
                    }
                    continue;
                },
                Err(ReadError::Timeout) => {
                    warn!("Timeout reading key of {} bytes", key_len);
                    if writer.write_all(KEY_READ_TIMEOUT_RESPONSE).await.is_ok() {
                        writer.flush().await.ok();
                    }
                    continue;
                }
            }
        } else {
            Vec::new()
        };

        let value = if value_len > 0 {
            let mut value_buf = vec![0u8; value_len as usize];
            match read_exact_with_timeout(&mut reader, &mut value_buf, read_timeout).await {
                Ok(_) => value_buf,
                Err(ReadError::ConnectionClosed) => {
                    warn!("Connection closed while reading value");
                    break;
                },
                Err(ReadError::IoError(e)) => {
                    warn!("IO error reading value: {}", e);
                    if writer.write_all(READ_VALUE_ERROR_RESPONSE).await.is_ok() {
                        writer.flush().await.ok();
                    }
                    continue;
                },
                Err(ReadError::Timeout) => {
                    warn!("Timeout reading value of {} bytes", value_len);
                    if writer.write_all(VALUE_READ_TIMEOUT_RESPONSE).await.is_ok() {
                        writer.flush().await.ok();
                    }
                    continue;
                }
            }
        } else {
            Vec::new()
        };

        let actual_checksum = calculate_checksum(&key, &value);
        if actual_checksum != expected_checksum {
            error!("Checksum error: expected {}, got {}", expected_checksum, actual_checksum);
            if writer.write_all(CHECKSUM_ERROR_RESPONSE).await.is_err() {
                break;
            }
            continue;
        }

        let response = match command_type {
            CMD_GET => handle_get_raw(&key, &tree).await,
            CMD_PUT => handle_put_raw(key, value, &tree).await,
            CMD_PUT_TTL => handle_put_ttl_raw(key, value, ttl_seconds, &tree).await,
            CMD_DELETE => handle_delete_raw(&key, &tree).await,
            CMD_EXISTS => handle_exists_raw(&key, &tree).await,
            CMD_PUT_JSON => handle_put_json_raw(key, value, &tree).await,
            CMD_PUT_JSON_TTL => handle_put_json_ttl_raw(key, value, ttl_seconds, &tree).await,
            CMD_GET_JSON => handle_get_json_raw(&key, &tree).await,
            CMD_MULTI_GET_JSON => handle_multi_get_json_raw(&key, &tree).await,
            CMD_CLEAR_MEM_TABLE => handle_clear_mem_table_raw(&tree).await,
            CMD_CLEAR_ALL => handle_clear_all_raw(&tree).await,
            CMD_CLEANUP_EXPIRED => handle_cleanup_expired_raw(&tree).await,
            CMD_CONTAINS_KEY => handle_contains_key_raw(&key, &tree).await,
            CMD_LEN => handle_len_raw(&tree).await,
            CMD_GET_TTL => handle_get_ttl_raw(&key, &tree).await,
            CMD_UPDATE_TTL => handle_update_ttl_raw(key, ttl_seconds, &tree).await,
            CMD_FLUSH => handle_flush_raw(&tree).await,
            CMD_CLOSE => {
                writer.write_all(b"GOODBYE\n").await?;
                writer.flush().await?;
                break;
            },
            _ => UNKNOWN_COMMAND_RESPONSE.to_vec(),
        };

        let write_result = timeout(read_timeout, async {
            writer.write_all(&response).await?;
            writer.flush().await
        }).await;

        match write_result {
            Ok(Ok(_)) => {},
            Ok(Err(_)) | Err(_) => {
                warn!("Failed to send response to client");
                break;
            }
        }

    }
    let peer_addr = stream.peer_addr().map(|addr| addr.to_string())?;
    info!("Client disconnected: {}", peer_addr);
    Ok(())
}

async fn read_exact_with_timeout<R>(
    reader: &mut R,
    buf: &mut [u8],
    timeout_duration: Duration,
) -> Result<(), ReadError>
where
    R: tokio::io::AsyncRead + Unpin,
{
    match timeout(timeout_duration, reader.read_exact(buf)).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => Err(ReadError::ConnectionClosed),
        Ok(Err(e)) => Err(ReadError::IoError(e)),
        Err(_) => Err(ReadError::Timeout),
    }
}

fn calculate_checksum(key: &[u8], value: &[u8]) -> u32 {
    let mut hasher = Hasher::new();
    hasher.update(key);
    hasher.update(value);
    hasher.finalize()
}

async fn handle_get_raw(key: &[u8], tree: &SafeTree) -> Vec<u8> {
    let mut tree_guard = tree.write().await;
    match tree_guard.get(key) {
        Ok(Some(value)) => {
            let mut response = OK_PREFIX.to_vec();
            response.extend_from_slice(&value);
            response.push(b'\n');
            response
        }
        Ok(None) => NOT_FOUND_RESPONSE.to_vec(),
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

async fn handle_put_raw(key: Vec<u8>, value: Vec<u8>, tree: &SafeTree) -> Vec<u8> {
    let mut tree_guard = tree.write().await;
    match tree_guard.put(key, value) {
        Ok(_) => OK_RESPONSE.to_vec(),
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

async fn handle_put_ttl_raw(
    key: Vec<u8>,
    value: Vec<u8>,
    ttl_seconds: u64,
    tree: &SafeTree
) -> Vec<u8> {
    let mut tree_guard = tree.write().await;
    let ttl = Duration::from_secs(ttl_seconds);
    match tree_guard.put_with_ttl(key, value, Some(ttl)) {
        Ok(_) => OK_RESPONSE.to_vec(),
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

async fn handle_delete_raw(key: &[u8], tree: &SafeTree) -> Vec<u8> {
    let mut tree_guard = tree.write().await;
    match tree_guard.delete(key) {
        Ok(was_present) => {
            if was_present {
                OK_RESPONSE.to_vec()
            } else {
                NOT_FOUND_RESPONSE.to_vec()
            }
        }
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

async fn handle_exists_raw(key: &[u8], tree: &SafeTree) -> Vec<u8> {
    let mut tree_guard = tree.write().await;
    match tree_guard.contains_key(key) {
        Ok(exists) => {
            if exists {
                EXISTS_RESPONSE.to_vec()
            } else {
                NOT_EXISTS_RESPONSE.to_vec()
            }
        }
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

async fn handle_put_json_raw(key: Vec<u8>, value: Vec<u8>, tree: &SafeTree) -> Vec<u8> {
    let mut tree_guard = tree.write().await;
    let key_str = match String::from_utf8(key) {
        Ok(s) => s,
        Err(e) => return format!("ERROR: Invalid key UTF-8: {}\n", e).into_bytes(),
    };

    match tree_guard.put(key_str.as_bytes().to_vec(), value) {
        Ok(_) => OK_RESPONSE.to_vec(),
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

async fn handle_put_json_ttl_raw(
    key: Vec<u8>,
    value: Vec<u8>,
    ttl_seconds: u64,
    tree: &SafeTree
) -> Vec<u8> {
    let mut tree_guard = tree.write().await;
    let key_str = match String::from_utf8(key) {
        Ok(s) => s,
        Err(e) => return format!("ERROR: Invalid key UTF-8: {}\n", e).into_bytes(),
    };

    let ttl = Duration::from_secs(ttl_seconds);
    match tree_guard.put_with_ttl(key_str.as_bytes().to_vec(), value, Some(ttl)) {
        Ok(_) => OK_RESPONSE.to_vec(),
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

async fn handle_get_json_raw(key: &[u8], tree: &SafeTree) -> Vec<u8> {
    let mut tree_guard = tree.write().await;
    let key_str = match String::from_utf8(key.to_vec()) {
        Ok(s) => s,
        Err(e) => return format!("ERROR: Invalid key UTF-8: {}\n", e).into_bytes(),
    };

    match tree_guard.get(key_str.as_bytes()) {
        Ok(Some(value)) => {
            let mut response = OK_PREFIX.to_vec();
            response.extend_from_slice(&value);
            response.push(b'\n');
            response
        }
        Ok(None) => NOT_FOUND_RESPONSE.to_vec(),
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

async fn handle_multi_get_json_raw(keys_data: &[u8], tree: &SafeTree) -> Vec<u8> {
    let mut tree_guard = tree.write().await;

    let keys_json = match String::from_utf8(keys_data.to_vec()) {
        Ok(s) => s,
        Err(e) => return format!("ERROR: Invalid keys UTF-8: {}\n", e).into_bytes(),
    };

    let keys: Vec<String> = match serde_json::from_str(&keys_json) {
        Ok(k) => k,
        Err(e) => return format!("ERROR: Invalid JSON keys: {}\n", e).into_bytes(),
    };

    let key_refs: Vec<&[u8]> = keys.iter().map(|k| k.as_bytes()).collect();

    match tree_guard.multi_get(key_refs) {
        Ok(results) => {
            let json_results: Vec<Option<String>> = results.into_iter().map(|opt_bytes| {
                opt_bytes.and_then(|bytes| String::from_utf8(bytes).ok())
            }).collect();

            match serde_json::to_string(&json_results) {
                Ok(json) => {
                    let mut response = OK_PREFIX.to_vec();
                    response.extend_from_slice(json.as_bytes());
                    response.push(b'\n');
                    response
                }
                Err(e) => format!("ERROR: JSON serialization: {}\n", e).into_bytes(),
            }
        }
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

async fn handle_clear_mem_table_raw(tree: &SafeTree) -> Vec<u8> {
    let mut tree_guard = tree.write().await;
    tree_guard.clear_mem_table();
    OK_RESPONSE.to_vec()
}

async fn handle_clear_all_raw(tree: &SafeTree) -> Vec<u8> {
    let mut tree_guard = tree.write().await;
    tree_guard.clear_all();
    OK_RESPONSE.to_vec()
}

async fn handle_cleanup_expired_raw(tree: &SafeTree) -> Vec<u8> {
    let mut tree_guard = tree.write().await;
    match tree_guard.cleanup_expired() {
        Ok(_) => OK_RESPONSE.to_vec(),
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

async fn handle_contains_key_raw(key: &[u8], tree: &SafeTree) -> Vec<u8> {
    let mut tree_guard = tree.write().await;
    match tree_guard.contains_key(key) {
        Ok(exists) => {
            if exists {
                EXISTS_RESPONSE.to_vec()
            } else {
                NOT_EXISTS_RESPONSE.to_vec()
            }
        }
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

async fn handle_len_raw(tree: &SafeTree) -> Vec<u8> {
    let tree_guard = tree.read().await;
    let length = tree_guard.len();
    format!("LEN:{}\n", length).into_bytes()
}

async fn handle_get_ttl_raw(key: &[u8], tree: &SafeTree) -> Vec<u8> {
    let tree_guard = tree.read().await;
    match tree_guard.get_ttl(key) {
        Some(duration) => format!("TTL:{}\n", duration.as_secs()).into_bytes(),
        None => TTL_NONE_RESPONSE.to_vec(),
    }
}

async fn handle_update_ttl_raw(key: Vec<u8>, ttl_seconds: u64, tree: &SafeTree) -> Vec<u8> {
    let mut tree_guard = tree.write().await;

    let new_ttl = if ttl_seconds == 0 {
        None
    } else {
        Some(Duration::from_secs(ttl_seconds))
    };

    match tree_guard.update_ttl(&key, new_ttl) {
        Ok(updated) => {
            if updated {
                UPDATED_RESPONSE.to_vec()
            } else {
                NOT_FOUND_RESPONSE.to_vec()
            }
        }
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

async fn handle_flush_raw(tree: &SafeTree) -> Vec<u8> {
    let mut tree_guard = tree.write().await;
    match tree_guard.flush() {
        Ok(_) => OK_RESPONSE.to_vec(),
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

