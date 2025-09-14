#![cfg(feature = "server")]

use crate::auth::{
    check_namespace_access, extract_namespace, AuthenticatedUser, Role, SafeAuthSessionStore,
    SafeTree,
};
use crate::tree::AUTH_USERS_NAMESPACE;
use crc32fast::Hasher;
use log::{error, info, warn};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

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
pub const AUTH_SUCCESS_RESPONSE: &[u8] = b"AUTH_SUCCESS\n";
pub const AUTH_FAILED_RESPONSE: &[u8] = b"AUTH_FAILED\n";
pub const AUTH_REQUIRED_RESPONSE: &[u8] = b"AUTH_REQUIRED\n";
pub const ACCESS_DENIED_RESPONSE: &[u8] = b"ACCESS_DENIED\n";
pub const USER_CREATED_RESPONSE: &[u8] = b"USER_CREATED\n";
pub const USER_DELETED_RESPONSE: &[u8] = b"USER_DELETED\n";
pub const PASSWORD_CHANGED_RESPONSE: &[u8] = b"PASSWORD_CHANGED\n";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerCommand {
    Get = 1,
    GetJson = 2,
    MultiGetJson = 3,

    Put = 11,
    PutTtl = 12,
    PutJson = 13,
    PutJsonTtl = 14,

    Delete = 21,

    Exists = 31,
    CleanupExpired = 32,
    ContainsKey = 33,
    Len = 34,
    GetTtl = 35,
    UpdateTtl = 36,

    ClearMemTable = 41,
    ClearAll = 42,
    Flush = 43,

    Auth = 200,
    CreateUser = 201,
    DeleteUser = 202,
    ListUsers = 203,
    ChangePassword = 204,

    Close = 255,
}

impl ServerCommand {
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Get),
            2 => Some(Self::GetJson),
            3 => Some(Self::MultiGetJson),
            11 => Some(Self::Put),
            12 => Some(Self::PutTtl),
            13 => Some(Self::PutJson),
            14 => Some(Self::PutJsonTtl),
            21 => Some(Self::Delete),
            31 => Some(Self::Exists),
            32 => Some(Self::CleanupExpired),
            33 => Some(Self::ContainsKey),
            34 => Some(Self::Len),
            35 => Some(Self::GetTtl),
            36 => Some(Self::UpdateTtl),
            41 => Some(Self::ClearMemTable),
            42 => Some(Self::ClearAll),
            43 => Some(Self::Flush),
            200 => Some(Self::Auth),
            201 => Some(Self::CreateUser),
            202 => Some(Self::DeleteUser),
            203 => Some(Self::ListUsers),
            204 => Some(Self::ChangePassword),
            255 => Some(Self::Close),
            _ => None,
        }
    }

    pub fn to_u8(self) -> u8 {
        self as u8
    }

    pub fn is_auth_command(self) -> bool {
        matches!(self, Self::Auth | Self::Close)
    }

    pub fn requires_read_permission(self) -> bool {
        matches!(
            self,
            Self::Get | Self::GetJson | Self::MultiGetJson | Self::GetTtl | Self::ChangePassword
        )
    }

    pub fn requires_write_permission(self) -> bool {
        matches!(
            self,
            Self::Put
                | Self::PutTtl
                | Self::PutJson
                | Self::PutJsonTtl
                | Self::Delete
                | Self::UpdateTtl
                | Self::Flush
        )
    }

    pub fn requires_admin_permission(self) -> bool {
        matches!(
            self,
            Self::CreateUser
                | Self::DeleteUser
                | Self::ListUsers
                | Self::ClearMemTable
                | Self::ClearAll
                | Self::CleanupExpired
        )
    }
}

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
    auth_store: SafeAuthSessionStore,
    server_settings: ServerSettings,
) -> Result<(), Box<dyn std::error::Error>> {
    let (mut reader, mut writer) = stream.split();
    let read_timeout = Duration::from_secs(server_settings.read_timeout_seconds);
    let mut authenticated_user: Option<AuthenticatedUser> = None;

    loop {
        let header_buf = match timeout(read_timeout, async {
            let mut header_buf = [0u8; 21];
            reader.read_exact(&mut header_buf).await?;
            Ok::<[u8; 21], std::io::Error>(header_buf)
        })
        .await
        {
            Ok(Ok(buf)) => buf,
            Ok(Err(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                break;
            }
            Ok(Err(e)) => {
                warn!("IO error reading header: {}", e);
                return Err(e.into());
            }
            Err(_) => {
                warn!("Timeout reading header");
                if writer.write_all(TIMEOUT_ERROR_RESPONSE).await.is_ok() {
                    writer.flush().await.ok();
                }
                break;
            }
        };

        let command_type = header_buf[0];
        let server_command = match ServerCommand::from_u8(command_type) {
            Some(cmd) => cmd,
            None => {
                warn!("Unknown command type: {}", command_type);
                if writer.write_all(UNKNOWN_COMMAND_RESPONSE).await.is_ok() {
                    writer.flush().await.ok();
                }
                continue;
            }
        };

        let key_len = u32::from_be_bytes(
            header_buf[1..5]
                .try_into()
                .map_err(|_| "Invalid header format")?,
        );
        let value_len = u32::from_be_bytes(
            header_buf[5..9]
                .try_into()
                .map_err(|_| "Invalid header format")?,
        );
        let ttl_seconds = u64::from_be_bytes(
            header_buf[9..17]
                .try_into()
                .map_err(|_| "Invalid header format")?,
        );
        let expected_checksum = u32::from_be_bytes(
            header_buf[17..21]
                .try_into()
                .map_err(|_| "Invalid header format")?,
        );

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
                }
                Err(ReadError::IoError(e)) => {
                    warn!("IO error reading key: {}", e);
                    if writer.write_all(READ_KEY_ERROR_RESPONSE).await.is_ok() {
                        writer.flush().await.ok();
                    }
                    continue;
                }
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
                }
                Err(ReadError::IoError(e)) => {
                    warn!("IO error reading value: {}", e);
                    if writer.write_all(READ_VALUE_ERROR_RESPONSE).await.is_ok() {
                        writer.flush().await.ok();
                    }
                    continue;
                }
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
            error!(
                "Checksum error: expected {}, got {}",
                expected_checksum, actual_checksum
            );
            if writer.write_all(CHECKSUM_ERROR_RESPONSE).await.is_err() {
                break;
            }
            continue;
        }

        if !server_command.is_auth_command() && authenticated_user.is_none() {
            warn!("Unauthenticated request for command {:?}", server_command);
            if writer.write_all(AUTH_REQUIRED_RESPONSE).await.is_ok() {
                writer.flush().await.ok();
            }
            continue;
        }

        let response = match server_command {
            ServerCommand::Auth => {
                handle_auth(&key, &value, &auth_store, &mut authenticated_user).await
            }
            ServerCommand::CreateUser => {
                handle_create_user(&key, &value, &auth_store, &authenticated_user).await
            }
            ServerCommand::DeleteUser => {
                handle_delete_user(&key, &auth_store, &authenticated_user).await
            }
            ServerCommand::ListUsers => handle_list_users(&auth_store, &authenticated_user).await,
            ServerCommand::ChangePassword => {
                handle_change_password(&key, &value, &auth_store, &authenticated_user).await
            }
            ServerCommand::Get => {
                handle_get_raw(&key, &tree, &authenticated_user, server_command).await
            }
            ServerCommand::Put => {
                handle_put_raw(key, value, &tree, &authenticated_user, server_command).await
            }
            ServerCommand::PutTtl => {
                handle_put_ttl_raw(
                    key,
                    value,
                    ttl_seconds,
                    &tree,
                    &authenticated_user,
                    server_command,
                )
                .await
            }
            ServerCommand::Delete => {
                handle_delete_raw(&key, &tree, &authenticated_user, server_command).await
            }
            ServerCommand::Exists => {
                handle_exists_raw(&key, &tree, &authenticated_user, server_command).await
            }
            ServerCommand::PutJson => {
                handle_put_json_raw(key, value, &tree, &authenticated_user, server_command).await
            }
            ServerCommand::PutJsonTtl => {
                handle_put_json_ttl_raw(
                    key,
                    value,
                    ttl_seconds,
                    &tree,
                    &authenticated_user,
                    server_command,
                )
                .await
            }
            ServerCommand::GetJson => {
                handle_get_json_raw(&key, &tree, &authenticated_user, server_command).await
            }
            ServerCommand::MultiGetJson => {
                handle_multi_get_json_raw(&key, &tree, &authenticated_user, server_command).await
            }
            ServerCommand::ClearMemTable => {
                handle_clear_mem_table_raw(&tree, &authenticated_user, server_command).await
            }
            ServerCommand::ClearAll => {
                handle_clear_all_raw(&tree, &authenticated_user, server_command).await
            }
            ServerCommand::CleanupExpired => {
                handle_cleanup_expired_raw(&tree, &authenticated_user, server_command).await
            }
            ServerCommand::ContainsKey => {
                handle_contains_key_raw(&key, &tree, &authenticated_user, server_command).await
            }
            ServerCommand::Len => handle_len_raw(&tree, &authenticated_user, server_command).await,
            ServerCommand::GetTtl => {
                handle_get_ttl_raw(&key, &tree, &authenticated_user, server_command).await
            }
            ServerCommand::UpdateTtl => {
                handle_update_ttl_raw(key, ttl_seconds, &tree, &authenticated_user, server_command)
                    .await
            }
            ServerCommand::Flush => {
                handle_flush_raw(&tree, &authenticated_user, server_command).await
            }
            ServerCommand::Close => {
                if let Some(user) = &authenticated_user {
                    info!("User '{}' disconnected", user.username);
                }
                writer.write_all(b"GOODBYE\n").await?;
                writer.flush().await?;
                break;
            }
        };

        let write_result = timeout(read_timeout, async {
            writer.write_all(&response).await?;
            writer.flush().await
        })
        .await;

        match write_result {
            Ok(Ok(_)) => {}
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
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
            Err(ReadError::ConnectionClosed)
        }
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

async fn handle_auth(
    username_bytes: &[u8],
    password_bytes: &[u8],
    auth_store: &SafeAuthSessionStore,
    authenticated_user: &mut Option<AuthenticatedUser>,
) -> Vec<u8> {
    let username = String::from_utf8_lossy(username_bytes);
    let password = String::from_utf8_lossy(password_bytes);

    let auth_guard = auth_store.read().await;
    match auth_guard.authenticate(&username, &password).await {
        Ok(user) => {
            info!("User '{}' authenticated successfully", user.username);
            *authenticated_user = Some(user);
            AUTH_SUCCESS_RESPONSE.to_vec()
        }
        Err(e) => {
            warn!("Authentication failed for '{}': {}", username, e);
            AUTH_FAILED_RESPONSE.to_vec()
        }
    }
}

async fn handle_create_user(
    user_data: &[u8],
    password_bytes: &[u8],
    auth_store: &SafeAuthSessionStore,
    authenticated_user: &Option<AuthenticatedUser>,
) -> Vec<u8> {
    let user = match authenticated_user {
        Some(user) => user,
        None => return AUTH_REQUIRED_RESPONSE.to_vec(),
    };

    if !user.roles.iter().any(|r| r.can_admin()) {
        warn!(
            "User '{}' attempted admin operation without admin permissions",
            user.username
        );
        return ACCESS_DENIED_RESPONSE.to_vec();
    }

    let username = String::from_utf8_lossy(user_data);
    let password = String::from_utf8_lossy(password_bytes);

    let auth_guard = auth_store.write().await;
    let roles = [Role::ReadWrite].iter().cloned().collect();
    let namespaces = std::collections::HashSet::new();

    match auth_guard
        .add_user(username.to_string(), &password, roles, namespaces)
        .await
    {
        Ok(_) => {
            info!("Admin '{}' created user '{}'", user.username, username);
            USER_CREATED_RESPONSE.to_vec()
        }
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

async fn handle_delete_user(
    username_bytes: &[u8],
    auth_store: &SafeAuthSessionStore,
    authenticated_user: &Option<AuthenticatedUser>,
) -> Vec<u8> {
    let user = match authenticated_user {
        Some(user) => user,
        None => return AUTH_REQUIRED_RESPONSE.to_vec(),
    };

    if !user.roles.iter().any(|r| r.can_admin()) {
        warn!(
            "User '{}' attempted delete_user operation without admin permissions",
            user.username
        );
        return ACCESS_DENIED_RESPONSE.to_vec();
    }

    let username = String::from_utf8_lossy(username_bytes);
    let auth_guard = auth_store.write().await;
    match auth_guard.remove_user(&username).await {
        Ok(_) => {
            info!("Admin '{}' deleted user '{}'", user.username, username);
            USER_DELETED_RESPONSE.to_vec()
        }
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

async fn handle_list_users(
    auth_store: &SafeAuthSessionStore,
    authenticated_user: &Option<AuthenticatedUser>,
) -> Vec<u8> {
    let user = match authenticated_user {
        Some(user) => user,
        None => return AUTH_REQUIRED_RESPONSE.to_vec(),
    };

    if !user.roles.iter().any(|r| r.can_admin()) {
        warn!(
            "User '{}' attempted list_users operation without admin permissions",
            user.username
        );
        return ACCESS_DENIED_RESPONSE.to_vec();
    }

    let auth_guard = auth_store.read().await;
    let users = auth_guard.list_users().await;

    match serde_json::to_string(&users) {
        Ok(json) => {
            let mut response = OK_PREFIX.to_vec();
            response.extend_from_slice(json.as_bytes());
            response.push(b'\n');
            response
        }
        Err(e) => format!("ERROR: JSON serialization: {}\n", e).into_bytes(),
    }
}

async fn handle_change_password(
    username_bytes: &[u8],
    new_password_bytes: &[u8],
    auth_store: &SafeAuthSessionStore,
    authenticated_user: &Option<AuthenticatedUser>,
) -> Vec<u8> {
    let user = match authenticated_user {
        Some(user) => user,
        None => return AUTH_REQUIRED_RESPONSE.to_vec(),
    };

    let username = String::from_utf8_lossy(username_bytes);
    let new_password = String::from_utf8_lossy(new_password_bytes);

    if username != user.username && !user.roles.iter().any(|r| r.can_admin()) {
        warn!(
            "User '{}' attempted to change password for '{}' without admin permissions",
            user.username, username
        );
        return ACCESS_DENIED_RESPONSE.to_vec();
    }

    let auth_guard = auth_store.write().await;
    match auth_guard
        .update_user_password(&username, &new_password)
        .await
    {
        Ok(_) => {
            info!(
                "Password changed for user '{}' by '{}'",
                username, user.username
            );
            PASSWORD_CHANGED_RESPONSE.to_vec()
        }
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

async fn handle_get_raw(
    key: &[u8],
    tree: &SafeTree,
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Vec<u8> {
    match check_if_operation_denied(key, authenticated_user, server_command) {
        None => {}
        Some(response) => return response,
    }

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

async fn handle_put_raw(
    key: Vec<u8>,
    value: Vec<u8>,
    tree: &SafeTree,
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Vec<u8> {
    match check_if_operation_denied(&key, authenticated_user, server_command) {
        None => {}
        Some(response) => return response,
    }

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
    tree: &SafeTree,
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Vec<u8> {
    match check_if_operation_denied(&key, authenticated_user, server_command) {
        None => {}
        Some(response) => return response,
    }

    let mut tree_guard = tree.write().await;
    let ttl = Duration::from_secs(ttl_seconds);
    match tree_guard.put_with_ttl(key, value, Some(ttl)) {
        Ok(_) => OK_RESPONSE.to_vec(),
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

async fn handle_delete_raw(
    key: &[u8],
    tree: &SafeTree,
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Vec<u8> {
    match check_if_operation_denied(key, authenticated_user, server_command) {
        None => {}
        Some(response) => return response,
    }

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

async fn handle_exists_raw(
    key: &[u8],
    tree: &SafeTree,
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Vec<u8> {
    match check_if_operation_denied(key, authenticated_user, server_command) {
        None => {}
        Some(response) => return response,
    }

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

async fn handle_put_json_raw(
    key: Vec<u8>,
    value: Vec<u8>,
    tree: &SafeTree,
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Vec<u8> {
    match check_if_operation_denied(&key, authenticated_user, server_command) {
        None => {}
        Some(response) => return response,
    }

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
    tree: &SafeTree,
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Vec<u8> {
    match check_if_operation_denied(&key, authenticated_user, server_command) {
        None => {}
        Some(response) => return response,
    }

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

async fn handle_get_json_raw(
    key: &[u8],
    tree: &SafeTree,
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Vec<u8> {
    match check_if_operation_denied(key, authenticated_user, server_command) {
        None => {}
        Some(response) => return response,
    }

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

async fn handle_multi_get_json_raw(
    keys_data: &[u8],
    tree: &SafeTree,
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Vec<u8> {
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

    for key in key_refs.iter() {
        match check_if_operation_denied(key, authenticated_user, server_command) {
            None => {}
            Some(response) => return response,
        }
    }

    match tree_guard.multi_get(key_refs) {
        Ok(results) => {
            let json_results: Vec<Option<String>> = results
                .into_iter()
                .map(|opt_bytes| opt_bytes.and_then(|bytes| String::from_utf8(bytes).ok()))
                .collect();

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

async fn handle_clear_mem_table_raw(
    tree: &SafeTree,
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Vec<u8> {
    match check_if_command_denied(authenticated_user, server_command) {
        None => {}
        Some(response) => return response,
    }

    let mut tree_guard = tree.write().await;
    tree_guard.clear_mem_table();
    OK_RESPONSE.to_vec()
}

async fn handle_clear_all_raw(
    tree: &SafeTree,
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Vec<u8> {
    match check_if_command_denied(authenticated_user, server_command) {
        None => {}
        Some(response) => return response,
    }

    let mut tree_guard = tree.write().await;
    tree_guard.clear_all();
    OK_RESPONSE.to_vec()
}

async fn handle_cleanup_expired_raw(
    tree: &SafeTree,
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Vec<u8> {
    match check_if_command_denied(authenticated_user, server_command) {
        None => {}
        Some(response) => return response,
    }

    let mut tree_guard = tree.write().await;
    match tree_guard.cleanup_expired() {
        Ok(_) => OK_RESPONSE.to_vec(),
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

async fn handle_contains_key_raw(
    key: &[u8],
    tree: &SafeTree,
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Vec<u8> {
    match check_if_command_denied(authenticated_user, server_command) {
        None => {}
        Some(response) => return response,
    }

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

async fn handle_len_raw(
    tree: &SafeTree,
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Vec<u8> {
    match check_if_command_denied(authenticated_user, server_command) {
        None => {}
        Some(response) => return response,
    }

    let tree_guard = tree.read().await;
    let length = tree_guard.len();
    format!("LEN:{}\n", length).into_bytes()
}

async fn handle_get_ttl_raw(
    key: &[u8],
    tree: &SafeTree,
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Vec<u8> {
    match check_if_operation_denied(key, authenticated_user, server_command) {
        None => {}
        Some(response) => return response,
    }

    let tree_guard = tree.read().await;
    match tree_guard.get_ttl(key) {
        Some(duration) => format!("TTL:{}\n", duration.as_secs()).into_bytes(),
        None => TTL_NONE_RESPONSE.to_vec(),
    }
}

async fn handle_update_ttl_raw(
    key: Vec<u8>,
    ttl_seconds: u64,
    tree: &SafeTree,
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Vec<u8> {
    match check_if_operation_denied(&key, authenticated_user, server_command) {
        None => {}
        Some(response) => return response,
    }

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

async fn handle_flush_raw(
    tree: &SafeTree,
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Vec<u8> {
    match check_if_command_denied(authenticated_user, server_command) {
        None => {}
        Some(response) => return response,
    }

    let mut tree_guard = tree.write().await;
    match tree_guard.flush() {
        Ok(_) => OK_RESPONSE.to_vec(),
        Err(e) => format!("ERROR: {}\n", e).into_bytes(),
    }
}

fn check_if_operation_denied(
    key: &[u8],
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Option<Vec<u8>> {
    let user = match check_if_command_denied(authenticated_user, server_command) {
        None => authenticated_user.as_ref().unwrap(),
        Some(response) => return Some(response),
    };

    let (namespace, _) = extract_namespace(key);

    if namespace == AUTH_USERS_NAMESPACE {
        if !user.roles.iter().any(|r| r.can_admin()) {
            warn!(
                "User '{}' attempted to access protected auth:users namespace without admin permissions",
                user.username
            );
            return Some(ACCESS_DENIED_RESPONSE.to_vec());
        }
    }

    if !check_namespace_access(user, &namespace) {
        warn!(
            "User '{}' attempted to access namespace '{}' without permission",
            user.username, namespace
        );
        return Some(ACCESS_DENIED_RESPONSE.to_vec());
    }
    None
}

fn check_if_command_denied(
    authenticated_user: &Option<AuthenticatedUser>,
    server_command: ServerCommand,
) -> Option<Vec<u8>> {
    let user = match authenticated_user {
        Some(user) => user,
        None => return Some(AUTH_REQUIRED_RESPONSE.to_vec()),
    };

    if !user.roles.iter().any(|r| r.can_read()) {
        warn!(
            "User '{}' attempted {:?} operation without read permissions",
            user.username, server_command
        );
        return Some(ACCESS_DENIED_RESPONSE.to_vec());
    }

    None
}
