#![cfg(feature = "server")]

use crate::tree::tree_error::{TreeError};
use crate::tree::AUTH_USERS_NAMESPACE;
use crate::{Decode, Encode, Tree};
use rand::rngs::OsRng;
use argon2::password_hash::{SaltString};
use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier};
use log::{error, info, warn};
use std::collections::{HashSet};
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::RwLock;

pub type SafeTree = Arc<RwLock<Tree>>;
pub type SafeAuthSessionStore = Arc<RwLock<AuthStore>>;

pub struct AuthStore {
    tree: SafeTree,
}

#[derive(Debug, Encode, Decode, Clone)]
pub struct User {
    pub username: String,
    pub password_hash: String,
    pub roles: HashSet<Role>,
    pub namespaces: HashSet<String>,
}

#[derive(Debug, Clone)]
pub struct AuthenticatedUser {
    pub username: String,
    pub roles: HashSet<Role>,
    pub namespaces: HashSet<String>,
}

#[derive(Debug, Clone, Encode, Decode, PartialEq, Eq, Hash)]
pub enum Role {
    Admin,
    ReadWrite,
    ReadOnly,
}

#[derive(Debug, Error)]
pub enum AuthError {
    #[error("Invalid credentials")]
    InvalidCredentials,
    #[error("User not found")]
    UserNotFound,
    #[error("Access denied")]
    AccessDenied,
    #[error("Authentication required")]
    AuthenticationRequired,
    #[error("Password hashing error: {0}")]
    PasswordHashError(String),
    #[error("User already exists")]
    UserExists,
}

impl Role {
    pub fn can_read(&self) -> bool {
        matches!(self, Role::Admin | Role::ReadWrite | Role::ReadOnly)
    }

    pub fn can_write(&self) -> bool {
        matches!(self, Role::Admin | Role::ReadWrite)
    }

    pub fn can_admin(&self) -> bool {
        matches!(self, Role::Admin)
    }
}

impl From<TreeError> for AuthError {
    fn from(err: TreeError) -> Self {
        AuthError::PasswordHashError(format!("Database error: {}", err))
    }
}

impl AuthStore {
    pub fn new(tree: SafeTree) -> Self {
        Self { tree }
    }

    async fn get_user(&self, username: &str) -> Result<Option<User>, AuthError> {
        let mut tree_guard = self.tree.write().await;
        let user_key = format!("{} {}", AUTH_USERS_NAMESPACE, username);
        Ok(tree_guard.get_typed::<User>(&user_key)?)
    }

    pub async fn add_user(
        &self,
        username: String,
        password: &str,
        roles: HashSet<Role>,
        namespaces: HashSet<String>,
    ) -> Result<(), AuthError> {
        if self.get_user(&username).await?.is_some() {
            return Err(AuthError::UserExists);
        }

        let password_hash = hash_password(password)?;

        let user = User {
            username: username.clone(),
            password_hash,
            roles,
            namespaces,
        };

        let mut tree_guard = self.tree.write().await;
        let user_key = format!("{} {}", AUTH_USERS_NAMESPACE, username);
        tree_guard.put_typed::<User>(&user_key, &user)?;
        tree_guard.flush()?;

        info!("User '{}' created successfully", username);
        Ok(())
    }

    pub async fn authenticate(
        &self,
        username: &str,
        password: &str,
    ) -> Result<AuthenticatedUser, AuthError> {
        match self.get_user(username).await? {
            Some(user) => {
                if verify_password(password, &user.password_hash)? {
                    info!("User '{}' authenticated successfully", username);
                    Ok(AuthenticatedUser {
                        username: user.username,
                        roles: user.roles,
                        namespaces: user.namespaces,
                    })
                } else {
                    warn!("Authentication failed for user '{}'", username);
                    Err(AuthError::InvalidCredentials)
                }
            }
            None => {
                warn!("User '{}' not found", username);
                Err(AuthError::UserNotFound)
            }
        }
    }

    pub async fn remove_user(&self, username: &str) -> Result<(), AuthError> {
        if self.get_user(username).await?.is_none() {
            return Err(AuthError::UserNotFound);
        }

        let mut tree_guard = self.tree.write().await;
        let user_key = format!("{} {}", AUTH_USERS_NAMESPACE, username);
        let _was_present = tree_guard.delete(user_key.as_bytes())?;
        info!("User '{}' removed", username);
        Ok(())
    }

    pub async fn update_user_password(
        &self,
        username: &str,
        new_password: &str,
    ) -> Result<(), AuthError> {
        let mut user = match self.get_user(username).await? {
            Some(user) => user,
            None => return Err(AuthError::UserNotFound),
        };

        user.password_hash = hash_password(new_password)?;

        let mut tree_guard = self.tree.write().await;
        let user_key = format!("{} {}", AUTH_USERS_NAMESPACE, username);
        tree_guard.put_typed(&user_key, &user)?;

        info!("Password updated for user '{}'", username);
        Ok(())
    }

    pub async fn list_users(&self) -> Vec<String> {
        let mut tree_guard = self.tree.write().await;

        match tree_guard.scan_keys_by_prefix(AUTH_USERS_NAMESPACE.as_bytes()) {
            Ok(keys) => {
                let mut users = Vec::new();

                for key in keys {
                    if let Some(username) = self.extract_username_from_key(&key) {
                        if !users.contains(&username) {
                            users.push(username);
                        }
                    }
                }

                users.sort();
                users
            }
            Err(_) => Vec::new(),
        }
    }

    fn extract_username_from_key(&self, key: &[u8]) -> Option<String> {
        let key_str = String::from_utf8_lossy(key);
        if key_str.starts_with(AUTH_USERS_NAMESPACE) {
            let username_part = &key_str[AUTH_USERS_NAMESPACE.len()..];
            let username = username_part.trim();
            if !username.is_empty() {
                Some(username.to_string())
            } else {
                None
            }
        } else {
            None
        }
    }
}

impl Default for AuthStore {
    fn default() -> Self {
        panic!("AuthStore::default() shall not be used. Use AuthStore::new(tree) instead.");
    }
}

pub fn hash_password(password: &str) -> Result<String, AuthError> {
    let salt = SaltString::generate(&mut OsRng);
    let argon2 = Argon2::default();

    argon2
        .hash_password(password.as_bytes(), &salt)
        .map_err(|e| AuthError::PasswordHashError(e.to_string()))?
        .to_string()
        .parse()
        .map_err(|e| AuthError::PasswordHashError(format!("Hash parsing error: {}", e)))
}

pub fn verify_password(password: &str, hash: &str) -> Result<bool, AuthError> {
    let parsed_hash =
        PasswordHash::new(hash).map_err(|e| AuthError::PasswordHashError(e.to_string()))?;

    let argon2 = Argon2::default();
    Ok(argon2
        .verify_password(password.as_bytes(), &parsed_hash)
        .is_ok())
}

pub fn check_namespace_access(user: &AuthenticatedUser, namespace: &str) -> bool {
    user.namespaces.is_empty() || user.namespaces.contains(namespace)
}

pub fn extract_namespace(key: &[u8]) -> (String, Vec<u8>) {
    let key_str = String::from_utf8_lossy(key);

    if let Some(pos) = key_str.find(':') {
        let namespace = key_str[..pos].to_string();
        let rest = key[pos + 1..].to_vec();
        (namespace, rest)
    } else {
        ("default".to_string(), key.to_vec())
    }
}
