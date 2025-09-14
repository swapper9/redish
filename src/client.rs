#![cfg(feature = "server")]

use clap::Parser;
use log::info;
use std::io::{self, Write};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use crc32fast::Hasher;
use tokio_rustls::client;
use redish::tree::ServerCommand;

#[derive(Parser)]
#[command(name = "redish-client")]
#[command(about = "Redish database CLI client for user management")]
struct Args {
    #[arg(long, default_value = "127.0.0.1")]
    host: String,

    #[arg(long, default_value_t = 6330)]
    port: u16,
}

struct RedishClient {
    stream: TcpStream,
}

impl RedishClient {
    async fn connect(host: &str, port: u16) -> Result<Self, Box<dyn std::error::Error>> {
        let addr = format!("{}:{}", host, port);
        let stream = TcpStream::connect(&addr).await?;
        info!("Connected to Redish server at {}", addr);
        Ok(Self { stream })
    }

    async fn send_command(
        &mut self,
        command: u8,
        key: &[u8],
        value: &[u8],
        ttl_seconds: u64,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let key_len = key.len() as u32;
        let value_len = value.len() as u32;

        let checksum = self.calculate_checksum(key, value);

        let mut header = Vec::with_capacity(21);
        header.push(command);
        header.extend_from_slice(&key_len.to_be_bytes());
        header.extend_from_slice(&value_len.to_be_bytes());
        header.extend_from_slice(&ttl_seconds.to_be_bytes());
        header.extend_from_slice(&checksum.to_be_bytes());

        self.stream.write_all(&header).await?;

        if !key.is_empty() {
            self.stream.write_all(key).await?;
        }
        if !value.is_empty() {
            self.stream.write_all(value).await?;
        }

        self.stream.flush().await?;

        let mut response = Vec::new();
        let mut buffer = [0u8; 1024];

        loop {
            let bytes_read = self.stream.read(&mut buffer).await?;
            if bytes_read == 0 {
                break;
            }
            response.extend_from_slice(&buffer[..bytes_read]);

            if response.contains(&b'\n') {
                break;
            }
        }

        Ok(String::from_utf8_lossy(&response).to_string())
    }

    fn calculate_checksum(&self, key: &[u8], value: &[u8]) -> u32 {
        let mut hasher = Hasher::new();
        hasher.update(key);
        hasher.update(value);
        hasher.finalize()
    }

    async fn authenticate(&mut self, username: &str, password: &str) -> Result<bool, Box<dyn std::error::Error>> {
        let response = self.send_command(
            ServerCommand::Auth as u8,
            username.as_bytes(),
            password.as_bytes(),
            0,
        ).await?;

        Ok(response.trim() == "AUTH_SUCCESS")
    }

    async fn create_user(&mut self, username: &str, password: &str) -> Result<String, Box<dyn std::error::Error>> {
        let response = self.send_command(
            ServerCommand::CreateUser as u8,
            username.as_bytes(),
            password.as_bytes(),
            0,
        ).await?;
        Ok(response)
    }

    async fn delete_user(&mut self, username: &str) -> Result<String, Box<dyn std::error::Error>> {
        let response = self.send_command(
            ServerCommand::DeleteUser as u8,
            username.as_bytes(),
            &[],
            0,
        ).await?;
        Ok(response)
    }

    async fn list_users(&mut self) -> Result<String, Box<dyn std::error::Error>> {
        let response = self.send_command(
            ServerCommand::ListUsers as u8,
            &[],
            &[],
            0,
        ).await?;
        Ok(response)
    }

    async fn change_password(&mut self, target_user: &str, new_password: &str) -> Result<String, Box<dyn std::error::Error>> {
        let response = self.send_command(
            ServerCommand::ChangePassword as u8,
            target_user.as_bytes(),
            new_password.as_bytes(),
            0,
        ).await?;
        Ok(response)
    }

    async fn close(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        self.send_command(ServerCommand::Close as u8, &[], &[], 0).await?;
        Ok(())
    }
}

fn read_line(prompt: &str) -> String {
    print!("{}", prompt);
    io::stdout().flush().unwrap();

    let mut input = String::new();
    io::stdin().read_line(&mut input).unwrap();
    input.trim().to_string()
}

fn print_help() {
    println!("\n=== Redish command line interface commands ===");
    println!("  auth <username> <password>                    - Authenticate");
    println!("  create-user <username> <password>             - Create new user");
    println!("  delete-user <username>                        - Delete user");
    println!("  list-users                                    - List all users");
    println!("  change-password <target_user> <new_password>  - Change user password");
    println!("  change-password <target_user> <new_password>  - Change user password");
    println!("  ");
    println!("  help                                          - Show this help");
    println!("  \\q                                            - Quit");
    println!("============================\n");
}

async fn handle_command(client: &mut RedishClient, cmd_line: &str, is_authenticated: &mut bool) {
    let parts: Vec<&str> = cmd_line.trim().split_whitespace().collect();

    if parts.is_empty() {
        return;
    }

    if !*is_authenticated {
        match parts[0] {
            "help" => {
                print_help();
            }
            "auth" => {
                handle_auth_command(client, &parts, is_authenticated).await;
            }
            _ => {
                println!("❌ Authentication required. Use 'auth' command first.");
            }
        }
    } else {
        match parts[0] {
            "create-user" => {
                handle_create_user_command(client, &parts).await;
            }
            "delete-user" => {
                handle_delete_user_command(client, &parts).await;
            }
            "list-users" => {
                handle_list_users_command(client).await;
            }
            "change-password" => {
                handle_change_password_command(client, &parts).await;
            }
            "put" => {
                handle_put_command(client, &parts).await;
            }
            "get" => {
                handle_get_command(client, &parts).await;
            }
            "flush" => {
                handle_flush_command(client).await;
            }
            "clear-all" => {
                handle_clear_all_command(client).await;
            }
            "delete" => {
                handle_delete_command(client, &parts).await;
            }
            _ => {
                println!("❌ Unknown command: '{}'. Type 'help' for available commands.", parts[0]);
            }
        }
    }
}

async fn handle_auth_command(
    client: &mut RedishClient,
    parts: &[&str],
    is_authenticated: &mut bool,
) {
    if parts.len() != 3 {
        println!("❌ Usage: auth <username> <password>");
        return;
    }

    let username = parts[1];
    let password = parts[2];

    match client.authenticate(username, password).await {
        Ok(true) => {
            println!("✅ User '{}' authenticated successfully", username);
            *is_authenticated = true;
        }
        Ok(false) => {
            println!("❌ Authentication failed for user '{}'", username);
        }
        Err(e) => {
            println!("❌ Error: {}", e);
        }
    }
}

async fn handle_create_user_command(
    client: &mut RedishClient,
    parts: &[&str],
) {
    if parts.len() != 3 {
        println!("❌ Usage: create-user <username> <password>");
        return;
    }

    let username = parts[1];
    let password = parts[2];

    match client.create_user(username, password).await {
        Ok(response) => {
            let response = response.trim();
            if response == "USER_CREATED" {
                println!("✅ User '{}' created successfully", username);
            } else {
                println!("❌ User creation failed: {}", response);
            }
        }
        Err(e) => {
            println!("❌ Error: {}", e);
        }
    }
}

async fn handle_delete_user_command(
    client: &mut RedishClient,
    parts: &[&str],
) {
    if parts.len() != 2 {
        println!("❌ Usage: delete-user <username>");
        return;
    }

    let username = parts[1];

    match client.delete_user(username).await {
        Ok(response) => {
            let response = response.trim();
            if response == "USER_DELETED" {
                println!("✅ User '{}' deleted successfully", username);
            } else {
                println!("❌ User deletion failed: {}", response);
            }
        }
        Err(e) => {
            println!("❌ Error: {}", e);
        }
    }
}

async fn handle_list_users_command(
    client: &mut RedishClient,
) {
    match client.list_users().await {
        Ok(response) => {
            let response = response.trim();
            if response.starts_with("OK:") {
                let users_json = &response[3..];
                match serde_json::from_str::<Vec<String>>(users_json) {
                    Ok(users) => {
                        println!("📋 User list:");
                        for (i, user) in users.iter().enumerate() {
                            println!("  {}. {}", i + 1, user);
                        }
                        if users.is_empty() {
                            println!("  (empty)");
                        }
                    }
                    Err(e) => {
                        println!("❌ Failed to parse user list: {}", e);
                        println!("Server response: {}", users_json);
                    }
                }
            } else {
                println!("❌ Failed to get user list: {}", response);
            }
        }
        Err(e) => {
            println!("❌ Error: {}", e);
        }
    }
}

async fn handle_change_password_command(client: &mut RedishClient, parts: &[&str]) {
    if parts.len() != 3 {
        println!("❌ Usage: change-password <target_user> <new_password>");
        return;
    }

    let target_user = parts[1];
    let new_password = parts[2];

    match client.change_password(target_user, new_password).await {
        Ok(response) => {
            let response = response.trim();
            if response == "PASSWORD_CHANGED" {
                println!("✅ Password for user '{}' has been changed successfully", target_user);
            } else {
                println!("❌ Password change failed: {}", response);
            }
        }
        Err(e) => {
            println!("❌ Error: {}", e);
        }
    }
}

async fn handle_put_command(client: &mut RedishClient, parts: &[&str]) {
    if parts.len() < 3 {
        println!("❌ Usage: put <key> <value>");
        return;
    }
    let str_to_put = parts[2..].join(" ");

    send_generic_command(client,
                         ServerCommand::Put,
                         Some(parts[1].as_bytes()),
                         Some(str_to_put.as_bytes()),
                         0)
        .await;
}

async fn handle_get_command(client: &mut RedishClient, parts: &[&str]) {
    if parts.len() != 2 {
        println!("❌ Usage: get <key>");
        return;
    }
    send_generic_command(client,
                         ServerCommand::Get,
                         Some(parts[1].as_bytes()),
                         None,
                         0)
        .await;
}

async fn handle_flush_command(client: &mut RedishClient) {
    send_generic_command(client,
                         ServerCommand::Flush,
                         None,
                         None,
                         0)
        .await;
}

async fn handle_clear_all_command(client: &mut RedishClient) {
    send_generic_command(client,
                         ServerCommand::ClearAll,
                         None,
                         None,
                         0)
        .await;
}

async fn handle_delete_command(client: &mut RedishClient, parts: &[&str]) {
    if parts.len() != 2 {
        println!("❌ Usage: delete <key>");
        return;
    }
    send_generic_command(client,
                         ServerCommand::Delete,
                         Some(parts[1].as_bytes()),
                         None,
                         0)
        .await;
}

async fn send_generic_command(
    client: &mut RedishClient,
    command: ServerCommand,
    key: Option<&[u8]>,
    value: Option<&[u8]>,
    ttl: u64,
) {
    let key_bytes = key.unwrap_or(&[]);
    let value_bytes = value.unwrap_or(&[]);

    match client.send_command(command.to_u8(), key_bytes, value_bytes, ttl).await {
        Ok(res) => {println!("{}", res.trim())}
        Err(err) => {println!("❌ Error: {}", err)}
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    let mut client = RedishClient::connect(&args.host, args.port).await?;
    let mut is_authenticated = false;

    println!("=== Redish CLI Client ===");
    println!("Connected to {}:{}", args.host, args.port);
    println!("Type 'help' for available commands, '\\q' to quit\n");

    loop {
        let cmd_line = read_line("> ");

        if cmd_line == "\\q" {
            println!("Closing connection...");
            client.close().await?;
            println!("Goodbye!");
            break;
        }

        if cmd_line.is_empty() {
            continue;
        }

        handle_command(&mut client, &cmd_line, &mut is_authenticated).await;
    }

    Ok(())
}