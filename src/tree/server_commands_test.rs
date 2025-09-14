#![cfg(all(test, feature = "server"))]

use crate::auth::{AuthStore, Role, SafeAuthSessionStore, SafeTree};
use crate::tree::handle_connection;
use crate::tree::{
    ServerCommand, ServerSettings, Tree, ACCESS_DENIED_RESPONSE, AUTH_FAILED_RESPONSE,
    AUTH_REQUIRED_RESPONSE, AUTH_SUCCESS_RESPONSE, EXISTS_RESPONSE, NOT_EXISTS_RESPONSE, OK_PREFIX,
    OK_RESPONSE, USER_CREATED_RESPONSE, USER_DELETED_RESPONSE,
};
use crc32fast::Hasher;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;

// Вспомогательная структура для работы с протоколом Redish
struct TestClient {
    stream: TcpStream,
}

impl TestClient {
    async fn connect(address: &str) -> Self {
        let stream = TcpStream::connect(address).await.unwrap();
        Self { stream }
    }

    // Отправка команды серверу
    async fn send_command(
        &mut self,
        command: ServerCommand,
        key: &[u8],
        value: &[u8],
        ttl_seconds: u64,
    ) -> Vec<u8> {
        let key_len = key.len() as u32;
        let value_len = value.len() as u32;
        let checksum = self.calculate_checksum(key, value);

        // Формируем заголовок
        let mut header = Vec::with_capacity(21);
        header.push(command.to_u8());
        header.extend_from_slice(&key_len.to_be_bytes());
        header.extend_from_slice(&value_len.to_be_bytes());
        header.extend_from_slice(&ttl_seconds.to_be_bytes());
        header.extend_from_slice(&checksum.to_be_bytes());

        // Отправляем заголовок
        self.stream.write_all(&header).await.unwrap();

        // Отправляем ключ и значение, если они есть
        if !key.is_empty() {
            self.stream.write_all(key).await.unwrap();
        }
        if !value.is_empty() {
            self.stream.write_all(value).await.unwrap();
        }

        self.stream.flush().await.unwrap();

        // Получаем ответ
        let mut response = Vec::new();
        let mut buffer = [0u8; 1024];

        loop {
            let bytes_read = self.stream.read(&mut buffer).await.unwrap();
            if bytes_read == 0 {
                break;
            }
            response.extend_from_slice(&buffer[..bytes_read]);

            if response.contains(&b'\n') {
                break;
            }
        }

        response
    }

    fn calculate_checksum(&self, key: &[u8], value: &[u8]) -> u32 {
        let mut hasher = Hasher::new();
        hasher.update(key);
        hasher.update(value);
        hasher.finalize()
    }

    // Аутентификация на сервере
    async fn authenticate(&mut self, username: &str, password: &str) -> Vec<u8> {
        self.send_command(
            ServerCommand::Auth,
            username.as_bytes(),
            password.as_bytes(),
            0,
        )
        .await
    }

    // Создание пользователя
    async fn create_user(&mut self, username: &str, password: &str) -> Vec<u8> {
        self.send_command(
            ServerCommand::CreateUser,
            username.as_bytes(),
            password.as_bytes(),
            0,
        )
        .await
    }

    // Удаление пользователя
    async fn delete_user(&mut self, username: &str) -> Vec<u8> {
        self.send_command(ServerCommand::DeleteUser, username.as_bytes(), &[], 0)
            .await
    }

    // Получение списка пользователей
    async fn list_users(&mut self) -> Vec<u8> {
        self.send_command(ServerCommand::ListUsers, &[], &[], 0)
            .await
    }

    // Установка значения
    async fn put(&mut self, key: &[u8], value: &[u8]) -> Vec<u8> {
        self.send_command(ServerCommand::Put, key, value, 0).await
    }

    // Получение значения
    async fn get(&mut self, key: &[u8]) -> Vec<u8> {
        self.send_command(ServerCommand::Get, key, &[], 0).await
    }

    // Удаление ключа
    async fn delete(&mut self, key: &[u8]) -> Vec<u8> {
        self.send_command(ServerCommand::Delete, key, &[], 0).await
    }

    // Проверка существования ключа
    async fn exists(&mut self, key: &[u8]) -> Vec<u8> {
        self.send_command(ServerCommand::Exists, key, &[], 0).await
    }

    // Закрытие соединения
    async fn close(&mut self) -> Vec<u8> {
        self.send_command(ServerCommand::Close, &[], &[], 0).await
    }
}

// Вспомогательная функция для создания и запуска тестового сервера
async fn setup_test_server() -> (String, SafeTree, SafeAuthSessionStore) {
    // Создаем дерево для тестов
    let tree = Tree::new().unwrap();
    let safe_tree = Arc::new(RwLock::new(tree));

    // Создаем хранилище аутентификации
    let auth_store = AuthStore::new(safe_tree.clone());
    let safe_auth_store = Arc::new(RwLock::new(auth_store));

    // Создаем пользователей для тестов
    {
        let mut auth_guard = safe_auth_store.write().await;

        // Админ
        let admin_roles = [Role::Admin].iter().cloned().collect();
        let _ = auth_guard
            .add_user(
                "admin".to_string(),
                "admin_pass",
                admin_roles,
                HashSet::new(),
            )
            .await;

        // Пользователь с правами чтения/записи
        let writer_roles = [Role::ReadWrite].iter().cloned().collect();
        let _ = auth_guard
            .add_user(
                "writer".to_string(),
                "writer_pass",
                writer_roles,
                HashSet::new(),
            )
            .await;

        // Пользователь только с правами чтения
        let reader_roles = [Role::ReadOnly].iter().cloned().collect();
        let _ = auth_guard
            .add_user(
                "reader".to_string(),
                "reader_pass",
                reader_roles,
                HashSet::new(),
            )
            .await;
    }

    // Запускаем сервер на случайном порту
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_addr = format!("127.0.0.1:{}", addr.port());

    // Настройки сервера
    let server_settings = ServerSettings {
        read_timeout_seconds: 5,
        max_key_size: 1024 * 1024,
        max_value_size: 10 * 1024 * 1024,
    };

    // Запускаем обработку соединений в отдельной задаче
    let tree_clone = safe_tree.clone();
    let auth_store_clone = safe_auth_store.clone();
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    let tree = tree_clone.clone();
                    let auth_store = auth_store_clone.clone();

                    tokio::spawn(async move {
                        if let Err(e) =
                            handle_connection(stream, tree, auth_store, server_settings).await
                        {
                            eprintln!("Error handling connection: {}", e);
                        }
                    });
                }
                Err(e) => {
                    eprintln!("Error accepting connection: {}", e);
                    break;
                }
            }
        }
    });

    // Даем серверу время запуститься
    tokio::time::sleep(Duration::from_millis(100)).await;

    (server_addr, safe_tree, safe_auth_store)
}

#[tokio::test]
async fn test_authentication() {
    let (server_addr, _, _) = setup_test_server().await;

    let mut client = TestClient::connect(&server_addr).await;

    // Проверка успешной аутентификации
    let response = client.authenticate("admin", "admin_pass").await;
    assert_eq!(response, AUTH_SUCCESS_RESPONSE);

    // Проверка неудачной аутентификации
    let mut client2 = TestClient::connect(&server_addr).await;
    let response = client2.authenticate("admin", "wrong_password").await;
    assert_eq!(response, AUTH_FAILED_RESPONSE);

    // Закрываем соединения
    client.close().await;
    client2.close().await;
}

#[tokio::test]
async fn test_user_management() {
    let (server_addr, _, auth_store) = setup_test_server().await;

    // Подключаемся и аутентифицируемся как админ
    let mut client = TestClient::connect(&server_addr).await;
    client.authenticate("admin", "admin_pass").await;

    // Создаем нового пользователя
    let response = client.create_user("testuser", "testpass").await;
    assert_eq!(response, USER_CREATED_RESPONSE);

    // Проверяем, что пользователь создался
    let response = client.list_users().await;
    assert!(response.starts_with(OK_PREFIX));
    let users_json = String::from_utf8_lossy(&response[3..response.len() - 1]);
    assert!(users_json.contains("testuser"));

    // Удаляем пользователя
    let response = client.delete_user("testuser").await;
    assert_eq!(response, USER_DELETED_RESPONSE);

    // Проверяем, что пользователь удален
    let response = client.list_users().await;
    let users_json = String::from_utf8_lossy(&response[3..response.len() - 1]);
    assert!(!users_json.contains("testuser"));

    // Проверяем, что обычный пользователь не может создавать других пользователей
    let mut client2 = TestClient::connect(&server_addr).await;
    client2.authenticate("writer", "writer_pass").await;
    let response = client2.create_user("new_user", "new_pass").await;
    assert_eq!(response, ACCESS_DENIED_RESPONSE);

    client.close().await;
    client2.close().await;
}

#[tokio::test]
async fn test_data_operations() {
    let (server_addr, tree, _) = setup_test_server().await;

    // Подключаемся и аутентифицируемся как пользователь с правами записи
    let mut client = TestClient::connect(&server_addr).await;
    client.authenticate("writer", "writer_pass").await;

    // Записываем данные
    let response = client.put(b"test_key", b"test_value").await;
    assert_eq!(response, OK_RESPONSE);

    // Читаем данные
    let response = client.get(b"test_key").await;
    assert!(response.starts_with(OK_PREFIX));
    assert_eq!(&response[3..response.len() - 1], b"test_value");

    // Проверяем существование ключа
    let response = client.exists(b"test_key").await;
    assert_eq!(response, EXISTS_RESPONSE);

    // Удаляем ключ
    let response = client.delete(b"test_key").await;
    assert_eq!(response, OK_RESPONSE);

    // Проверяем, что ключ удален
    let response = client.get(b"test_key").await;
    assert_eq!(response, b"NOT_FOUND\n");
    let response = client.exists(b"test_key").await;
    assert_eq!(response, NOT_EXISTS_RESPONSE);

    // Проверяем работу с пользователем только для чтения
    let mut client2 = TestClient::connect(&server_addr).await;
    client2.authenticate("reader", "reader_pass").await;

    // Запись не должна быть разрешена
    let response = client2.put(b"reader_key", b"reader_value").await;
    assert_eq!(response, ACCESS_DENIED_RESPONSE);

    // Но запись через первого клиента должна работать
    let response = client.put(b"reader_test_key", b"reader_test_value").await;
    assert_eq!(response, OK_RESPONSE);

    // Чтение должно работать для обоих клиентов
    let response = client.get(b"reader_test_key").await;
    assert!(response.starts_with(OK_PREFIX));

    let response = client2.get(b"reader_test_key").await;
    assert!(response.starts_with(OK_PREFIX));

    client.close().await;
    client2.close().await;
}

#[tokio::test]
async fn test_authenticated_access() {
    let (server_addr, _, _) = setup_test_server().await;

    // Подключаемся без аутентификации
    let mut client = TestClient::connect(&server_addr).await;

    // Попытка выполнить операцию без аутентификации
    let response = client.get(b"some_key").await;
    assert_eq!(response, AUTH_REQUIRED_RESPONSE);

    let response = client.put(b"some_key", b"some_value").await;
    assert_eq!(response, AUTH_REQUIRED_RESPONSE);

    // Теперь аутентифицируемся и проверяем доступ
    let response = client.authenticate("writer", "writer_pass").await;
    assert_eq!(response, AUTH_SUCCESS_RESPONSE);

    // После аутентификации операции должны работать
    let response = client.put(b"after_auth_key", b"after_auth_value").await;
    assert_eq!(response, OK_RESPONSE);

    let response = client.get(b"after_auth_key").await;
    assert!(response.starts_with(OK_PREFIX));

    client.close().await;
}
