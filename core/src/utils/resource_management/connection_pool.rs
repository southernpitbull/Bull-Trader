//! Connection Pool Management for MetaForge NYSE Integration Platform
//! 
//! This module implements connection pools for database and WebSocket connections
//! with proper resource management and cleanup to prevent resource leaks.

use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::{Mutex, Semaphore};
use std::time::{Duration, Instant};
use sqlx::{Pool, SqlitePool};
use tokio_tungstenite::tungstenite::Message;
use futures::{SinkExt, StreamExt};
use log::{error, warn, debug};

/// Configuration for connection pools
#[derive(Debug, Clone)]
pub struct ConnectionPoolConfig {
    pub max_connections: usize,
    pub min_connections: usize,
    pub connection_timeout: Duration,
    pub idle_timeout: Duration,
    pub health_check_interval: Duration,
}

impl Default for ConnectionPoolConfig {
    fn default() -> Self {
        Self {
            max_connections: 20,
            min_connections: 2,
            connection_timeout: Duration::from_secs(30),
            idle_timeout: Duration::from_secs(300), // 5 minutes
            health_check_interval: Duration::from_secs(60),
        }
    }
}

/// A pooled database connection that automatically returns to the pool when dropped
pub struct PooledDatabaseConnection {
    connection: Option<Pool<sqlx::Sqlite>>,
    pool: Arc<DatabaseConnectionPool>,
    created_at: Instant,
    last_used: Instant,
}

impl PooledDatabaseConnection {
    pub fn new(connection: Pool<sqlx::Sqlite>, pool: Arc<DatabaseConnectionPool>) -> Self {
        Self {
            connection: Some(connection),
            pool,
            created_at: Instant::now(),
            last_used: Instant::now(),
        }
    }

    pub fn get_connection(&mut self) -> &Pool<sqlx::Sqlite> {
        self.last_used = Instant::now();
        self.connection.as_ref().expect("Connection already returned to pool")
    }

    /// Explicitly return the connection to the pool
    pub fn return_to_pool(&mut self) -> Result<(), String> {
        if let Some(conn) = self.connection.take() {
            self.pool.return_connection(conn);
            Ok(())
        } else {
            Err("Connection already returned to pool".to_string())
        }
    }
}

impl Drop for PooledDatabaseConnection {
    fn drop(&mut self) {
        if let Some(connection) = self.connection.take() {
            self.pool.return_connection(connection);
        }
    }
}

/// Database connection pool with automatic resource management
pub struct DatabaseConnectionPool {
    connections: Mutex<VecDeque<Pool<sqlx::Sqlite>>>,
    config: ConnectionPoolConfig,
    semaphore: Arc<Semaphore>,
    created_connections: Mutex<usize>,
    /// Fallback queue for connections that couldn't be returned during Drop
    fallback_queue: Arc<Mutex<VecDeque<Pool<sqlx::Sqlite>>>>,
}

impl DatabaseConnectionPool {
    pub async fn new(config: ConnectionPoolConfig, database_url: &str) -> Result<Arc<Self>, String> {
        let pool = Arc::new(DatabaseConnectionPool {
            connections: Mutex::new(VecDeque::new()),
            config,
            semaphore: Arc::new(Semaphore::new(config.clone().max_connections)),
            created_connections: Mutex::new(0),
            fallback_queue: Arc::new(Mutex::new(VecDeque::new())),
        });

        // Pre-populate with minimum connections
        for _ in 0..pool.config.min_connections {
            let connection = Self::create_connection(database_url).await?;
            pool.connections.lock().await.push_back(connection);
            *pool.created_connections.lock().await += 1;
        }

        Ok(pool)
    }

    async fn create_connection(database_url: &str) -> Result<Pool<sqlx::Sqlite>, String> {
        sqlx::SqlitePool::connect(database_url)
            .await
            .map_err(|e| format!("Failed to create database connection: {}", e))
    }

    /// Acquire a connection from the pool with timeout support
    pub async fn acquire(&self) -> Result<PooledDatabaseConnection, String> {
        // Timeout for acquiring a connection
        let timeout_duration = self.config.connection_timeout;

        let acquire_future = async {
            let _permit = self.semaphore.acquire().await
                .map_err(|e| format!("Failed to acquire semaphore permit: {}", e))?;

            let mut connections = self.connections.lock().await;
            let connection = if let Some(conn) = connections.pop_front() {
                conn
            } else {
                // Create a new connection if we haven't exceeded the max
                if *self.created_connections.lock().await < self.config.max_connections {
                    *self.created_connections.lock().await += 1;
                    Self::create_connection("sqlite::memory:").await? // In real implementation, use actual DB URL
                } else {
                    return Err("Connection pool exhausted".to_string());
                }
            };
            drop(connections);

            Ok(PooledDatabaseConnection::new(connection, Arc::new(self.clone())))
        };

        tokio::time::timeout(timeout_duration, acquire_future)
            .await
            .map_err(|_| format!("Connection acquisition timed out after {:?}", timeout_duration))?
    }

    /// Return a connection to the pool
    /// Uses try_lock to prevent panicking in Drop trait
    fn return_connection(&self, connection: Pool<sqlx::Sqlite>) {
        // Try to acquire the lock without blocking
        match self.connections.try_lock() {
            Ok(mut connections) => {
                connections.push_back(connection);
                debug!("Successfully returned database connection to pool");
            }
            Err(_) => {
                // Lock is contested, use fallback queue
                warn!("Connection pool lock contested, using fallback queue for database connection");
                match self.fallback_queue.try_lock() {
                    Ok(mut fallback) => {
                        fallback.push_back(connection);
                        debug!("Database connection added to fallback queue");
                    }
                    Err(_) => {
                        // Both locks failed - this is very rare but possible
                        // Connection will be dropped and closed naturally by SQLx
                        error!("Failed to return database connection: both main and fallback queues locked. Connection will be closed.");
                    }
                }
            }
        }
    }

    /// Process fallback queue to move connections back to main pool
    /// Should be called periodically or when pool needs connections
    pub async fn process_fallback_queue(&self) -> Result<(), String> {
        let mut fallback = self.fallback_queue.lock().await;
        let mut main_pool = self.connections.lock().await;

        let count = fallback.len();
        if count > 0 {
            debug!("Processing {} connections from fallback queue", count);
            while let Some(conn) = fallback.pop_front() {
                main_pool.push_back(conn);
            }
        }

        Ok(())
    }

    /// Get pool statistics
    pub async fn stats(&self) -> ConnectionPoolStats {
        let connections = self.connections.lock().await;
        let created_connections = *self.created_connections.lock().await;
        
        ConnectionPoolStats {
            available_connections: connections.len(),
            total_created: created_connections,
            max_connections: self.config.max_connections,
            min_connections: self.config.min_connections,
        }
    }

    /// Clean up idle connections
    pub async fn cleanup_idle_connections(&self) -> Result<(), String> {
        let mut connections = self.connections.lock().await;
        let mut connections_to_remove = Vec::new();
        
        // In a real implementation, we would check if connections are idle beyond the timeout
        // For now, we'll just ensure we maintain the minimum number of connections
        while connections.len() > self.config.min_connections {
            if let Some(conn) = connections.pop_back() {
                connections_to_remove.push(conn);
            }
        }
        
        // In real implementation, we would properly close these connections
        drop(connections_to_remove);
        
        Ok(())
    }
}

impl Clone for DatabaseConnectionPool {
    fn clone(&self) -> Self {
        DatabaseConnectionPool {
            connections: Mutex::new(VecDeque::new()), // Empty connections for clone
            config: self.config.clone(),
            semaphore: Arc::clone(&self.semaphore),
            created_connections: Mutex::new(0), // Reset counter for clone
            fallback_queue: Arc::clone(&self.fallback_queue), // Share fallback queue
        }
    }
}

/// Statistics about the connection pool
#[derive(Debug, Clone)]
pub struct ConnectionPoolStats {
    pub available_connections: usize,
    pub total_created: usize,
    pub max_connections: usize,
    pub min_connections: usize,
}

/// WebSocket connection wrapper that handles proper cleanup
pub struct PooledWebSocketConnection {
    websocket: Option<tokio_tungstenite::WebSocketStream<tokio_tungstenite::tungstenite::protocol::WebSocketConfig>>,
    pool: Arc<WebSocketConnectionPool>,
    created_at: Instant,
    last_used: Instant,
}

impl PooledWebSocketConnection {
    pub fn new(
        websocket: tokio_tungstenite::WebSocketStream<tokio_tungstenite::tungstenite::protocol::WebSocketConfig>,
        pool: Arc<WebSocketConnectionPool>
    ) -> Self {
        Self {
            websocket: Some(websocket),
            pool,
            created_at: Instant::now(),
            last_used: Instant::now(),
        }
    }

    pub async fn send(&mut self, message: Message) -> Result<(), String> {
        if let Some(ws) = &mut self.websocket {
            ws.send(message).await
                .map_err(|e| format!("Failed to send WebSocket message: {}", e))?;
            self.last_used = Instant::now();
            Ok(())
        } else {
            Err("WebSocket connection already closed".to_string())
        }
    }

    pub async fn next(&mut self) -> Option<Result<Message, tokio_tungstenite::tungstenite::Error>> {
        if let Some(ws) = &mut self.websocket {
            self.last_used = Instant::now();
            ws.next().await
        } else {
            None
        }
    }

    /// Explicitly return the connection to the pool
    pub fn return_to_pool(&mut self) -> Result<(), String> {
        if let Some(ws) = self.websocket.take() {
            self.pool.return_connection(ws);
            Ok(())
        } else {
            Err("WebSocket connection already returned to pool".to_string())
        }
    }
}

impl Drop for PooledWebSocketConnection {
    fn drop(&mut self) {
        if let Some(ws) = self.websocket.take() {
            self.pool.return_connection(ws);
        }
    }
}

/// WebSocket connection pool with automatic resource management
pub struct WebSocketConnectionPool {
    connections: Mutex<VecDeque<tokio_tungstenite::WebSocketStream<tokio_tungstenite::tungstenite::protocol::WebSocketConfig>>>,
    config: ConnectionPoolConfig,
    semaphore: Arc<Semaphore>,
    created_connections: Mutex<usize>,
    /// Fallback queue for WebSocket connections that couldn't be returned during Drop
    fallback_queue: Arc<Mutex<VecDeque<tokio_tungstenite::WebSocketStream<tokio_tungstenite::tungstenite::protocol::WebSocketConfig>>>>,
}

impl WebSocketConnectionPool {
    pub fn new(config: ConnectionPoolConfig) -> Arc<Self> {
        let max_connections = config.max_connections;
        Arc::new(WebSocketConnectionPool {
            connections: Mutex::new(VecDeque::new()),
            config: config.clone(),
            semaphore: Arc::new(Semaphore::new(max_connections)),
            created_connections: Mutex::new(0),
            fallback_queue: Arc::new(Mutex::new(VecDeque::new())),
        })
    }

    /// Acquire a WebSocket connection from the pool
    pub async fn acquire(&self) -> Result<PooledWebSocketConnection, String> {
        let _permit = self.semaphore.acquire().await
            .map_err(|e| format!("Failed to acquire semaphore permit: {}", e))?;

        let mut connections = self.connections.lock().await;
        let websocket = if let Some(ws) = connections.pop_front() {
            ws
        } else {
            // In a real implementation, we would create a new WebSocket connection here
            // For now, we'll return an error since we can't create a real WebSocket without a URL
            return Err("No available WebSocket connections and creation not implemented".to_string());
        };
        drop(connections);

        Ok(PooledWebSocketConnection::new(websocket, Arc::new(self.clone())))
    }

    /// Return a WebSocket connection to the pool
    /// Uses try_lock to prevent panicking in Drop trait
    fn return_connection(&self, websocket: tokio_tungstenite::WebSocketStream<tokio_tungstenite::tungstenite::protocol::WebSocketConfig>) {
        // Try to acquire the lock without blocking
        match self.connections.try_lock() {
            Ok(mut connections) => {
                connections.push_back(websocket);
                debug!("Successfully returned WebSocket connection to pool");
            }
            Err(_) => {
                // Lock is contested, use fallback queue
                warn!("WebSocket pool lock contested, using fallback queue for WebSocket connection");
                match self.fallback_queue.try_lock() {
                    Ok(mut fallback) => {
                        fallback.push_back(websocket);
                        debug!("WebSocket connection added to fallback queue");
                    }
                    Err(_) => {
                        // Both locks failed - this is very rare but possible
                        // Connection will be dropped and closed naturally
                        error!("Failed to return WebSocket connection: both main and fallback queues locked. Connection will be closed.");
                    }
                }
            }
        }
    }

    /// Process fallback queue to move connections back to main pool
    /// Should be called periodically or when pool needs connections
    pub async fn process_fallback_queue(&self) -> Result<(), String> {
        let mut fallback = self.fallback_queue.lock().await;
        let mut main_pool = self.connections.lock().await;

        let count = fallback.len();
        if count > 0 {
            debug!("Processing {} WebSocket connections from fallback queue", count);
            while let Some(conn) = fallback.pop_front() {
                main_pool.push_back(conn);
            }
        }

        Ok(())
    }

    /// Get pool statistics
    pub async fn stats(&self) -> ConnectionPoolStats {
        let connections = self.connections.lock().await;
        let created_connections = *self.created_connections.lock().await;
        
        ConnectionPoolStats {
            available_connections: connections.len(),
            total_created: created_connections,
            max_connections: self.config.max_connections,
            min_connections: self.config.min_connections,
        }
    }

    /// Clean up idle connections
    pub async fn cleanup_idle_connections(&self) -> Result<(), String> {
        let mut connections = self.connections.lock().await;
        let mut connections_to_remove = Vec::new();
        
        // In a real implementation, we would check if connections are idle beyond the timeout
        // For now, we'll just ensure we maintain the minimum number of connections
        while connections.len() > self.config.min_connections {
            if let Some(conn) = connections.pop_back() {
                connections_to_remove.push(conn);
            }
        }
        
        // In real implementation, we would properly close these connections
        drop(connections_to_remove);
        
        Ok(())
    }
}

impl Clone for WebSocketConnectionPool {
    fn clone(&self) -> Self {
        WebSocketConnectionPool {
            connections: Mutex::new(VecDeque::new()), // Empty connections for clone
            config: self.config.clone(),
            semaphore: Arc::clone(&self.semaphore),
            created_connections: Mutex::new(0), // Reset counter for clone
            fallback_queue: Arc::clone(&self.fallback_queue), // Share fallback queue
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_database_connection_pool_creation() {
        let config = ConnectionPoolConfig::default();
        // Using an in-memory SQLite database for testing
        let pool = DatabaseConnectionPool::new(config, "sqlite::memory:").await.unwrap();
        
        let stats = pool.stats().await;
        assert_eq!(stats.available_connections, 2); // min_connections
        assert_eq!(stats.total_created, 2);
    }

    #[tokio::test]
    async fn test_websocket_connection_pool_creation() {
        let config = ConnectionPoolConfig::default();
        let pool = WebSocketConnectionPool::new(config);
        
        let stats = pool.stats().await;
        assert_eq!(stats.available_connections, 0);
        assert_eq!(stats.total_created, 0);
    }
}