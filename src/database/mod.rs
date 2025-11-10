// database/mod.rs
//! PostgreSQL Database Module for Bull-Trader Trading Platform
//! Production-ready database implementation with connection pooling, migrations, and optimized queries

pub mod config;
pub mod connection_pool;
pub mod data_access_layer;
pub mod migration;

use std::sync::Arc;
use sqlx::{PgPool, Row};
use tracing::{info, warn, error, debug};
use uuid::Uuid;
use chrono::{DateTime, Utc};

use crate::types::{Order, OrderSide, OrderStatus, OrderType, Position, Broker, CompanyInfo};

pub use config::DatabaseConfig;
pub use connection_pool::{DatabasePool, PostgreSqlOrderStorage, PostgreSqlPositionStorage, PostgreSqlCompanyStorage};
pub use data_access_layer::PostgreSqlDataAccessLayer;
pub use migration::DatabaseMigration;

/// Main database interface for the trading platform
pub struct TradingDatabase {
    pub pool: Arc<PgPool>,
    pub config: DatabaseConfig,
    pub order_storage: Arc<PostgreSqlOrderStorage>,
    pub position_storage: Arc<PostgreSqlPositionStorage>,
    pub company_storage: Arc<PostgreSqlCompanyStorage>,
    pub data_access_layer: Arc<PostgreSqlDataAccessLayer>,
}

impl TradingDatabase {
    /// Initialize the trading database with the provided configuration
    pub async fn new(config: DatabaseConfig) -> Result<Self, sqlx::Error> {
        // Validate configuration
        config.validate().map_err(|e| sqlx::Error::Configuration(e.into()))?;
        
        // Establish connection pool
        let pool = PgPool::connect_with(
            sqlx::postgres::PgConnectOptions::new()
                .host(&config.host)
                .port(config.port)
                .database(&config.database)
                .username(&config.username)
                .password(&config.password)
                .max_connections(config.max_connections)
                .min_connections(config.min_connections)
                .acquire_timeout(std::time::Duration::from_secs(config.connection_timeout))
                .idle_timeout(config.idle_timeout.map(std::time::Duration::from_secs))
                .max_lifetime(config.max_lifetime.map(std::time::Duration::from_secs))
        ).await?;
        
        info!("Connected to PostgreSQL database: {}", config.database);
        
        // Run migrations to ensure schema is up-to-date
        let migration = DatabaseMigration::new(pool.clone());
        migration.run_migrations().await?;
        
        // Create storage implementations
        let pool_arc = Arc::new(pool);
        let order_storage = Arc::new(PostgreSqlOrderStorage::new(pool_arc.clone()));
        let position_storage = Arc::new(PostgreSqlPositionStorage::new(pool_arc.clone()));
        let company_storage = Arc::new(PostgreSqlCompanyStorage::new(pool_arc.clone()));
        let data_access_layer = Arc::new(PostgreSqlDataAccessLayer::new(pool_arc.clone()));
        
        Ok(Self {
            pool: pool_arc,
            config,
            order_storage,
            position_storage,
            company_storage,
            data_access_layer,
        })
    }
    
    /// Test database connectivity
    pub async fn test_connection(&self) -> Result<bool, sqlx::Error> {
        sqlx::query("SELECT 1")
            .fetch_one(&*self.pool)
            .await?;
        
        info!("Database connectivity test successful");
        Ok(true)
    }
    
    /// Get database statistics
    pub async fn get_stats(&self) -> Result<DatabaseStats, sqlx::Error> {
        // Get table statistics
        let table_stats_query = r#"
            SELECT 
                schemaname,
                tablename,
                n_tup_ins,
                n_tup_upd,
                n_tup_del,
                n_tup_hot_upd,
                n_live_tup,
                n_dead_tup,
                last_vacuum,
                last_autovacuum,
                last_analyze,
                last_autoanalyze
            FROM pg_stat_user_tables
            WHERE tablename IN ('orders', 'positions', 'trades', 'market_data', 'users', 'companies')
        "#;
        
        let table_rows = sqlx::query(table_stats_query)
            .fetch_all(&*self.pool)
            .await?;
        
        let mut table_stats = Vec::new();
        for row in table_rows {
            table_stats.push(TableStat {
                schema: row.get("schemaname"),
                table: row.get("tablename"),
                inserts: row.get("n_tup_ins"),
                updates: row.get("n_tup_upd"),
                deletes: row.get("n_tup_del"),
                hot_updates: row.get("n_tup_hot_upd"),
                live_tuples: row.get("n_live_tup"),
                dead_tuples: row.get("n_dead_tup"),
                last_vacuum: row.get("last_vacuum"),
                last_autovacuum: row.get("last_autovacuum"),
                last_analyze: row.get("last_analyze"),
                last_autoanalyze: row.get("last_autoanalyze"),
            });
        }
        
        // Get connection pool stats
        let pool_stats = DatabasePoolStats {
            size: self.pool.size(),
            num_idle: self.pool.num_idle(),
        };
        
        Ok(DatabaseStats {
            table_stats,
            pool_stats,
            timestamp: Utc::now(),
        })
    }
    
    /// Run database maintenance operations
    pub async fn run_maintenance(&self) -> Result<(), sqlx::Error> {
        info!("Starting database maintenance operations");
        
        // Vacuum and analyze critical tables
        sqlx::query("VACUUM ANALYZE orders").execute(&*self.pool).await?;
        sqlx::query("VACUUM ANALYZE positions").execute(&*self.pool).await?;
        sqlx::query("VACUUM ANALYZE trades").execute(&*self.pool).await?;
        sqlx::query("VACUUM ANALYZE market_data").execute(&*self.pool).await?;
        sqlx::query("VACUUM ANALYZE users").execute(&*self.pool).await?;
        sqlx::query("VACUUM ANALYZE companies").execute(&*self.pool).await?;
        
        info!("Database maintenance completed successfully");
        Ok(())
    }
    
    /// Get the current database schema version
    pub async fn get_schema_version(&self) -> Result<String, sqlx::Error> {
        let row = sqlx::query(
            "SELECT version FROM migration_history ORDER BY version DESC LIMIT 1"
        )
        .fetch_optional(&*self.pool)
        .await?;
        
        match row {
            Some(row) => Ok(row.get("version")),
            None => Ok("000".to_string()), // No migrations applied yet
        }
    }
    
    /// Close the database connection
    pub async fn close(&self) {
        self.pool.close().await;
        info!("Database connection closed");
    }
}

#[derive(Debug)]
pub struct DatabaseStats {
    pub table_stats: Vec<TableStat>,
    pub pool_stats: DatabasePoolStats,
    pub timestamp: DateTime<Utc>,
}

#[derive(Debug)]
pub struct TableStat {
    pub schema: String,
    pub table: String,
    pub inserts: i64,
    pub updates: i64,
    pub deletes: i64,
    pub hot_updates: i64,
    pub live_tuples: i64,
    pub dead_tuples: i64,
    pub last_vacuum: Option<DateTime<Utc>>,
    pub last_autovacuum: Option<DateTime<Utc>>,
    pub last_analyze: Option<DateTime<Utc>>,
    pub last_autoanalyze: Option<DateTime<Utc>>,
}

#[derive(Debug)]
pub struct DatabasePoolStats {
    pub size: u32,
    pub num_idle: u32,
}

/// Helper function to create a new trading database instance
pub async fn create_trading_database(config: DatabaseConfig) -> Result<TradingDatabase, sqlx::Error> {
    TradingDatabase::new(config).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;

    #[tokio::test]
    async fn test_trading_database_creation() {
        let config = DatabaseConfig::from_env();

        match TradingDatabase::new(config).await {
            Ok(db) => {
                assert!(db.test_connection().await.unwrap());
                db.close().await;
            }
            Err(e) => {
                // Log the error and fail the test gracefully
                eprintln!("Failed to create trading database: {}", e);
                assert!(false, "Database creation should succeed but got error: {}", e);
            }
        }
    }
    
    #[tokio::test]
    async fn test_database_stats() {
        let config = DatabaseConfig::from_env();
        let db = TradingDatabase::new(config).await.unwrap();
        
        let stats = db.get_stats().await;
        assert!(stats.is_ok());
        
        db.close().await;
    }
}