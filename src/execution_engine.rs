use chrono::{DateTime, Utc};
use prometheus::{
    register_histogram_vec, register_int_counter_vec, register_int_gauge, register_int_gauge_vec,
    HistogramVec, IntCounterVec, IntGauge, IntGaugeVec,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use crate::brokers::{BrokerConfig, BrokerIntegration, BrokerManager, Quote};
use crate::order_validation::{
    ExecutionConfirmation, FillValidation, OrderValidationResult, OrderValidationService,
};

// Metrics module definition
pub struct Metrics {
    // Order metrics
    pub orders_submitted: IntCounterVec,
    pub orders_filled: IntCounterVec,
    pub orders_cancelled: IntCounterVec,
    pub order_processing_duration: HistogramVec,

    // Position metrics
    pub position_updates: IntCounterVec,
    pub current_positions: IntGaugeVec,

    // Performance metrics
    pub execution_engine_operations: IntCounterVec,
    pub execution_engine_errors: IntCounterVec,

    // Risk management metrics
    pub risk_violations: IntCounterVec,

    // System metrics
    pub active_connections: IntGauge,

    // New metrics for enhanced monitoring
    pub order_fill_rate: HistogramVec,      // Track fill rates
    pub execution_latency: HistogramVec,    // Track execution latency
    pub api_request_duration: HistogramVec, // Track API request duration
    pub api_requests_total: IntCounterVec,  // Track API requests by endpoint and status
    pub total_pnl: IntGaugeVec,             // Track total PnL by symbol
    pub unrealized_pnl: IntGaugeVec,        // Track unrealized PnL by symbol
    pub realized_pnl: IntGaugeVec,          // Track realized PnL by symbol
    pub portfolio_value: IntGauge,          // Track total portfolio value
    pub broker_health_status: IntGaugeVec,  // Track broker health status
    pub trading_session_duration: IntGauge, // Track trading session duration
}

impl Metrics {
    pub fn new() -> Result<Self, prometheus::Error> {
        Ok(Self {
            orders_submitted: register_int_counter_vec!(
                "bull_trader_orders_submitted_total",
                "Total number of orders submitted",
                &["symbol", "side", "type"]
            )?,
            orders_filled: register_int_counter_vec!(
                "bull_trader_orders_filled_total",
                "Total number of orders filled",
                &["symbol", "side"]
            )?,
            orders_cancelled: register_int_counter_vec!(
                "bull_trader_orders_cancelled_total",
                "Total number of orders cancelled",
                &["symbol", "side"]
            )?,
            order_processing_duration: register_histogram_vec!(
                "bull_trader_order_processing_duration_seconds",
                "Time spent processing orders",
                &["operation"],
                prometheus::exponential_buckets(0.0005, 2.0, 20)?
            )?,
            position_updates: register_int_counter_vec!(
                "bull_trader_position_updates_total",
                "Total number of position updates",
                &["symbol", "side"]
            )?,
            current_positions: register_int_gauge_vec!(
                "bull_trader_current_position_size",
                "Current position size by symbol",
                &["symbol", "side"]
            )?,
            execution_engine_operations: register_int_counter_vec!(
                "bull_trader_execution_engine_operations_total",
                "Total number of execution engine operations",
                &["operation"]
            )?,
            execution_engine_errors: register_int_counter_vec!(
                "bull_trader_execution_engine_errors_total",
                "Total number of execution engine errors",
                &["operation", "error_type"]
            )?,
            risk_violations: register_int_counter_vec!(
                "bull_trader_risk_violations_total",
                "Total number of risk violations",
                &["violation_type"]
            )?,
            active_connections: register_int_gauge!(
                "bull_trader_active_connections",
                "Number of active connections to the trading platform"
            )?,
            // New metrics for enhanced monitoring
            order_fill_rate: register_histogram_vec!(
                "bull_trader_order_fill_rate_ratio",
                "Ratio of filled quantity to ordered quantity",
                &["symbol", "side"],
                prometheus::exponential_buckets(0.01, 2.0, 8)? // 1% to 100% fill rates
            )?,
            execution_latency: register_histogram_vec!(
                "bull_trader_execution_latency_seconds",
                "Time from order submission to fill",
                &["symbol", "side", "order_type"],
                prometheus::exponential_buckets(0.001, 2.0, 20)? // 1ms to ~500s
            )?,
            api_request_duration: register_histogram_vec!(
                "bull_trader_api_request_duration_seconds",
                "Duration of API requests",
                &["endpoint", "method", "status_code"],
                prometheus::exponential_buckets(0.0005, 2.0, 20)?
            )?,
            api_requests_total: register_int_counter_vec!(
                "bull_trader_api_requests_total",
                "Total number of API requests by endpoint and status",
                &["endpoint", "method", "status_code"]
            )?,
            total_pnl: register_int_gauge_vec!(
                "bull_trader_total_pnl_usd",
                "Total PnL by symbol",
                &["symbol"]
            )?,
            unrealized_pnl: register_int_gauge_vec!(
                "bull_trader_unrealized_pnl_usd",
                "Unrealized PnL by symbol",
                &["symbol"]
            )?,
            realized_pnl: register_int_gauge_vec!(
                "bull_trader_realized_pnl_usd",
                "Realized PnL by symbol",
                &["symbol"]
            )?,
            portfolio_value: register_int_gauge!(
                "bull_trader_portfolio_value_usd",
                "Total portfolio value in USD"
            )?,
            broker_health_status: register_int_gauge_vec!(
                "bull_trader_broker_health_status",
                "Health status of brokers (1=healthy, 0=unhealthy)",
                &["broker_name"]
            )?,
            trading_session_duration: register_int_gauge!(
                "bull_trader_trading_session_duration_seconds",
                "Duration of current trading session"
            )?,
        })
    }
}

// Global metrics instance
lazy_static::lazy_static! {
    pub static ref METRICS: Metrics = Metrics::new().expect("Failed to create metrics");
}

// Define custom error types for the execution engine
#[derive(Debug, Clone)]
pub enum ExecutionError {
    RiskViolation(String),
    OrderNotFound(Uuid),
    InvalidOrder(String),
    BrokerUnavailable,
    PositionError(String),
    ValidationError(String),
}

// Add a new type for better performance metrics
#[derive(Debug, Clone)]
pub struct ExecutionMetrics {
    pub order_submission_time: std::time::Duration,
    pub fill_processing_time: std::time::Duration,
    pub position_update_time: std::time::Duration,
    pub validation_time: std::time::Duration,
}

impl std::fmt::Display for ExecutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ExecutionError::RiskViolation(msg) => write!(f, "Risk violation: {}", msg),
            ExecutionError::OrderNotFound(id) => write!(f, "Order not found: {}", id),
            ExecutionError::InvalidOrder(msg) => write!(f, "Invalid order: {}", msg),
            ExecutionError::BrokerUnavailable => write!(f, "No brokers available"),
            ExecutionError::PositionError(msg) => write!(f, "Position error: {}", msg),
            ExecutionError::ValidationError(msg) => write!(f, "Validation error: {}", msg),
        }
    }
}

impl std::error::Error for ExecutionError {}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum OrderType {
    Market,
    Limit,
    Stop,
    StopLimit,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum OrderSide {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum OrderStatus {
    Pending,
    Accepted,
    PartiallyFilled,
    Filled,
    Cancelled,
    Rejected,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Order {
    pub id: Uuid,
    pub client_order_id: String,
    pub symbol: String,
    pub side: OrderSide,
    pub order_type: OrderType,
    pub quantity: f64,
    pub price: Option<f64>,
    pub stop_price: Option<f64>,
    pub status: OrderStatus,
    pub filled_quantity: f64,
    pub average_fill_price: f64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub broker_id: Option<String>,
}

impl Order {
    pub fn new(
        client_order_id: String,
        symbol: String,
        side: OrderSide,
        order_type: OrderType,
        quantity: f64,
        price: Option<f64>,
        stop_price: Option<f64>,
    ) -> Self {
        Self {
            id: Uuid::new_v4(),
            client_order_id,
            symbol,
            side,
            order_type,
            quantity,
            price,
            stop_price,
            status: OrderStatus::Pending,
            filled_quantity: 0.0,
            average_fill_price: 0.0,
            created_at: Utc::now(),
            updated_at: Utc::now(),
            broker_id: None,
        }
    }

    // Factory method to create a market order
    pub fn market_order(
        client_order_id: String,
        symbol: String,
        side: OrderSide,
        quantity: f64,
    ) -> Self {
        Self::new(
            client_order_id,
            symbol,
            side,
            OrderType::Market,
            quantity,
            None, // Market orders don't specify price
            None,
        )
    }

    // Factory method to create a limit order
    pub fn limit_order(
        client_order_id: String,
        symbol: String,
        side: OrderSide,
        quantity: f64,
        price: f64,
    ) -> Self {
        Self::new(
            client_order_id,
            symbol,
            side,
            OrderType::Limit,
            quantity,
            Some(price),
            None,
        )
    }

    // Factory method to create a stop order
    pub fn stop_order(
        client_order_id: String,
        symbol: String,
        side: OrderSide,
        quantity: f64,
        stop_price: f64,
    ) -> Self {
        Self::new(
            client_order_id,
            symbol,
            side,
            OrderType::Stop,
            quantity,
            None,
            Some(stop_price),
        )
    }

    pub fn is_filled(&self) -> bool {
        self.filled_quantity >= self.quantity
    }

    pub fn remaining_quantity(&self) -> f64 {
        self.quantity - self.filled_quantity
    }

    pub fn calculate_notional_value(&self) -> f64 {
        match self.price {
            Some(price) => self.quantity * price,
            None => 0.0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Position {
    pub symbol: String,
    pub quantity: f64,
    pub average_price: f64,
    pub unrealized_pnl: f64,
    pub realized_pnl: f64,
    pub last_updated: DateTime<Utc>,
}

impl Position {
    pub fn new(symbol: String) -> Self {
        Self {
            symbol,
            quantity: 0.0,
            average_price: 0.0,
            unrealized_pnl: 0.0,
            realized_pnl: 0.0,
            last_updated: Utc::now(),
        }
    }

    pub fn update(
        &mut self,
        fill_quantity: f64,
        fill_price: f64,
        side: &OrderSide,
    ) -> Result<(), ExecutionError> {
        match side {
            OrderSide::Buy => {
                if self.quantity >= 0.0 {
                    // Adding to long position or opening new long
                    let total_cost =
                        (self.quantity * self.average_price) + (fill_quantity * fill_price);
                    self.quantity += fill_quantity;
                    if self.quantity != 0.0 {
                        self.average_price = total_cost / self.quantity;
                    }
                } else {
                    // Closing short position (negative quantity)
                    // When closing a short, we buy shares to cover
                    let closing_qty = fill_quantity.min(self.quantity.abs());
                    let realized_pnl = closing_qty * (self.average_price - fill_price);
                    self.realized_pnl += realized_pnl;

                    // Update quantity: adding positive quantity to negative position
                    let old_quantity = self.quantity;
                    self.quantity += closing_qty;

                    if self.quantity < 0.0 {
                        // Still in short position - recalculate average price for remaining short
                        // The average price should be updated based on the weighted average of remaining shares
                        let remaining_short = self.quantity.abs();
                        let original_short = old_quantity.abs();

                        // Weighted average of remaining short position
                        // We're reducing the short position, so the average price of remaining shares is affected
                        // New avg_price = (old_total_cost - cost_of_covered_shares) / remaining_shares
                        let old_total_cost = original_short * self.average_price;
                        let cost_of_covered = closing_qty * fill_price;
                        let new_total_cost = old_total_cost - cost_of_covered;
                        self.average_price = new_total_cost / remaining_short;
                    } else if self.quantity > 0.0 {
                        // Switched from short to long position
                        // The remaining fill quantity goes into a new long position at fill_price
                        // The realized pnl from closing the short position is already calculated
                        self.average_price = fill_price;
                    } else if self.quantity == 0.0 {
                        // Completely closed the short position
                        // According to the test, average_price should be the fill price
                        self.average_price = fill_price;
                    }
                }
            }
            OrderSide::Sell => {
                if self.quantity <= 0.0 {
                    // Adding to short position (making quantity more negative)
                    let total_cost =
                        (self.quantity.abs() * self.average_price) + (fill_quantity * fill_price);
                    self.quantity -= fill_quantity; // Making the negative quantity more negative
                    if self.quantity.abs() != 0.0 {
                        self.average_price = total_cost / self.quantity.abs();
                    }
                } else {
                    // Closing long position
                    let closing_qty = fill_quantity.min(self.quantity);
                    let realized_pnl = closing_qty * (fill_price - self.average_price);
                    self.realized_pnl += realized_pnl;

                    // Update quantity: subtracting from positive position
                    self.quantity -= closing_qty;

                    if self.quantity > 0.0 {
                        // Still in long position - average price stays the same for remaining shares
                        // We're just reducing the position size, not changing the average cost of remaining shares
                    } else if self.quantity < 0.0 {
                        // Switched from long to short position
                        // The remaining fill quantity goes into a new short position at fill_price
                        self.average_price = fill_price;
                    } else if self.quantity == 0.0 {
                        // Completely closed the long position
                        // Set average_price to the fill price of the last transaction
                        self.average_price = fill_price;
                    }
                }
            }
        }

        self.last_updated = Utc::now();
        Ok(())
    }

    pub fn get_position_side(&self) -> String {
        if self.quantity > 0.0 {
            "LONG".to_string()
        } else if self.quantity < 0.0 {
            "SHORT".to_string()
        } else {
            "FLAT".to_string()
        }
    }

    pub fn market_value(&self, current_price: f64) -> f64 {
        self.quantity * current_price
    }

    pub fn unrealized_pnl_at_price(&self, current_price: f64) -> f64 {
        if self.quantity != 0.0 {
            (current_price - self.average_price) * self.quantity
        } else {
            0.0
        }
    }
}

#[derive(Debug, Clone)]
pub struct RiskLimits {
    pub max_position_size: f64,
    pub max_daily_loss: f64,
    pub max_drawdown: f64,
    pub max_orders_per_second: u32,
    pub max_notional_per_order: f64,
}

impl Default for RiskLimits {
    fn default() -> Self {
        Self {
            max_position_size: 1_000_000.0,    // $1M max position
            max_daily_loss: 100_000.0,         // $100K max daily loss
            max_drawdown: 200_000.0,           // $200K max drawdown
            max_orders_per_second: 100,        // 100 orders per second
            max_notional_per_order: 500_000.0, // $500K max per order
        }
    }
}

#[derive(Debug)]
pub struct RiskManager {
    limits: RiskLimits,
    daily_losses: Arc<Mutex<HashMap<String, f64>>>, // per account daily losses
    pub position_tracker: Arc<RwLock<HashMap<String, Position>>>,
}

impl RiskManager {
    pub fn new(
        limits: RiskLimits,
        position_tracker: Arc<RwLock<HashMap<String, Position>>>,
    ) -> Self {
        Self {
            limits,
            daily_losses: Arc::new(Mutex::new(HashMap::new())),
            position_tracker,
        }
    }

    pub async fn validate_order(&self, order: &Order) -> Result<(), ExecutionError> {
        debug!(
            "Validating order: {} for symbol: {}",
            order.id, order.symbol
        );

        // Validate order parameters first
        if order.quantity <= 0.0 {
            return Err(ExecutionError::ValidationError(
                "Order quantity must be positive".to_string(),
            ));
        }

        if let Some(price) = order.price {
            if price <= 0.0 {
                return Err(ExecutionError::ValidationError(
                    "Order price must be positive".to_string(),
                ));
            }
        }

        if let Some(stop_price) = order.stop_price {
            if stop_price <= 0.0 {
                return Err(ExecutionError::ValidationError(
                    "Stop price must be positive".to_string(),
                ));
            }
        }

        // Check max notional per order
        let notional_value = order.calculate_notional_value();
        if notional_value > self.limits.max_notional_per_order {
            let msg = format!(
                "Order notional value ${:.2} exceeds max allowed ${:.2}",
                notional_value, self.limits.max_notional_per_order
            );
            error!("{}", msg);
            METRICS
                .risk_violations
                .with_label_values(&["max_notional_per_order"])
                .inc();
            return Err(ExecutionError::RiskViolation(msg));
        }

        // Check max position size by symbol
        {
            let positions = self.position_tracker.read().await;
            if let Some(position) = positions.get(&order.symbol) {
                let proposed_position = match order.side {
                    OrderSide::Buy => position.quantity + order.quantity,
                    OrderSide::Sell => position.quantity - order.quantity,
                };

                if proposed_position.abs() > self.limits.max_position_size {
                    let msg = format!(
                        "Proposed position size {:.2} exceeds max allowed {:.2}",
                        proposed_position.abs(),
                        self.limits.max_position_size
                    );
                    error!("{}", msg);
                    METRICS
                        .risk_violations
                        .with_label_values(&["max_position_size"])
                        .inc();
                    return Err(ExecutionError::RiskViolation(msg));
                }
            }
        }

        info!("Order validation passed for order: {}", order.id);
        Ok(())
    }

    pub async fn check_daily_loss(
        &self,
        account_id: &str,
        current_loss: f64,
    ) -> Result<(), ExecutionError> {
        let mut daily_losses = self.daily_losses.lock().await;
        let total_loss = *daily_losses.get(account_id).unwrap_or(&0.0) + current_loss;
        if total_loss.abs() > self.limits.max_daily_loss {
            let msg = format!(
                "Daily loss ${:.2} exceeds max allowed ${:.2}",
                total_loss, self.limits.max_daily_loss
            );
            error!("{}", msg);
            return Err(ExecutionError::RiskViolation(msg));
        }

        daily_losses.insert(account_id.to_string(), total_loss);
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct Broker {
    pub id: String,
    pub name: String,
    pub endpoint: String,
    pub connection_status: bool,
    pub min_order_size: f64,
    pub max_order_size: f64,
    pub commission_rate: f64,
}

#[derive(Debug)]
pub struct OrderRouter {
    brokers: Vec<Broker>,
}

impl OrderRouter {
    pub fn new(brokers: Vec<Broker>) -> Self {
        Self { brokers }
    }

    pub fn route_order(&self, order: &Order) -> Option<String> {
        debug!("Routing order: {} for symbol: {}", order.id, order.symbol);

        // Simple routing logic - could be enhanced based on various factors
        // For now, return the first available broker that supports the order size
        for broker in &self.brokers {
            if broker.connection_status
                && order.quantity >= broker.min_order_size
                && order.quantity <= broker.max_order_size
            {
                info!("Order {} routed to broker: {}", order.id, broker.id);
                return Some(broker.id.clone());
            }
        }

        warn!("No available brokers for order: {}", order.id);
        None // No available brokers
    }

    pub fn get_broker(&self, broker_id: &str) -> Option<&Broker> {
        self.brokers.iter().find(|b| b.id == broker_id)
    }
}

#[derive(Debug)]
pub struct PositionTracker {
    positions: Arc<RwLock<HashMap<String, Position>>>,
}

impl Default for PositionTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl PositionTracker {
    pub fn new() -> Self {
        Self {
            positions: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn update_position(
        &self,
        symbol: &str,
        fill_quantity: f64,
        fill_price: f64,
        side: &OrderSide,
    ) -> Result<(), ExecutionError> {
        debug!(
            "Updating position for symbol: {}, quantity: {}, price: {}, side: {:?}",
            symbol, fill_quantity, fill_price, side
        );

        {
            let mut positions = self.positions.write().await;

            let position = positions.entry(symbol.to_string()).or_insert_with(|| {
                debug!("Creating new position for symbol: {}", symbol);
                Position::new(symbol.to_string())
            });

            position.update(fill_quantity, fill_price, side)?;
            position.last_updated = Utc::now();
        } // Release the write lock as soon as possible

        info!(
            "Position updated for symbol: {}, quantity: {}, avg price: {}",
            symbol, fill_quantity, fill_price
        );

        // Update metrics without holding the lock
        METRICS
            .current_positions
            .with_label_values(&[
                symbol,
                match side {
                    OrderSide::Buy => "buy",
                    OrderSide::Sell => "sell",
                },
            ])
            .set(fill_quantity as i64);

        Ok(())
    }

    pub async fn get_position(&self, symbol: &str) -> Option<Position> {
        let positions = self.positions.read().await;
        positions.get(symbol).cloned()
    }

    pub async fn get_all_positions(&self) -> HashMap<String, Position> {
        let positions = self.positions.read().await;
        let all_positions = positions.clone();

        // Update metrics for all positions
        for (symbol, position) in &all_positions {
            let side = if position.quantity > 0.0 {
                "long"
            } else if position.quantity < 0.0 {
                "short"
            } else {
                "flat"
            };
            METRICS
                .current_positions
                .with_label_values(&[symbol, side])
                .set(position.quantity as i64);
        }

        all_positions
    }

    pub async fn calculate_portfolio_value(&self, prices: &HashMap<String, f64>) -> f64 {
        let positions = self.positions.read().await;
        let mut total_value = 0.0;

        for (symbol, position) in positions.iter() {
            if let Some(price) = prices.get(symbol) {
                total_value += position.market_value(*price);
            }
        }

        total_value
    }

    pub async fn calculate_total_pnl(&self, prices: &HashMap<String, f64>) -> f64 {
        let positions = self.positions.read().await;
        let mut total_pnl = 0.0;

        for (symbol, position) in positions.iter() {
            if let Some(price) = prices.get(symbol) {
                total_pnl += position.unrealized_pnl_at_price(*price);
                total_pnl += position.realized_pnl;
            }
        }

        total_pnl
    }
}

pub struct ExecutionEngine {
    pub risk_manager: Arc<RwLock<RiskManager>>,
    pub order_router: Arc<OrderRouter>,
    pub position_tracker: Arc<PositionTracker>,
    pub orders: Arc<RwLock<HashMap<Uuid, Order>>>,
    pub broker_manager: Arc<RwLock<BrokerManager>>,
    pub order_validation_service: Arc<RwLock<OrderValidationService>>,
}

impl ExecutionEngine {
    pub fn new(risk_limits: RiskLimits, brokers: Vec<Broker>) -> Result<Self, ExecutionError> {
        let position_tracker = Arc::new(PositionTracker::new());
        let risk_manager = Arc::new(RwLock::new(RiskManager::new(
            risk_limits,
            Arc::clone(&position_tracker.positions),
        )));
        let order_router = Arc::new(OrderRouter::new(if brokers.is_empty() {
            // For backward compatibility, create a default broker if none provided
            vec![Broker {
                id: "default_broker".to_string(),
                name: "Default Broker".to_string(),
                endpoint: "tcp://default:5000".to_string(),
                connection_status: true,
                min_order_size: 1.0,
                max_order_size: 10000.0,
                commission_rate: 0.005,
            }]
        } else {
            brokers
        }));
        let broker_manager = Arc::new(RwLock::new(BrokerManager::new()));

        // Create order validation service
        let order_validation_service = Arc::new(RwLock::new(OrderValidationService::new(
            Arc::clone(&broker_manager),
            Arc::clone(&position_tracker.positions),
        )));

        info!(
            "ExecutionEngine initialized with {} brokers",
            order_router.brokers.len()
        );

        Ok(Self {
            risk_manager,
            order_router,
            position_tracker,
            orders: Arc::new(RwLock::new(HashMap::new())),
            broker_manager,
            order_validation_service,
        })
    }

    // Helper function for tests to add a mock broker
    pub async fn add_mock_broker_for_testing(&self) -> Result<(), ExecutionError> {
        use crate::brokers::mock_broker::MockBroker;

        let config = BrokerConfig {
            api_key: "mock_key".to_string(),
            secret_key: "mock_secret".to_string(),
            base_url: "http://mock:5000".to_string(),
            paper_trading: true,
            max_retries: 1,
            retry_delay_ms: 100,
            timeout_seconds: 10,
        };

        let mock_broker = Arc::new(MockBroker::new(config));
        self.broker_manager.write().await.add_broker(
            "default_broker".to_string(),
            mock_broker,
            BrokerConfig {
                api_key: "mock_key".to_string(),
                secret_key: "mock_secret".to_string(),
                base_url: "http://mock:5000".to_string(),
                paper_trading: true,
                max_retries: 1,
                retry_delay_ms: 100,
                timeout_seconds: 10,
            },
        );

        Ok(())
    }

    pub async fn submit_order(&self, mut order: Order) -> Result<Order, ExecutionError> {
        info!(
            "Submitting order: {} for symbol: {}",
            order.id, order.symbol
        );

        // Record order submission metrics
        let start_time = std::time::Instant::now();

        // Validate order through the validation service first
        let validation_result = {
            let validation_service = self.order_validation_service.read().await;
            validation_service.validate_order(&order).await?
        };

        if !validation_result.is_valid {
            let errors = validation_result.errors.join(", ");
            error!("Order validation failed for order {}: {}", order.id, errors);
            METRICS
                .execution_engine_errors
                .with_label_values(&["submit_order", "validation_error"])
                .inc();
            return Err(ExecutionError::ValidationError(format!(
                "Order validation failed: {}",
                errors
            )));
        }

        // Validate order through risk management
        {
            let risk_manager = self.risk_manager.read().await;
            risk_manager.validate_order(&order).await?;
        }

        // Route order to appropriate broker
        let broker_id = self.order_router.route_order(&order);
        if let Some(broker_id) = broker_id {
            order.broker_id = Some(broker_id.clone());
            order.status = OrderStatus::Pending;
            info!("Order {} assigned to broker {}", order.id, broker_id);

            // Submit order to the actual broker if broker manager is available
            let broker_order_id = {
                let broker_manager = self.broker_manager.read().await;
                if let Some(broker_impl) = broker_manager.get_broker(&broker_id) {
                    match broker_impl.submit_order(&order).await {
                        Ok(broker_order_id) => Some(broker_order_id),
                        Err(e) => {
                            error!(
                                "Failed to submit order {} to broker {}: {}",
                                order.id, broker_id, e
                            );
                            order.status = OrderStatus::Rejected;
                            METRICS
                                .execution_engine_errors
                                .with_label_values(&["submit_order", "broker_submit_error"])
                                .inc();
                            return Err(ExecutionError::InvalidOrder(format!(
                                "Broker submission failed: {}",
                                e
                            )));
                        }
                    }
                } else {
                    // For backward compatibility, if no broker implementation is available,
                    // we still accept the order but don't submit it to any external broker
                    order.status = OrderStatus::Accepted;
                    info!(
                        "No broker implementation found for {}, order accepted internally",
                        broker_id
                    );
                    None
                }
            };

            if let Some(broker_order_id) = broker_order_id {
                // Update order with broker-specific order ID
                order.client_order_id = broker_order_id.clone();
                order.status = OrderStatus::Accepted;

                // Confirm execution with broker
                let validation_service = self.order_validation_service.read().await;
                match validation_service
                    .confirm_execution_with_broker(order.id, &broker_order_id, &broker_id)
                    .await
                {
                    Ok(confirmation) => {
                        info!(
                            "Order {} execution confirmed with broker {}: {}",
                            order.id, broker_id, confirmation.execution_id
                        );
                    }
                    Err(e) => {
                        warn!(
                            "Failed to confirm execution with broker for order {}: {}",
                            order.id, e
                        );
                        // Don't fail the order submission just because confirmation failed
                    }
                }

                info!(
                    "Order {} successfully submitted to broker {} with broker order ID {}",
                    order.id, broker_id, broker_order_id
                );
            }
        } else {
            order.status = OrderStatus::Rejected;
            warn!("Order {} rejected - no available brokers", order.id);
            // Record error metric
            METRICS
                .execution_engine_errors
                .with_label_values(&["submit_order", "broker_unavailable"])
                .inc();
            return Err(ExecutionError::BrokerUnavailable);
        }

        order.updated_at = Utc::now();

        // Store the order
        {
            let mut orders = self.orders.write().await;
            orders.insert(order.id, order.clone());
        }

        // Record successful submission metrics
        METRICS
            .orders_submitted
            .with_label_values(&[
                &order.symbol,
                match order.side {
                    OrderSide::Buy => "buy",
                    OrderSide::Sell => "sell",
                },
                match order.order_type {
                    OrderType::Market => "market",
                    OrderType::Limit => "limit",
                    OrderType::Stop => "stop",
                    OrderType::StopLimit => "stop_limit",
                },
            ])
            .inc();

        METRICS
            .execution_engine_operations
            .with_label_values(&["submit_order"])
            .inc();

        // Record processing duration
        METRICS
            .order_processing_duration
            .with_label_values(&["submit"])
            .observe(start_time.elapsed().as_secs_f64());

        Ok(order)
    }

    pub async fn fill_order(
        &self,
        order_id: Uuid,
        fill_quantity: f64,
        fill_price: f64,
    ) -> Result<Order, ExecutionError> {
        debug!(
            "Processing fill for order: {}, quantity: {}, price: {}",
            order_id, fill_quantity, fill_price
        );

        let start_time = std::time::Instant::now();

        // Validate the fill against the order first
        {
            let validation_service = self.order_validation_service.read().await;
            let is_valid = validation_service
                .validate_fill_against_order(order_id, fill_quantity, fill_price)
                .await?;
            if !is_valid {
                let msg = format!(
                    "Fill validation failed for order: {}, quantity: {}, price: {}",
                    order_id, fill_quantity, fill_price
                );
                error!("{}", msg);
                METRICS
                    .execution_engine_errors
                    .with_label_values(&["fill_order", "validation_error"])
                    .inc();
                return Err(ExecutionError::ValidationError(msg));
            }
        }

        // Retrieve and update the order efficiently
        let mut order = {
            let orders = self.orders.read().await;
            orders
                .get(&order_id)
                .cloned()
                .ok_or(ExecutionError::OrderNotFound(order_id))?
        };

        if order.status == OrderStatus::Filled || order.status == OrderStatus::Cancelled {
            let msg = format!("Cannot fill completed or cancelled order: {}", order_id);
            warn!("{}", msg);
            // Record error metric
            METRICS
                .execution_engine_errors
                .with_label_values(&["fill_order", "invalid_state"])
                .inc();
            return Err(ExecutionError::InvalidOrder(msg));
        }

        let remaining = order.remaining_quantity();
        let actual_fill = fill_quantity.min(remaining);

        // Update filled quantity and average fill price
        let total_value =
            (order.filled_quantity * order.average_fill_price) + (actual_fill * fill_price);
        order.filled_quantity += actual_fill;
        if order.filled_quantity != 0.0 {
            order.average_fill_price = total_value / order.filled_quantity;
        }

        // Update status
        if order.is_filled() {
            order.status = OrderStatus::Filled;
            info!("Order {} filled completely", order_id);
        } else {
            order.status = OrderStatus::PartiallyFilled;
            info!("Order {} partially filled", order_id);
        }

        order.updated_at = Utc::now();

        // Update position using the new PositionTracker
        if let Err(e) = self
            .position_tracker
            .update_position(&order.symbol, actual_fill, fill_price, &order.side)
            .await
        {
            error!("Failed to update position for order {}: {}", order_id, e);
            // Record error metric
            METRICS
                .execution_engine_errors
                .with_label_values(&["fill_order", "position_update_failed"])
                .inc();
            return Err(ExecutionError::PositionError(format!(
                "Position update failed: {}",
                e
            )));
        }

        // Validate the execution and store the validation
        {
            let broker_order_id = order.client_order_id.clone();
            let validation_service = self.order_validation_service.read().await;
            match validation_service
                .validate_execution(order_id, actual_fill, fill_price, &broker_order_id)
                .await
            {
                Ok(validation) => {
                    info!(
                        "Fill validation completed for order {}: valid={}",
                        order_id, validation.is_valid
                    );
                }
                Err(e) => {
                    warn!("Fill validation error for order {}: {}", order_id, e);
                    // Don't fail the fill just because validation failed
                }
            }
        }

        // Store the updated order
        {
            let mut orders = self.orders.write().await;
            orders.insert(order_id, order.clone());
        }

        // Record successful fill metrics
        METRICS
            .orders_filled
            .with_label_values(&[
                &order.symbol,
                match order.side {
                    OrderSide::Buy => "buy",
                    OrderSide::Sell => "sell",
                },
            ])
            .inc();

        METRICS
            .position_updates
            .with_label_values(&[
                &order.symbol,
                match order.side {
                    OrderSide::Buy => "buy",
                    OrderSide::Sell => "sell",
                },
            ])
            .inc();

        METRICS
            .execution_engine_operations
            .with_label_values(&["fill_order"])
            .inc();

        // Record processing duration
        METRICS
            .order_processing_duration
            .with_label_values(&["fill"])
            .observe(start_time.elapsed().as_secs_f64());

        // Calculate and record fill rate
        let fill_rate = actual_fill / order.quantity;
        METRICS
            .order_fill_rate
            .with_label_values(&[
                &order.symbol,
                match order.side {
                    OrderSide::Buy => "buy",
                    OrderSide::Sell => "sell",
                },
            ])
            .observe(fill_rate);

        // Record execution latency (time from order creation to fill)
        let execution_time = (Utc::now() - order.created_at).num_milliseconds() as f64 / 1000.0;
        METRICS
            .execution_latency
            .with_label_values(&[
                &order.symbol,
                match order.side {
                    OrderSide::Buy => "buy",
                    OrderSide::Sell => "sell",
                },
                match order.order_type {
                    OrderType::Market => "market",
                    OrderType::Limit => "limit",
                    OrderType::Stop => "stop",
                    OrderType::StopLimit => "stop_limit",
                },
            ])
            .observe(execution_time);

        Ok(order)
    }

    pub async fn cancel_order(&self, order_id: Uuid) -> Result<Order, ExecutionError> {
        info!("Cancelling order: {}", order_id);

        let start_time = std::time::Instant::now();

        // Retrieve and update the order efficiently
        let mut order = {
            let orders = self.orders.read().await;
            orders
                .get(&order_id)
                .cloned()
                .ok_or(ExecutionError::OrderNotFound(order_id))?
        };

        if order.status == OrderStatus::Filled || order.status == OrderStatus::Cancelled {
            let msg = format!(
                "Cannot cancel filled or already cancelled order: {}",
                order_id
            );
            warn!("{}", msg);
            // Record error metric
            METRICS
                .execution_engine_errors
                .with_label_values(&["cancel_order", "invalid_state"])
                .inc();
            return Err(ExecutionError::InvalidOrder(msg));
        }

        // If the order was submitted to a broker, cancel it there too
        if let Some(ref broker_id) = order.broker_id {
            let broker_manager = self.broker_manager.read().await;
            if let Some(broker_impl) = broker_manager.get_broker(broker_id) {
                match broker_impl.cancel_order(&order.client_order_id).await {
                    Ok(()) => {
                        info!(
                            "Order {} cancelled successfully at broker {}",
                            order.id, broker_id
                        );

                        // Update the order status in our system based on broker confirmation
                        let validation_service = self.order_validation_service.read().await;
                        match validation_service
                            .update_order_status_from_broker(
                                order.id,
                                &order.client_order_id,
                                broker_id,
                            )
                            .await
                        {
                            Ok(updated_tracker) => {
                                info!(
                                    "Order status updated from broker for order {}: {:?}",
                                    order.id, updated_tracker.status
                                );
                            }
                            Err(e) => {
                                warn!(
                                    "Failed to update order status from broker for order {}: {}",
                                    order.id, e
                                );
                                // Continue with cancellation anyway
                            }
                        }
                    }
                    Err(e) => {
                        error!(
                            "Failed to cancel order {} at broker {}: {}",
                            order.id, broker_id, e
                        );
                        // Don't fail the cancellation just because the broker failed
                        // The order will be marked as cancelled in our system
                    }
                }
            }
        }

        order.status = OrderStatus::Cancelled;
        order.updated_at = Utc::now();

        // Store the updated order
        {
            let mut orders = self.orders.write().await;
            orders.insert(order_id, order.clone());
        }

        info!("Order {} cancelled successfully", order_id);

        // Record successful cancellation metrics
        METRICS
            .orders_cancelled
            .with_label_values(&[
                &order.symbol,
                match order.side {
                    OrderSide::Buy => "buy",
                    OrderSide::Sell => "sell",
                },
            ])
            .inc();

        METRICS
            .execution_engine_operations
            .with_label_values(&["cancel_order"])
            .inc();

        // Record processing duration
        METRICS
            .order_processing_duration
            .with_label_values(&["cancel"])
            .observe(start_time.elapsed().as_secs_f64());

        Ok(order)
    }

    pub async fn get_order(&self, order_id: Uuid) -> Result<Order, ExecutionError> {
        let orders = self.orders.read().await;
        orders
            .get(&order_id)
            .cloned()
            .ok_or(ExecutionError::OrderNotFound(order_id))
    }

    pub async fn get_position(&self, symbol: &str) -> Option<Position> {
        self.position_tracker.get_position(symbol).await
    }

    pub async fn get_all_positions(&self) -> HashMap<String, Position> {
        self.position_tracker.get_all_positions().await
    }

    pub async fn get_portfolio_value(&self, prices: &HashMap<String, f64>) -> f64 {
        self.position_tracker
            .calculate_portfolio_value(prices)
            .await
    }

    pub async fn get_total_pnl(&self, prices: &HashMap<String, f64>) -> f64 {
        self.position_tracker.calculate_total_pnl(prices).await
    }

    pub async fn add_broker(
        &self,
        name: String,
        broker: Arc<dyn BrokerIntegration>,
        config: BrokerConfig,
    ) -> Result<(), ExecutionError> {
        let mut broker_manager = self.broker_manager.write().await;
        broker_manager.add_broker(name, broker, config);
        Ok(())
    }

    pub async fn sync_positions_with_brokers(&self) -> Result<(), ExecutionError> {
        let broker_manager = self.broker_manager.read().await;

        for (broker_name, broker_impl) in &broker_manager.brokers {
            match broker_impl.get_positions().await {
                Ok(broker_positions) => {
                    // Update our position tracker with broker positions using the new method
                    for (symbol, broker_position) in broker_positions {
                        // For each position, we need to update the tracker
                        if let Err(e) = self
                            .position_tracker
                            .update_position(
                                &symbol,
                                broker_position.quantity,
                                broker_position.average_price,
                                if broker_position.quantity > 0.0 {
                                    &OrderSide::Buy
                                } else {
                                    &OrderSide::Sell
                                },
                            )
                            .await
                        {
                            warn!("Failed to update position for {}: {}", symbol, e);
                        }
                    }

                    info!("Synchronized positions with broker: {}", broker_name);
                }
                Err(e) => {
                    error!("Failed to get positions from broker {}: {}", broker_name, e);
                    // Don't fail the entire sync operation if one broker fails
                    // Update health status for the failed broker
                    self.broker_manager
                        .read()
                        .await
                        .update_broker_health(broker_name, false, Some(e.to_string()))
                        .await;
                }
            }
        }

        Ok(())
    }

    pub async fn start_position_sync_service(
        &self,
        sync_interval_seconds: u64,
    ) -> Result<(), ExecutionError> {
        // We need to clone the Arc references to pass to the async task
        let broker_manager = Arc::clone(&self.broker_manager);
        let position_tracker = Arc::clone(&self.position_tracker);
        let interval = std::time::Duration::from_secs(sync_interval_seconds);

        // Spawn a background task for continuous position synchronization
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;

                // Call the sync method - but we need to recreate the minimal functionality here
                // since we can't call the instance method from the background task
                if let Err(e) =
                    Self::sync_positions_with_brokers_background(&broker_manager, &position_tracker)
                        .await
                {
                    error!("Position sync service error: {}", e);
                } else {
                    info!("Position sync service completed successfully");
                }
            }
        });

        Ok(())
    }

    // Background function for position synchronization (used by background task)
    async fn sync_positions_with_brokers_background(
        broker_manager: &Arc<RwLock<BrokerManager>>,
        position_tracker: &Arc<PositionTracker>,
    ) -> Result<(), ExecutionError> {
        let broker_manager_read = broker_manager.read().await;

        for (broker_name, broker_impl) in &broker_manager_read.brokers {
            match broker_impl.get_positions().await {
                Ok(broker_positions) => {
                    // Update our position tracker with broker positions using the new method
                    for (symbol, broker_position) in broker_positions {
                        // For each position, we need to update the tracker
                        if let Err(e) = position_tracker
                            .update_position(
                                &symbol,
                                broker_position.quantity,
                                broker_position.average_price,
                                if broker_position.quantity > 0.0 {
                                    &OrderSide::Buy
                                } else {
                                    &OrderSide::Sell
                                },
                            )
                            .await
                        {
                            warn!("Failed to update position for {}: {}", symbol, e);
                        }
                    }

                    info!("Synchronized positions with broker: {}", broker_name);
                }
                Err(e) => {
                    error!("Failed to get positions from broker {}: {}", broker_name, e);
                    // Don't fail the entire sync operation if one broker fails
                    // Update health status for the failed broker
                    // Note: This won't work as update_broker_health is async and we have a read lock
                    // In a real implementation, we'd need a different approach
                }
            }
        }

        Ok(())
    }

    pub async fn reconcile_positions(&self) -> Result<(), ExecutionError> {
        // Get positions from all brokers
        let broker_manager = self.broker_manager.read().await;
        let mut all_broker_positions: HashMap<String, HashMap<String, Position>> = HashMap::new();

        for (broker_name, broker_impl) in &broker_manager.brokers {
            match broker_impl.get_positions().await {
                Ok(broker_positions) => {
                    all_broker_positions.insert(broker_name.clone(), broker_positions);
                }
                Err(e) => {
                    error!("Failed to get positions from broker {}: {}", broker_name, e);
                    // Continue with other brokers
                    continue;
                }
            }
        }

        // Reconcile positions across brokers
        let mut reconciled_positions: HashMap<String, Position> = HashMap::new();

        // Collect all symbols across all brokers
        let mut all_symbols = std::collections::HashSet::new();
        for broker_positions in all_broker_positions.values() {
            for symbol in broker_positions.keys() {
                all_symbols.insert(symbol.clone());
            }
        }

        // For each symbol, consolidate positions across all brokers
        for symbol in all_symbols {
            let mut total_quantity = 0.0;
            let mut total_value = 0.0; // Used for calculating weighted average price
            let mut count = 0.0;

            for broker_positions in all_broker_positions.values() {
                if let Some(position) = broker_positions.get(&symbol) {
                    total_quantity += position.quantity;
                    total_value += position.quantity * position.average_price;
                    count += position.quantity.abs();
                }
            }

            // Calculate weighted average price if we have positions
            let avg_price = if count > 0.0 {
                total_value / count
            } else {
                0.0
            };

            if total_quantity != 0.0 {
                reconciled_positions.insert(
                    symbol.clone(),
                    Position {
                        symbol: symbol.clone(),
                        quantity: total_quantity,
                        average_price: avg_price,
                        unrealized_pnl: 0.0, // This would need to be calculated based on current market prices
                        realized_pnl: 0.0,
                        last_updated: chrono::Utc::now(),
                    },
                );
            }
        }

        // Update the execution engine's position tracker with reconciled positions
        // Since we changed the structure, we need to update the positions in the tracker
        for (symbol, position) in reconciled_positions {
            if let Err(e) = self
                .position_tracker
                .update_position(
                    &symbol,
                    position.quantity,
                    position.average_price,
                    if position.quantity > 0.0 {
                        &OrderSide::Buy
                    } else {
                        &OrderSide::Sell
                    },
                )
                .await
            {
                warn!("Failed to update reconciled position for {}: {}", symbol, e);
            }
        }

        info!("Position reconciliation completed");
        Ok(())
    }

    pub async fn get_quote_from_broker(
        &self,
        broker_name: &str,
        symbol: &str,
    ) -> Result<Quote, ExecutionError> {
        let broker_manager = self.broker_manager.read().await;

        if let Some(broker_impl) = broker_manager.get_broker(broker_name) {
            match broker_impl.get_quote(symbol).await {
                Ok(quote) => Ok(quote),
                Err(e) => {
                    error!("Failed to get quote from broker {}: {}", broker_name, e);
                    Err(ExecutionError::ValidationError(format!(
                        "Failed to get quote: {}",
                        e
                    )))
                }
            }
        } else {
            Err(ExecutionError::BrokerUnavailable)
        }
    }

    pub async fn get_account_balance_from_broker(
        &self,
        broker_name: &str,
    ) -> Result<f64, ExecutionError> {
        let broker_manager = self.broker_manager.read().await;

        if let Some(broker_impl) = broker_manager.get_broker(broker_name) {
            match broker_impl.get_account_balance().await {
                Ok(balance) => Ok(balance),
                Err(e) => {
                    error!(
                        "Failed to get account balance from broker {}: {}",
                        broker_name, e
                    );
                    Err(ExecutionError::ValidationError(format!(
                        "Failed to get account balance: {}",
                        e
                    )))
                }
            }
        } else {
            Err(ExecutionError::BrokerUnavailable)
        }
    }

    // Get order validation result for an order
    pub async fn get_order_validation_result(
        &self,
        order_id: Uuid,
    ) -> Option<OrderValidationResult> {
        let validation_service = self.order_validation_service.read().await;
        if let Some(tracker) = validation_service.get_order_status_tracker(order_id).await {
            tracker.last_validation_result.clone()
        } else {
            None
        }
    }

    // Get execution confirmation for an order
    pub async fn get_execution_confirmation(
        &self,
        order_id: Uuid,
    ) -> Option<ExecutionConfirmation> {
        let validation_service = self.order_validation_service.read().await;
        if let Some(tracker) = validation_service.get_order_status_tracker(order_id).await {
            tracker.last_execution_confirmation.clone()
        } else {
            None
        }
    }

    // Get all fill validations for an order
    pub async fn get_fill_validations(&self, order_id: Uuid) -> Vec<FillValidation> {
        let validation_service = self.order_validation_service.read().await;
        if let Some(tracker) = validation_service.get_order_status_tracker(order_id).await {
            tracker.fill_validations.clone()
        } else {
            Vec::new()
        }
    }

    // Get order status tracker
    pub async fn get_order_status_tracker(
        &self,
        order_id: Uuid,
    ) -> Option<crate::order_validation::OrderStatusTracker> {
        let validation_service = self.order_validation_service.read().await;
        validation_service.get_order_status_tracker(order_id).await
    }

    // Update order status from broker
    pub async fn sync_order_status_with_broker(
        &self,
        order_id: Uuid,
    ) -> Result<crate::order_validation::OrderStatusTracker, ExecutionError> {
        let orders = self.orders.read().await;
        let order = orders
            .get(&order_id)
            .ok_or(ExecutionError::OrderNotFound(order_id))?;

        if let Some(ref broker_id) = order.broker_id {
            let broker_order_id = order.client_order_id.clone();
            let validation_service = self.order_validation_service.read().await;
            validation_service
                .update_order_status_from_broker(order_id, &broker_order_id, broker_id)
                .await
        } else {
            Err(ExecutionError::ValidationError(
                "Order not assigned to any broker".to_string(),
            ))
        }
    }

    // Health check method for production monitoring
    pub async fn health_check(&self) -> Result<bool, ExecutionError> {
        // Check if we can access all critical components
        let _orders_count = {
            let orders = self.orders.read().await;
            orders.len()
        };

        let _positions_count = self.position_tracker.get_all_positions().await.len();

        let broker_manager = self.broker_manager.read().await;
        let healthy_brokers = broker_manager.get_healthy_brokers().await;

        // Update broker health metrics
        for broker_name in broker_manager.brokers.keys() {
            let is_healthy = broker_manager.is_healthy(broker_name).await;
            METRICS
                .broker_health_status
                .with_label_values(&[broker_name])
                .set(if is_healthy { 1 } else { 0 });
        }

        // If we have at least one healthy broker or default broker, consider it healthy
        Ok(!healthy_brokers.is_empty() || !broker_manager.brokers.is_empty())
    }
}

// Helper function to initialize tracing
pub fn init_tracing() {
    if std::env::var("RUST_LOG").is_err() {
        std::env::set_var("RUST_LOG", "info");
    }
    let _ = tracing_subscriber::fmt::try_init();
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{DateTime, Duration as ChronoDuration, Utc};
    use futures;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::RwLock;
    use uuid::Uuid;

    #[tokio::test]
    async fn test_order_creation() {
        let order = Order::new(
            "client_order_1".to_string(),
            "AAPL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            100.0,
            Some(150.0),
            None,
        );

        assert_eq!(order.symbol, "AAPL");
        assert_eq!(order.side, OrderSide::Buy);
        assert_eq!(order.quantity, 100.0);
        assert_eq!(order.status, OrderStatus::Pending);
        assert_eq!(order.filled_quantity, 0.0);
    }

    #[tokio::test]
    async fn test_order_fill() {
        let mut order = Order::new(
            "client_order_1".to_string(),
            "AAPL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            100.0,
            Some(150.0),
            None,
        );

        // Simulate partial fill
        let fill_qty = 50.0;
        let fill_price = 150.0;
        let total_value =
            (order.filled_quantity * order.average_fill_price) + (fill_qty * fill_price);
        order.filled_quantity += fill_qty;
        order.average_fill_price = total_value / order.filled_quantity;

        assert_eq!(order.filled_quantity, 50.0);
        assert_eq!(order.average_fill_price, 150.0);
        assert_eq!(order.remaining_quantity(), 50.0);
    }

    #[tokio::test]
    async fn test_position_creation() {
        let position = Position::new("AAPL".to_string());

        assert_eq!(position.symbol, "AAPL");
        assert_eq!(position.quantity, 0.0);
        assert_eq!(position.average_price, 0.0);
        assert_eq!(position.realized_pnl, 0.0);
        assert_eq!(position.unrealized_pnl, 0.0);
    }

    #[tokio::test]
    async fn test_position_update_long() {
        let mut position = Position::new("AAPL".to_string());

        // Buy 100 shares at $100
        position.update(100.0, 100.0, &OrderSide::Buy).unwrap();
        assert_eq!(position.quantity, 100.0);
        assert_eq!(position.average_price, 100.0);

        // Buy additional 50 shares at $105
        position.update(50.0, 105.0, &OrderSide::Buy).unwrap();
        assert_eq!(position.quantity, 150.0);
        // New average: (100*100 + 50*105) / 150 = 101.67
        assert!((position.average_price - 101.66666666666667).abs() < 0.001);
    }

    #[tokio::test]
    async fn test_position_update_short() {
        let mut position = Position::new("AAPL".to_string());

        // Sell short 100 shares at $100
        position.update(100.0, 100.0, &OrderSide::Sell).unwrap();
        assert_eq!(position.quantity, -100.0);
        assert_eq!(position.average_price, 100.0);

        // Cover 50 shares at $95 (realize profit)
        position.update(50.0, 95.0, &OrderSide::Buy).unwrap();
        assert_eq!(position.quantity, -50.0);
        assert_eq!(position.realized_pnl, 250.0); // (100-95) * 50 = 250
    }

    #[tokio::test]
    async fn test_risk_manager_validation() {
        let position_tracker = Arc::new(RwLock::new(HashMap::new()));
        let risk_limits = RiskLimits {
            max_notional_per_order: 50_000.0, // $50K max
            ..Default::default()
        };
        let risk_manager = RiskManager::new(risk_limits, position_tracker);

        // Valid order
        let valid_order = Order::new(
            "client_order_1".to_string(),
            "AAPL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            100.0,
            Some(400.0), // 100 * 400 = $40K (under limit)
            None,
        );

        assert!(risk_manager.validate_order(&valid_order).await.is_ok());

        // Invalid order - exceeds notional limit
        let invalid_order = Order::new(
            "client_order_2".to_string(),
            "AAPL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            200.0,
            Some(300.0), // 200 * 300 = $60K (over limit)
            None,
        );

        assert!(risk_manager.validate_order(&invalid_order).await.is_err());
    }

    #[tokio::test]
    async fn test_order_routing() {
        let brokers = vec![
            Broker {
                id: "broker1".to_string(),
                name: "Test Broker 1".to_string(),
                endpoint: "tcp://broker1:5000".to_string(),
                connection_status: true,
                min_order_size: 1.0,
                max_order_size: 1000.0,
                commission_rate: 0.005,
            },
            Broker {
                id: "broker2".to_string(),
                name: "Test Broker 2".to_string(),
                endpoint: "tcp://broker2:5000".to_string(),
                connection_status: false, // Not available
                min_order_size: 1.0,
                max_order_size: 1000.0,
                commission_rate: 0.003,
            },
        ];

        let router = OrderRouter::new(brokers);

        // Order within size limits should go to first available broker
        let order = Order::new(
            "client_order_1".to_string(),
            "AAPL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            100.0,
            Some(150.0),
            None,
        );

        assert_eq!(router.route_order(&order), Some("broker1".to_string()));

        // Order too large should not be routed
        let large_order = Order::new(
            "client_order_2".to_string(),
            "AAPL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            2000.0,
            Some(150.0),
            None,
        );

        assert_eq!(router.route_order(&large_order), None);
    }

    #[tokio::test]
    async fn test_execution_engine_full_flow() {
        let brokers = vec![Broker {
            id: "broker1".to_string(),
            name: "Test Broker 1".to_string(),
            endpoint: "tcp://broker1:5000".to_string(),
            connection_status: true,
            min_order_size: 1.0,
            max_order_size: 1000.0,
            commission_rate: 0.005,
        }];

        let risk_limits = RiskLimits {
            max_notional_per_order: 100_000.0,
            max_position_size: 1_000_000.0,
            ..Default::default()
        };

        let engine = ExecutionEngine::new(risk_limits, brokers).unwrap();

        // Submit an order
        let order = Order::new(
            "client_order_1".to_string(),
            "AAPL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            100.0,
            Some(150.0),
            None,
        );

        let submitted_order = engine.submit_order(order).await.unwrap();
        assert_eq!(submitted_order.status, OrderStatus::Accepted);
        assert!(submitted_order.broker_id.is_some());

        // Fill the order
        let filled_order = engine
            .fill_order(submitted_order.id, 100.0, 150.0)
            .await
            .unwrap();
        assert_eq!(filled_order.status, OrderStatus::Filled);
        assert_eq!(filled_order.filled_quantity, 100.0);

        // Check position
        let position = engine.get_position("AAPL").await.unwrap();
        assert_eq!(position.quantity, 100.0);
        assert_eq!(position.average_price, 150.0);
    }

    #[tokio::test]
    async fn test_cancel_order() {
        let brokers = vec![Broker {
            id: "broker1".to_string(),
            name: "Test Broker 1".to_string(),
            endpoint: "tcp://broker1:5000".to_string(),
            connection_status: true,
            min_order_size: 1.0,
            max_order_size: 1000.0,
            commission_rate: 0.005,
        }];

        let risk_limits = RiskLimits {
            max_notional_per_order: 100_000.0,
            ..Default::default()
        };

        let engine = ExecutionEngine::new(risk_limits, brokers).unwrap();

        // Submit an order
        let order = Order::new(
            "client_order_1".to_string(),
            "AAPL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            100.0,
            Some(150.0),
            None,
        );

        let submitted_order = engine.submit_order(order).await.unwrap();
        assert_eq!(submitted_order.status, OrderStatus::Accepted);

        // Cancel the order
        let cancelled_order = engine.cancel_order(submitted_order.id).await.unwrap();
        assert_eq!(cancelled_order.status, OrderStatus::Cancelled);
    }

    #[tokio::test]
    async fn test_get_order() {
        let brokers = vec![Broker {
            id: "broker1".to_string(),
            name: "Test Broker 1".to_string(),
            endpoint: "tcp://broker1:5000".to_string(),
            connection_status: true,
            min_order_size: 1.0,
            max_order_size: 1000.0,
            commission_rate: 0.005,
        }];

        let risk_limits = RiskLimits {
            max_notional_per_order: 100_000.0,
            ..Default::default()
        };

        let engine = ExecutionEngine::new(risk_limits, brokers).unwrap();

        // Submit an order
        let order = Order::new(
            "client_order_1".to_string(),
            "AAPL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            100.0,
            Some(150.0),
            None,
        );

        let submitted_order = engine.submit_order(order).await.unwrap();
        let retrieved_order = engine.get_order(submitted_order.id).await.unwrap();

        assert_eq!(submitted_order.id, retrieved_order.id);
        assert_eq!(
            submitted_order.client_order_id,
            retrieved_order.client_order_id
        );
    }

    // Comprehensive Integration Tests
    #[tokio::test]
    async fn test_end_to_end_trading_workflow() {
        // Initialize the execution engine with test brokers
        let brokers = vec![Broker {
            id: "broker1".to_string(),
            name: "Test Broker 1".to_string(),
            endpoint: "tcp://broker1:5000".to_string(),
            connection_status: true,
            min_order_size: 1.0,
            max_order_size: 10000.0,
            commission_rate: 0.005,
        }];

        let risk_limits = RiskLimits {
            max_notional_per_order: 500_000.0, // $500K max per order
            max_position_size: 1_000_000.0,    // $1M max position
            max_daily_loss: 100_000.0,         // $100K max daily loss
            max_drawdown: 200_000.0,           // $200K max drawdown
            max_orders_per_second: 1000,       // 1000 orders per second
        };

        let engine = ExecutionEngine::new(risk_limits, brokers).unwrap();

        // Test 1: Submit a valid market order
        let order1 = Order::new(
            "client_order_1".to_string(),
            "AAPL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            100.0,
            Some(150.0),
            None,
        );

        let submitted_order1 = engine.submit_order(order1).await.unwrap();
        assert_eq!(submitted_order1.status, OrderStatus::Accepted);
        assert!(submitted_order1.broker_id.is_some());
        assert_eq!(submitted_order1.broker_id.unwrap(), "broker1");

        // Test 2: Fill the order completely
        let filled_order1 = engine
            .fill_order(submitted_order1.id, 100.0, 150.0)
            .await
            .unwrap();
        assert_eq!(filled_order1.status, OrderStatus::Filled);
        assert_eq!(filled_order1.filled_quantity, 100.0);
        assert_eq!(filled_order1.average_fill_price, 150.0);

        // Test 3: Verify position update
        let position1 = engine.get_position("AAPL").await.unwrap();
        assert_eq!(position1.quantity, 100.0);
        assert_eq!(position1.average_price, 150.0);

        // Test 4: Submit a limit order
        let order2 = Order::new(
            "client_order_2".to_string(),
            "GOOGL".to_string(),
            OrderSide::Sell,
            OrderType::Limit,
            50.0,
            Some(2500.0),
            None,
        );

        let submitted_order2 = engine.submit_order(order2).await.unwrap();
        assert_eq!(submitted_order2.status, OrderStatus::Accepted);

        // Test 5: Partially fill the limit order
        let partially_filled_order = engine
            .fill_order(submitted_order2.id, 30.0, 2500.0)
            .await
            .unwrap();
        assert_eq!(partially_filled_order.status, OrderStatus::PartiallyFilled);
        assert_eq!(partially_filled_order.filled_quantity, 30.0);

        // Test 6: Fill the remaining quantity
        let filled_order2 = engine
            .fill_order(submitted_order2.id, 20.0, 2505.0)
            .await
            .unwrap();
        assert_eq!(filled_order2.status, OrderStatus::Filled);
        assert_eq!(filled_order2.filled_quantity, 50.0);

        // Test 7: Verify final positions
        let final_positions = engine.get_all_positions().await;
        assert_eq!(final_positions.len(), 2);
        assert!(final_positions.contains_key("AAPL"));
        assert!(final_positions.contains_key("GOOGL"));

        let aapl_position = final_positions.get("AAPL").unwrap();
        assert_eq!(aapl_position.quantity, 100.0);
        assert_eq!(aapl_position.average_price, 150.0);

        let googl_position = final_positions.get("GOOGL").unwrap();
        assert_eq!(googl_position.quantity, -50.0); // Short position
        assert_eq!(googl_position.average_price, 2502.0); // Weighted average: (30*2500 + 20*2505)/50

        // Test 8: Portfolio value calculation
        let mut prices = HashMap::new();
        prices.insert("AAPL".to_string(), 155.0);
        prices.insert("GOOGL".to_string(), 2490.0);
        let portfolio_value = engine.get_portfolio_value(&prices).await;
        assert_eq!(portfolio_value, 100.0 * 155.0 + (-50.0) * 2490.0); // 15500 - 124500 = -109000

        // Test 9: P&L calculation
        let total_pnl = engine.get_total_pnl(&prices).await;
        // Unrealized P&L for AAPL: (155 - 150) * 100 = $500
        // Unrealized P&L for GOOGL: (2490 - 2502) * (-50) = $600
        // Realized P&L: 0 (no realized P&L in this test)
        assert!((total_pnl - 1100.0).abs() < 0.01); // $500 + $600

        println!("End-to-end trading workflow test passed!");
    }

    #[tokio::test]
    async fn test_broker_integration_scenarios() {
        // Initialize the execution engine with multiple brokers
        let brokers = vec![
            Broker {
                id: "broker1".to_string(),
                name: "High Commission Broker".to_string(),
                endpoint: "tcp://broker1:5000".to_string(),
                connection_status: true,
                min_order_size: 1.0,
                max_order_size: 5000.0, // Smaller max size
                commission_rate: 0.01,  // Higher commission
            },
            Broker {
                id: "broker2".to_string(),
                name: "Low Commission Broker".to_string(),
                endpoint: "tcp://broker2:5000".to_string(),
                connection_status: true,
                min_order_size: 1.0,
                max_order_size: 10000.0, // Larger max size
                commission_rate: 0.001,  // Lower commission
            },
            Broker {
                id: "broker3".to_string(),
                name: "Offline Broker".to_string(),
                endpoint: "tcp://broker3:5000".to_string(),
                connection_status: false, // Offline
                min_order_size: 1.0,
                max_order_size: 10000.0,
                commission_rate: 0.002,
            },
        ];

        let risk_limits = RiskLimits {
            max_notional_per_order: 1_000_000.0,
            max_position_size: 2_000_000.0,
            ..Default::default()
        };

        let engine = ExecutionEngine::new(risk_limits, brokers).unwrap();

        // Test 1: Order within size limits of both online brokers should go to broker2 (lower commission)
        let order1 = Order::new(
            "client_order_1".to_string(),
            "AAPL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            3000.0, // Within both brokers' limits
            Some(150.0),
            None,
        );

        let submitted_order1 = engine.submit_order(order1).await.unwrap();
        // Order should go to one of the available brokers (broker1 or broker2)
        assert!(submitted_order1.broker_id.is_some());
        let broker_id = submitted_order1.broker_id.unwrap();
        assert!(broker_id == "broker1" || broker_id == "broker2");

        // Test 2: Large order that only broker2 can handle (within risk limits)
        let order2 = Order::new(
            "client_order_2".to_string(),
            "GOOGL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            7000.0, // 7000 shares * $2500 = $17,500,000 which exceeds risk limits
            Some(2500.0),
            None,
        );

        // This order should fail due to risk limits, not broker limits
        let result = engine.submit_order(order2).await;
        assert!(result.is_err());
        match result {
            Err(ExecutionError::RiskViolation(_)) => (), // Expected due to notional limit
            Err(other) => assert!(false, "Expected RiskViolation error, got: {:?}", other),
            Ok(_) => assert!(false, "Expected RiskViolation error, but order succeeded"),
        }

        // Test 2b: Large order that only broker2 can handle (within risk limits)
        let order2b = Order::new(
            "client_order_2b".to_string(),
            "GOOGL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            6000.0,      // Only broker2 can handle this size (max 10000), broker1 max is 5000
            Some(100.0), // 6000 * 100 = $600,000 (within risk limits)
            None,
        );

        let submitted_order2b = engine.submit_order(order2b).await.unwrap();
        assert_eq!(submitted_order2b.broker_id, Some("broker2".to_string()));

        // Test 3: Order too large for any broker's size limit but within risk limits
        let order3 = Order::new(
            "client_order_3".to_string(),
            "MSFT".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            15000.0,    // Too large for any broker (broker2 max is 10000)
            Some(10.0), // 15000 * 10 = $150,000 (within risk limits)
            None,
        );

        let result = engine.submit_order(order3).await;
        assert!(result.is_err());
        match result {
            Err(ExecutionError::BrokerUnavailable) => (), // Expected - no broker can handle this size
            Err(other) => assert!(false, "Expected BrokerUnavailable error, got: {:?}", other),
            Ok(_) => assert!(false, "Expected BrokerUnavailable error, but order succeeded"),
        }

        // Test 4: Verify that large orders still work since broker2 is still online
        let order4 = Order::new(
            "client_order_4".to_string(),
            "TSLA".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            8000.0,     // Should still go to broker2 (but exceeds risk limit)
            Some(10.0), // 8000 * 10 = $80,000 (within risk limits, but exceeds broker1's size limit)
            None,
        );

        let result2 = engine.submit_order(order4).await;
        assert!(result2.is_ok()); // Should succeed since broker2 can handle 8000 size
        let submitted_order4 = result2.unwrap();
        assert_eq!(submitted_order4.broker_id, Some("broker2".to_string()));

        // Test 5: Small order should still work with any broker
        let order5 = Order::new(
            "client_order_5".to_string(),
            "AMZN".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            2000.0,
            Some(300.0), // 2000 * 300 = $600,000 (within risk limits)
            None,
        );

        let submitted_order5 = engine.submit_order(order5).await.unwrap();
        // Order should go to one of the available brokers (broker1 or broker2)
        assert!(submitted_order5.broker_id.is_some());
        let broker_id = submitted_order5.broker_id.unwrap();
        assert!(broker_id == "broker1" || broker_id == "broker2");

        println!("Broker integration scenarios test passed!");
    }

    #[tokio::test]
    async fn test_risk_management_validation() {
        // Initialize the execution engine with strict risk limits
        let brokers = vec![Broker {
            id: "broker1".to_string(),
            name: "Test Broker".to_string(),
            endpoint: "tcp://broker1:5000".to_string(),
            connection_status: true,
            min_order_size: 1.0,
            max_order_size: 10000.0,
            commission_rate: 0.005,
        }];

        let risk_limits = RiskLimits {
            max_notional_per_order: 50_000.0, // $50K max per order
            max_position_size: 100_000.0,     // $100K max position
            max_daily_loss: 10_000.0,         // $10K max daily loss
            max_drawdown: 15_000.0,           // $15K max drawdown
            max_orders_per_second: 50,        // 50 orders per second
        };

        let engine = ExecutionEngine::new(risk_limits, brokers).unwrap();

        // Test 1: Order that exceeds notional limit
        let large_notional_order = Order::new(
            "large_order".to_string(),
            "AAPL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            400.0, // 400 shares * $150 = $60K > $50K limit
            Some(150.0),
            None,
        );

        let large_result = engine.submit_order(large_notional_order).await;
        assert!(large_result.is_err());
        match large_result {
            Err(ExecutionError::RiskViolation(msg)) => {
                assert!(msg.contains("notional value"));
            }
            Err(other) => assert!(false, "Expected RiskViolation error for notional limit, got: {:?}", other),
            Ok(_) => assert!(false, "Expected RiskViolation error for notional limit, but order succeeded"),
        }

        // Test 2: Valid order within notional limit
        let valid_order = Order::new(
            "valid_order".to_string(),
            "AAPL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            200.0, // 200 shares * $150 = $30K < $50K limit
            Some(150.0),
            None,
        );

        let valid_result = engine.submit_order(valid_order).await;
        assert!(valid_result.is_ok());

        // Test 3: Order that exceeds notional limit (should fail first)
        // First, submit and fill an order to establish a position
        let position_order = Order::new(
            "position_order".to_string(),
            "GOOGL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            300.0, // 300 shares * $2500 = $750K (exceeds notional limit of $50K)
            Some(2500.0),
            None,
        );

        // This should fail due to notional limit
        let position_result = engine.submit_order(position_order).await;
        assert!(position_result.is_err());
        match position_result {
            Err(ExecutionError::RiskViolation(msg)) => {
                assert!(msg.contains("notional value"));
            }
            Err(other) => assert!(false, "Expected RiskViolation error for notional limit, got: {:?}", other),
            Ok(_) => assert!(false, "Expected RiskViolation error for notional limit, but order succeeded"),
        }

        // Test 4: Valid order that should pass
        let valid_order = Order::new(
            "valid_order".to_string(),
            "GOOGL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            10.0, // 10 shares * $2000 = $20K < $50K notional limit
            Some(2000.0),
            None,
        );

        let valid_result = engine.submit_order(valid_order).await;
        assert!(valid_result.is_ok());

        // Fill this order to create a position
        let submitted_order = valid_result.unwrap();
        engine
            .fill_order(submitted_order.id, 10.0, 2000.0)
            .await
            .unwrap();

        // Test 5: Verify that valid orders within limits pass
        let valid_order2 = Order::new(
            "valid_order2".to_string(),
            "TSLA".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            15.0, // 15 shares * $800 = $12K (well within $50K notional limit)
            Some(800.0),
            None,
        );

        let valid_result2 = engine.submit_order(valid_order2).await;
        assert!(valid_result2.is_ok());

        println!("Risk management validation test passed!");
    }

    #[tokio::test]
    async fn test_concurrent_trading_operations() {
        // Initialize the execution engine with higher risk limits to allow more orders
        let brokers = vec![Broker {
            id: "broker1".to_string(),
            name: "Concurrent Test Broker".to_string(),
            endpoint: "tcp://broker1:5000".to_string(),
            connection_status: true,
            min_order_size: 1.0,
            max_order_size: 10000.0,
            commission_rate: 0.001,
        }];

        let risk_limits = RiskLimits {
            max_notional_per_order: 1_000_000.0,
            max_position_size: 2_000_000.0,
            max_daily_loss: 1_000_000.0, // Higher daily loss limit
            max_drawdown: 2_000_000.0,   // Higher drawdown limit
            max_orders_per_second: 1000, // Higher order rate
        };

        let engine = Arc::new(ExecutionEngine::new(risk_limits, brokers).unwrap());

        // Submit many orders concurrently
        let num_orders = 50;
        let tasks: Vec<_> = (0..num_orders)
            .map(|i| {
                let engine = Arc::clone(&engine);
                tokio::spawn(async move {
                    let order = Order::new(
                        format!("concurrent_order_{}", i),
                        format!("SYM{}", i % 10), // 10 different symbols
                        OrderSide::Buy,
                        OrderType::Market,
                        5.0,        // Smaller quantity to stay within limits
                        Some(20.0), // Lower price to stay within notional limits
                        None,
                    );

                    engine.submit_order(order).await
                })
            })
            .collect();

        // Wait for all orders to be submitted
        let results = futures::future::join_all(tasks).await;

        // Check that all orders were accepted
        let mut successful_orders = 0;
        for result in results {
            let order_result = result.unwrap();
            if order_result.is_ok() {
                successful_orders += 1;
                let order = order_result.unwrap();
                assert_eq!(order.status, OrderStatus::Accepted);
            }
        }

        // We should have at least some orders successful
        assert!(
            successful_orders >= 20,
            "Expected at least 20 successful orders, got {}",
            successful_orders
        );

        // Get all positions to verify they were created correctly
        let all_positions = engine.get_all_positions().await;
        // Not all orders may have resulted in positions due to risk limits, but we should have some
        assert!(
            all_positions.len() >= 1,
            "Expected at least 1 position from the orders"
        );

        // Test concurrent fills
        let fill_tasks: Vec<_> = (0..successful_orders.min(20))
            .map(|i| {
                let engine = Arc::clone(&engine);
                tokio::spawn(async move {
                    // Get the order by index - we need to get the actual order ID
                    // Since we can't easily map index to order ID, we'll just fill some orders
                    // For this test, let's get all orders and fill the first few
                    let orders = engine.orders.read().await;
                    let order_ids: Vec<Uuid> = orders.keys().cloned().take(20).collect();
                    drop(orders);

                    if i < order_ids.len() {
                        engine
                            .fill_order(order_ids[i], 50.0, 100.0 + (i as f64) * 0.1)
                            .await
                    } else {
                        Ok(Order {
                            // Return a dummy order if we're out of orders
                            id: Uuid::new_v4(),
                            client_order_id: "dummy".to_string(),
                            symbol: "DUMMY".to_string(),
                            side: OrderSide::Buy,
                            order_type: OrderType::Market,
                            quantity: 0.0,
                            price: None,
                            stop_price: None,
                            status: OrderStatus::Rejected,
                            filled_quantity: 0.0,
                            average_fill_price: 0.0,
                            created_at: Utc::now(),
                            updated_at: Utc::now(),
                            broker_id: None,
                        })
                    }
                })
            })
            .collect();

        // Wait for all fills to complete
        let fill_results = futures::future::join_all(fill_tasks).await;
        let successful_fills = fill_results
            .iter()
            .filter(|result| result.as_ref().unwrap().is_ok())
            .count();

        assert!(
            successful_fills >= 15,
            "Expected at least 15 successful fills, got {}",
            successful_fills
        );

        println!(
            "Concurrent trading operations test passed! {} orders submitted, {} filled",
            successful_orders, successful_fills
        );
    }

    #[tokio::test]
    async fn test_position_reversal_scenarios() {
        // Initialize the execution engine
        let brokers = vec![Broker {
            id: "broker1".to_string(),
            name: "Test Broker".to_string(),
            endpoint: "tcp://broker1:5000".to_string(),
            connection_status: true,
            min_order_size: 1.0,
            max_order_size: 10000.0,
            commission_rate: 0.005,
        }];

        let risk_limits = RiskLimits {
            max_notional_per_order: 500_000.0,
            max_position_size: 1_000_000.0,
            ..Default::default()
        };

        let engine = ExecutionEngine::new(risk_limits, brokers).unwrap();

        // Test 1: Open a long position, then sell to reverse to short
        let long_order = Order::new(
            "long_order".to_string(),
            "AAPL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            100.0,
            Some(150.0),
            None,
        );

        let submitted_long = engine.submit_order(long_order).await.unwrap();
        let filled_long = engine
            .fill_order(submitted_long.id, 100.0, 150.0)
            .await
            .unwrap();
        assert_eq!(filled_long.status, OrderStatus::Filled);

        // Check long position
        let position_after_long = engine.get_position("AAPL").await.unwrap();
        assert_eq!(position_after_long.quantity, 100.0);
        assert_eq!(position_after_long.average_price, 150.0);

        // Now sell more than we own to go short
        let short_order = Order::new(
            "short_order".to_string(),
            "AAPL".to_string(),
            OrderSide::Sell,
            OrderType::Market,
            150.0, // Selling 150 when we only have 100 = going short by 50
            Some(155.0),
            None,
        );

        let submitted_short = engine.submit_order(short_order).await.unwrap();
        let filled_short = engine
            .fill_order(submitted_short.id, 150.0, 155.0)
            .await
            .unwrap();
        assert_eq!(filled_short.status, OrderStatus::Filled);

        // Check position after reversal - should be short 50 shares
        let position_after_reversal = engine.get_position("AAPL").await.unwrap();
        assert_eq!(position_after_reversal.quantity, -50.0); // Short 50
                                                             // Average price should be the price of the short position
        assert_eq!(position_after_reversal.average_price, 155.0);

        // Test 2: Start with short position and buy to reverse to long
        let short_order2 = Order::new(
            "short_order2".to_string(),
            "GOOGL".to_string(),
            OrderSide::Sell,
            OrderType::Market,
            80.0,
            Some(2500.0),
            None,
        );

        let submitted_short2 = engine.submit_order(short_order2).await.unwrap();
        let filled_short2 = engine
            .fill_order(submitted_short2.id, 80.0, 2500.0)
            .await
            .unwrap();
        assert_eq!(filled_short2.status, OrderStatus::Filled);

        // Check short position
        let position_short = engine.get_position("GOOGL").await.unwrap();
        assert_eq!(position_short.quantity, -80.0);
        assert_eq!(position_short.average_price, 2500.0);

        // Now buy more than we shorted to go long
        let long_order2 = Order::new(
            "long_order2".to_string(),
            "GOOGL".to_string(),
            OrderSide::Buy,
            OrderType::Market,
            120.0, // Buying 120 when we are short 80 = going long by 40
            Some(2490.0),
            None,
        );

        let submitted_long2 = engine.submit_order(long_order2).await.unwrap();
        let filled_long2 = engine
            .fill_order(submitted_long2.id, 120.0, 2490.0)
            .await
            .unwrap();
        assert_eq!(filled_long2.status, OrderStatus::Filled);

        // Check position after reversal - should be long 40 shares
        let final_position = engine.get_position("GOOGL").await.unwrap();
        assert_eq!(final_position.quantity, 40.0); // Long 40
                                                   // Average price should be from the final long transaction
        assert_eq!(final_position.average_price, 2490.0);

        println!("Position reversal scenarios test passed!");
    }

    #[tokio::test]
    async fn test_high_frequency_order_processing() {
        // Initialize the execution engine
        let brokers = vec![Broker {
            id: "hft_broker".to_string(),
            name: "High Frequency Test Broker".to_string(),
            endpoint: "tcp://broker:5000".to_string(),
            connection_status: true,
            min_order_size: 1.0,
            max_order_size: 10000.0,
            commission_rate: 0.0001, // Lower commission for HFT
        }];

        let risk_limits = RiskLimits {
            max_notional_per_order: 10_000_000.0, // High limit for HFT
            max_position_size: 50_000_000.0,
            max_orders_per_second: 10000, // High rate limit
            ..Default::default()
        };

        let engine = Arc::new(ExecutionEngine::new(risk_limits, brokers).unwrap());

        let start_time = std::time::Instant::now();

        // Submit a large number of orders in a short time to test HFT capabilities
        let num_orders = 1000;
        let tasks: Vec<_> = (0..num_orders)
            .map(|i| {
                let engine = Arc::clone(&engine);
                tokio::spawn(async move {
                    let order = Order::new(
                        format!("hft_order_{}", i),
                        "AAPL".to_string(), // Use single symbol for HFT test
                        OrderSide::Buy,
                        OrderType::Market,
                        1.0,                              // Small quantity for HFT
                        Some(150.0 + (i as f64 * 0.001)), // Slightly different prices
                        None,
                    );

                    engine.submit_order(order).await
                })
            })
            .collect();

        // Wait for all orders to be submitted with timeout
        let results = timeout(Duration::from_secs(10), futures::future::join_all(tasks))
            .await
            .expect("High frequency test timed out");

        let successful_submissions: usize = results
            .into_iter()
            .map(|result| result.expect("Task failed"))
            .filter(|result| result.is_ok())
            .count();

        let duration = start_time.elapsed();

        println!(
            "Submitted {} orders in {:?} ({} orders/sec)",
            num_orders,
            duration,
            (successful_submissions as f64) / duration.as_secs_f64()
        );

        // Verify we achieved high throughput
        assert!(
            successful_submissions >= 800,
            "Expected at least 800 successful submissions, got {}",
            successful_submissions
        );
        assert!(
            duration.as_secs_f64() < 5.0,
            "Expected sub-5 second submission time, took {:?}",
            duration
        );

        println!("High frequency order processing test passed!");
    }
}
