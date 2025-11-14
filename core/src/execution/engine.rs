use crate::brokers::NormalizedOrder;
use crate::brokers::models::{OrderSide, NormalizedAccount, NormalizedPosition, NormalizedOrderType, NormalizedTimeInForce, ExitOrder, OrderStatus};
use crate::ml_engine::MLModelOutput;
use crate::scanner::engine::ScanResult;
use crate::intelligence::news_system::NormalizedNews;
use crate::intelligence::disaster_system::{DisasterEvent, sources::GeopoliticalEvent};
use chrono::{DateTime, Utc};
use std::collections::HashMap;

#[derive(Debug, Clone)]
pub struct ExecutionEngine {
    pub risk_manager: RiskManager,
    pub order_manager: OrderManager,
    pub position_manager: PositionManager,
    pub trade_logger: TradeLogger,
    pub execution_modes: ExecutionModes,
    pub active_executions: HashMap<String, ActiveExecution>,
}

#[derive(Debug, Clone)]
pub struct ActiveExecution {
    pub execution_id: String,
    pub order: NormalizedOrder,
    pub status: ExecutionStatus,
    pub timestamp: DateTime<Utc>,
    pub filled_quantity: f64,
    pub avg_fill_price: Option<f64>,
    pub fees: f64,
    pub strategy_metadata: StrategyMetadata,
    /// Time when execution reached a terminal state (Filled, Cancelled, Rejected, Error)
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ExecutionStatus {
    Initialized,
    Submitted,
    PartiallyFilled,
    Filled,
    Cancelled,
    Rejected,
    PendingCancel,
    Error,
}

#[derive(Debug, Clone)]
pub struct StrategyMetadata {
    pub strategy_name: String,
    pub model_predictions: Vec<MLModelOutput>,
    pub confidence_score: f64,
    pub risk_score: f64,
    pub expected_return: f64,
    pub stop_loss: f64,
    pub take_profit: f64,
    pub entry_reason: EntryReason,
}

#[derive(Debug, Clone)]
pub enum EntryReason {
    TechnicalSignal,
    MLPrediction,
    FundamentalAnalysis,
    NewsEvent,
    PatternRecognition,
    Other(String),
}

impl ExecutionEngine {
    pub fn new() -> Self {
        ExecutionEngine {
            risk_manager: RiskManager::new(),
            order_manager: OrderManager::new(),
            position_manager: PositionManager::new(),
            trade_logger: TradeLogger::new(),
            execution_modes: ExecutionModes::default(),
            active_executions: HashMap::new(),
        }
    }

    pub async fn execute_trade_signal(
        &mut self,
        signal: &ScanResult,
        account: &NormalizedAccount,
        ml_prediction: Option<&MLModelOutput>,
        news_sentiment: Option<&Vec<NormalizedNews>>,
        disaster_impact: Option<&Vec<DisasterEvent>>,
        geo_impact: Option<&Vec<GeopoliticalEvent>>
    ) -> Result<String, ExecutionError> {
        // Step 1: Perform comprehensive risk check
        let risk_check = self.risk_manager.pre_trade_risk_check(
            signal,
            account,
            ml_prediction,
            news_sentiment,
            disaster_impact,
            geo_impact
        )?;
        
        if !risk_check.can_proceed {
            return Err(ExecutionError::RiskLimitExceeded(risk_check.reason));
        }

        // Step 2: Determine position size based on risk parameters
        let position_size = self.risk_manager.calculate_position_size(
            &signal.symbol,
            &account,
            &risk_check,
            ml_prediction
        )?;

        // Step 3: Calculate stop-loss and take-profit levels
        let (stop_loss, take_profit) = self.risk_manager.calculate_exit_levels(
            &signal.symbol,
            signal.score,
            &account,
            ml_prediction
        )?;

        // Step 4: Create order based on signal and calculated parameters
        let mut order = self.create_order_from_signal(signal, position_size, stop_loss, take_profit)?;

        // Step 5: Apply execution mode logic
        let execution_mode = self.execution_modes.get_current_mode();
        match execution_mode {
            ExecutionMode::AlertOnly => {
                // Just notify user, don't place order
                self.notify_user_of_trade_opportunity(&order)?;
                return Ok("ALERT_ONLY_MODE".to_string());
            },
            ExecutionMode::RequestPermission => {
                // Ask user for permission before placing order
                let approved = self.request_user_permission(&order)?;
                if !approved {
                    return Ok("USER_DENIED_PERMISSION".to_string());
                }
            },
            ExecutionMode::FullyAutomated => {
                // Proceed directly to order placement
            },
        }

        // Step 6: Final validation before order placement
        if let Err(validation_error) = self.validate_order(&order, &account) {
            return Err(ExecutionError::ValidationError(validation_error));
        }

        // Step 7: Place the order on the selected broker
        let execution_id = self.order_manager.submit_order(&mut order)?;

        // Step 8: Track the execution
        let active_execution = ActiveExecution {
            execution_id: execution_id.clone(),
            order,
            status: ExecutionStatus::Submitted,
            timestamp: Utc::now(),
            filled_quantity: 0.0,
            avg_fill_price: None,
            fees: 0.0,
            strategy_metadata: StrategyMetadata {
                strategy_name: "MultiFactorMlTradingStrategy".to_string(),
                model_predictions: ml_prediction.cloned().into_iter().collect(),
                confidence_score: signal.confidence,
                risk_score: risk_check.risk_score,
                expected_return: 0.0, // Would be calculated from model
                stop_loss,
                take_profit,
                entry_reason: EntryReason::MLPrediction, // For now, defaulting to ML prediction
            },
            completed_at: None, // Not completed yet
        };

        self.active_executions.insert(execution_id.clone(), active_execution);

        // Step 9: Update position manager
        self.position_manager.track_pending_execution(&execution_id);

        // Step 10: Log the trade
        self.trade_logger.log_new_trade_attempt(&execution_id, &signal, &account).await;

        Ok(execution_id)
    }

    fn create_order_from_signal(
        &self,
        signal: &ScanResult,
        position_size: f64,
        stop_loss: f64,
        take_profit: f64
    ) -> Result<NormalizedOrder, ExecutionError> {
        let mut order = NormalizedOrder::new(
            signal.symbol.clone(),
            signal.sector.as_ref().unwrap_or(&"UNKNOWN".to_string()).clone(),
            "PRIMARY_ACCOUNT".to_string() // In a real implementation, this would be determined by risk management
        );

        // Determine order side based on signal
        order.side = if signal.score > 70.0 {
            OrderSide::Buy
        } else if signal.score < 30.0 {
            OrderSide::Sell
        } else {
            return Err(ExecutionError::InvalidSignal("Signal score not suitable for trading".to_string()));
        };

        // Set quantities and prices
        order.quantity = position_size;
        if let Some(entry_price) = signal.entry_price {
            order.limit_price = Some(entry_price);
        }

        // Set order type and timing
        order.order_type = NormalizedOrderType::Limit; // Default to limit order for better price control
        order.time_in_force = NormalizedTimeInForce::Day; // Default to day order

        // Add stop-loss and take-profit
        order.stop_loss = Some(ExitOrder {
            order_type: NormalizedOrderType::Stop,
            price: stop_loss,
            time_in_force: NormalizedTimeInForce::Day,
            status: OrderStatus::New,
            order_id: None,
        });

        order.take_profit = Some(ExitOrder {
            order_type: NormalizedOrderType::Limit,
            price: take_profit,
            time_in_force: NormalizedTimeInForce::Day,
            status: OrderStatus::New,
            order_id: None,
        });

        // Set client order ID to the signal ID or a derived value
        order.client_order_id = signal.symbol.clone() + "_" + &Utc::now().timestamp().to_string();

        Ok(order)
    }

    fn validate_order(&self, order: &NormalizedOrder, account: &NormalizedAccount) -> Result<(), String> {
        // Check if account has sufficient balance for the trade
        let estimated_cost = match order.limit_price {
            Some(price) => price * order.quantity,
            None => return Err("Limit price not specified for validation".to_string()),
        };

        if estimated_cost > account.balance {
            return Err(format!(
                "Insufficient balance: need ${:.2}, available ${:.2}",
                estimated_cost, account.balance
            ));
        }

        // Check if the order quantity is valid
        if order.quantity <= 0.0 {
            return Err("Order quantity must be greater than zero".to_string());
        }

        // Additional validations can be added here

        Ok(())
    }

    async fn notify_user_of_trade_opportunity(&self, order: &NormalizedOrder) -> Result<(), ExecutionError> {
        // In a real implementation, this would send a notification to the user
        // Could be through API, email, push notification, etc.
        println!("Trade opportunity: {:?} for {}", order.symbol, order.quantity);
        Ok(())
    }

    async fn request_user_permission(&self, order: &NormalizedOrder) -> Result<bool, ExecutionError> {
        // In a real implementation, this would prompt the user for permission
        // For now, we'll return true as a default
        // In a production system, this would wait for user confirmation
        Ok(true)
    }

    pub async fn update_execution_status(&mut self, execution_id: &str, new_status: ExecutionStatus) -> Result<(), ExecutionError> {
        if let Some(execution) = self.active_executions.get_mut(execution_id) {
            let old_status = execution.status.clone();
            execution.status = new_status.clone();
            execution.timestamp = Utc::now();

            // Mark completion time if reaching a terminal state
            if matches!(new_status, ExecutionStatus::Filled | ExecutionStatus::Cancelled | ExecutionStatus::Rejected | ExecutionStatus::Error) {
                execution.completed_at = Some(Utc::now());
            }

            // If the order has been filled, update position management
            if matches!(new_status, ExecutionStatus::Filled | ExecutionStatus::PartiallyFilled) {
                self.position_manager.update_position(execution_id, execution)?;
            }

            Ok(())
        } else {
            Err(ExecutionError::InvalidExecutionId(execution_id.to_string()))
        }
    }

    pub async fn cancel_execution(&mut self, execution_id: &str) -> Result<(), ExecutionError> {
        if let Some(mut execution) = self.active_executions.remove(execution_id) {
            // Attempt to cancel the order on the broker
            self.order_manager.cancel_order(&execution.order.order_id)?;
            
            // Update execution status
            execution.status = ExecutionStatus::Cancelled;
            execution.timestamp = Utc::now();
            
            // Log the cancellation
            self.trade_logger.log_trade_cancellation(execution_id, &execution).await;
            
            Ok(())
        } else {
            Err(ExecutionError::InvalidExecutionId(execution_id.to_string()))
        }
    }

    pub async fn get_execution_status(&self, execution_id: &str) -> Result<&ActiveExecution, ExecutionError> {
        self.active_executions.get(execution_id)
            .ok_or(ExecutionError::InvalidExecutionId(execution_id.to_string()))
    }

    pub fn get_active_executions(&self) -> Vec<&ActiveExecution> {
        self.active_executions.values().collect()
    }

    pub fn get_executions_by_status(&self, status: &ExecutionStatus) -> Vec<&ActiveExecution> {
        self.active_executions.values()
            .filter(|exec| &exec.status == status)
            .collect()
    }

    pub fn get_executions_by_symbol(&self, symbol: &str) -> Vec<&ActiveExecution> {
        self.active_executions.values()
            .filter(|exec| exec.order.symbol == symbol)
            .collect()
    }

    /// Clean up completed executions older than the TTL (Time To Live)
    /// Default TTL is 24 hours for completed executions
    pub async fn cleanup_completed_executions(&mut self, ttl_hours: i64) -> Result<usize, ExecutionError> {
        let cutoff_time = Utc::now() - chrono::Duration::hours(ttl_hours);
        let mut removed_count = 0;

        // Collect execution IDs to remove (to avoid borrowing issues)
        let ids_to_remove: Vec<String> = self.active_executions
            .iter()
            .filter(|(_, exec)| {
                // Only remove if execution is in a terminal state and completed before cutoff
                if let Some(completed_at) = exec.completed_at {
                    completed_at < cutoff_time &&
                    matches!(exec.status,
                        ExecutionStatus::Filled |
                        ExecutionStatus::Cancelled |
                        ExecutionStatus::Rejected |
                        ExecutionStatus::Error)
                } else {
                    false
                }
            })
            .map(|(id, _)| id.clone())
            .collect();

        // Remove the identified executions
        for id in ids_to_remove {
            if let Some(execution) = self.active_executions.remove(&id) {
                // Log the cleanup for audit trail
                self.trade_logger.log_execution_cleanup(&id, &execution).await;
                removed_count += 1;
            }
        }

        Ok(removed_count)
    }

    /// Get count of active (non-terminal) executions
    pub fn get_active_execution_count(&self) -> usize {
        self.active_executions.values()
            .filter(|exec| !matches!(exec.status,
                ExecutionStatus::Filled |
                ExecutionStatus::Cancelled |
                ExecutionStatus::Rejected |
                ExecutionStatus::Error))
            .count()
    }

    /// Get count of completed executions awaiting cleanup
    pub fn get_completed_execution_count(&self) -> usize {
        self.active_executions.values()
            .filter(|exec| exec.completed_at.is_some())
            .count()
    }
}

#[derive(Debug, Clone)]
pub struct RiskManager {
    pub position_limits: PositionLimits,
    pub account_risk_limits: AccountRiskLimits,
    pub symbol_risk_limits: HashMap<String, SymbolRiskLimits>,
    pub drawdown_protection: DrawdownProtection,
    pub correlation_limits: CorrelationLimits,
    pub volatility_adjustments: VolatilityAdjustments,
    pub disaster_risk_multipliers: HashMap<String, f64>, // Symbol to risk multiplier
    pub geopolitical_risk_multipliers: HashMap<String, f64>,
    /// Track peak equity for drawdown calculation
    pub peak_equity: f64,
    /// Track daily starting equity for daily drawdown calculation
    pub daily_starting_equity: f64,
    /// Last time daily equity was reset
    pub last_daily_reset: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct PositionLimits {
    pub max_position_size: f64,  // Maximum size per position as % of account
    pub max_sector_exposure: f64, // Maximum exposure to any single sector
    pub max_correlation: f64,     // Maximum correlation between positions
    pub max_daily_trades: usize,  // Maximum number of trades per day
    pub max_open_positions: usize, // Maximum number of concurrent positions
}

#[derive(Debug, Clone)]
pub struct AccountRiskLimits {
    pub max_daily_loss: f64,      // Maximum loss allowed per day
    pub max_total_loss: f64,      // Maximum total loss for account
    pub max_drawdown: f64,        // Maximum drawdown tolerance
    pub max_leverage: f64,        // Maximum leverage allowed
    pub risk_per_trade: f64,      // Maximum risk per trade as % of account
}

#[derive(Debug, Clone)]
pub struct SymbolRiskLimits {
    pub max_position_size: f64,
    pub volatility_threshold: f64,
    pub liquidity_minimum: f64,
    pub correlation_maximum: f64,
}

#[derive(Debug, Clone)]
pub struct DrawdownProtection {
    pub daily_drawdown_threshold: f64,    // Stop trading if daily drawdown exceeds this
    pub total_drawdown_threshold: f64,    // Stop trading if total drawdown exceeds this
    pub recovery_threshold: f64,          // Only resume trading after recovering this % from low
    pub trading_halt_duration: chrono::Duration, // Duration to halt trading after drawdown trigger
}

#[derive(Debug, Clone)]
pub struct CorrelationLimits {
    pub max_correlation_with_portfolio: f64,
    pub max_sector_concentration: f64,
    pub max_market_beta: f64,
}

#[derive(Debug, Clone)]
pub struct VolatilityAdjustments {
    pub min_volatility: f64,    // Minimum volatility for trading
    pub max_volatility: f64,    // Maximum volatility for trading
    pub volatility_lookback: usize, // Period to calculate volatility
    pub position_size_scaling: bool, // Whether to scale position size based on volatility
}

#[derive(Debug, Clone)]
pub struct PreTradeRiskCheck {
    pub can_proceed: bool,
    pub risk_score: f64,
    pub reason: String,
    pub suggested_adjustments: Vec<RiskAdjustment>,
}

#[derive(Debug, Clone)]
pub struct RiskAdjustment {
    pub adjustment_type: RiskAdjustmentType,
    pub current_value: f64,
    pub suggested_value: f64,
    pub reason: String,
}

#[derive(Debug, Clone)]
pub enum RiskAdjustmentType {
    PositionSize,
    StopLossDistance,
    TakeProfitTarget,
    Leverage,
    ExposureLimit,
}

impl RiskManager {
    pub fn new() -> Self {
        RiskManager {
            position_limits: PositionLimits {
                max_position_size: 0.02,  // 2% of account per position
                max_sector_exposure: 0.10, // 10% of account per sector
                max_correlation: 0.7,      // max 70% correlation
                max_daily_trades: 10,      // max 10 trades per day
                max_open_positions: 20,    // max 20 open positions
            },
            account_risk_limits: AccountRiskLimits {
                max_daily_loss: 0.02,     // max 2% daily loss
                max_total_loss: 0.10,     // max 10% total loss
                max_drawdown: 0.15,       // max 15% drawdown
                max_leverage: 1.0,        // no leverage by default
                risk_per_trade: 0.01,     // max 1% risk per trade
            },
            symbol_risk_limits: HashMap::new(),
            drawdown_protection: DrawdownProtection {
                daily_drawdown_threshold: 0.015, // 1.5% daily loss
                total_drawdown_threshold: 0.10,  // 10% total loss
                recovery_threshold: 0.02,       // 2% recovery
                trading_halt_duration: chrono::Duration::days(1),
            },
            correlation_limits: CorrelationLimits {
                max_correlation_with_portfolio: 0.7,
                max_sector_concentration: 0.3,
                max_market_beta: 1.5,
            },
            volatility_adjustments: VolatilityAdjustments {
                min_volatility: 0.005,        // 0.5% daily volatility minimum
                max_volatility: 0.10,         // 10% daily volatility maximum
                volatility_lookback: 20,      // 20 days for volatility calculation
                position_size_scaling: true,  // Scale position size with volatility
            },
            disaster_risk_multipliers: HashMap::new(),
            geopolitical_risk_multipliers: HashMap::new(),
            peak_equity: 0.0,              // Will be initialized on first trade
            daily_starting_equity: 0.0,    // Will be initialized on first trade
            last_daily_reset: Utc::now(),  // Initialize to current time
        }
    }

    /// Update peak equity tracking
    pub fn update_peak_equity(&mut self, current_equity: f64) {
        if current_equity > self.peak_equity {
            self.peak_equity = current_equity;
        }
    }

    /// Reset daily equity tracking if it's a new day
    pub fn reset_daily_equity_if_needed(&mut self, current_equity: f64) {
        let now = Utc::now();
        let days_since_reset = (now - self.last_daily_reset).num_days();

        if days_since_reset >= 1 {
            self.daily_starting_equity = current_equity;
            self.last_daily_reset = now;
        }
    }

    /// Initialize equity tracking on first use
    fn initialize_equity_tracking(&mut self, account: &NormalizedAccount) {
        if self.peak_equity == 0.0 {
            self.peak_equity = account.balance;
        }
        if self.daily_starting_equity == 0.0 {
            self.daily_starting_equity = account.balance;
        }
    }

    pub async fn pre_trade_risk_check(
        &mut self,
        signal: &ScanResult,
        account: &NormalizedAccount,
        ml_prediction: Option<&MLModelOutput>,
        news_sentiment: Option<&Vec<NormalizedNews>>,
        disaster_impact: Option<&Vec<DisasterEvent>>,
        geo_impact: Option<&Vec<GeopoliticalEvent>>
    ) -> Result<PreTradeRiskCheck, String> {
        // 1. Check account-level limits
        if !self.check_account_limits(account) {
            return Ok(PreTradeRiskCheck {
                can_proceed: false,
                risk_score: 100.0,
                reason: "Account limits exceeded".to_string(),
                suggested_adjustments: vec![],
            });
        }

        // 2. Check position limits
        if !self.check_position_limits(&signal.symbol, account) {
            return Ok(PreTradeRiskCheck {
                can_proceed: false,
                risk_score: 90.0,
                reason: "Position limits exceeded for symbol".to_string(),
                suggested_adjustments: vec![],
            });
        }

        // 3. Check drawdown limits (now requires mutable self)
        if !self.check_drawdown_limits(account) {
            return Ok(PreTradeRiskCheck {
                can_proceed: false,
                risk_score: 95.0,
                reason: "Drawdown limits exceeded".to_string(),
                suggested_adjustments: vec![],
            });
        }

        // 4. Factor in disaster and geopolitical risks
        let mut risk_score = self.calculate_base_risk_score(signal, account);
        
        if let Some(disasters) = disaster_impact {
            for disaster in disasters {
                if disaster.affected_regions.iter().any(|region| 
                    region.contains(&signal.symbol) || 
                    (signal.sector.is_some() && region.contains(signal.sector.as_ref().unwrap()))
                ) {
                    risk_score = (risk_score * 1.5).min(100.0); // Increase risk by 50% for affected symbols
                }
            }
        }

        if let Some(geopolitical_events) = geo_impact {
            for event in geopolitical_events {
                if event.affected_countries.iter().any(|country| 
                    signal.symbol.contains(country) || 
                    (signal.sector.is_some() && country.contains(signal.sector.as_ref().unwrap()))
                ) {
                    risk_score = (risk_score * 1.3).min(100.0); // Increase risk by 30% for geopolitically exposed symbols
                }
            }
        }

        // 5. Factor in news sentiment
        if let Some(news) = news_sentiment {
            // Adjust risk based on negative sentiment
            for article in news {
                if article.sentiment_score.is_some() && article.sentiment_score.unwrap() < 30.0 {
                    risk_score = (risk_score * 1.2).min(100.0); // Increase risk by 20% for negative sentiment
                }
            }
        }

        // 6. Factor in ML prediction confidence
        if let Some(prediction) = ml_prediction {
            // Lower confidence predictions get higher risk scores (more conservative)
            let confidence_factor = 1.0 - (prediction.confidence / 100.0);
            risk_score = (risk_score + (confidence_factor * 20.0)).min(100.0);
        }

        Ok(PreTradeRiskCheck {
            can_proceed: risk_score < 80.0, // Allow trading if risk score is below threshold
            risk_score,
            reason: if risk_score < 80.0 { "Risk level acceptable".to_string() } else { "Risk level too high".to_string() },
            suggested_adjustments: self.generate_risk_adjustments(risk_score, signal, account),
        })
    }

    fn check_account_limits(&self, account: &NormalizedAccount) -> bool {
        // Check if account is in good standing
        if account.status != crate::brokers::models::AccountStatus::Active {
            return false;
        }

        // Check if account has sufficient balance
        if account.balance < 1000.0 { // Minimum balance requirement
            return false;
        }

        true
    }

    fn check_position_limits(&self, symbol: &str, account: &NormalizedAccount) -> bool {
        // Check if symbol risk limits exist, otherwise use default
        let symbol_limits = self.symbol_risk_limits.get(symbol).unwrap_or(&SymbolRiskLimits {
            max_position_size: self.position_limits.max_position_size,
            volatility_threshold: self.volatility_adjustments.max_volatility,
            liquidity_minimum: 100000.0, // $100k minimum average volume
            correlation_maximum: self.correlation_limits.max_correlation_with_portfolio,
        });

        // Additional checks can be implemented based on symbol-specific data

        true
    }

    fn check_drawdown_limits(&mut self, account: &NormalizedAccount) -> bool {
        // Initialize tracking if needed
        self.initialize_equity_tracking(account);

        // Reset daily equity if it's a new day
        self.reset_daily_equity_if_needed(account.balance);

        // Update peak equity
        self.update_peak_equity(account.balance);

        let current_balance = account.balance;

        // Calculate total drawdown from peak
        let total_drawdown = if self.peak_equity > 0.0 {
            (self.peak_equity - current_balance) / self.peak_equity
        } else {
            0.0
        };

        // Calculate daily drawdown from daily starting equity
        let daily_drawdown = if self.daily_starting_equity > 0.0 {
            (self.daily_starting_equity - current_balance) / self.daily_starting_equity
        } else {
            0.0
        };

        // Check if total drawdown exceeds threshold
        if total_drawdown > self.drawdown_protection.total_drawdown_threshold {
            eprintln!(
                "Total drawdown limit exceeded: {:.2}% (max: {:.2}%)",
                total_drawdown * 100.0,
                self.drawdown_protection.total_drawdown_threshold * 100.0
            );
            return false;
        }

        // Check if daily drawdown exceeds threshold
        if daily_drawdown > self.drawdown_protection.daily_drawdown_threshold {
            eprintln!(
                "Daily drawdown limit exceeded: {:.2}% (max: {:.2}%)",
                daily_drawdown * 100.0,
                self.drawdown_protection.daily_drawdown_threshold * 100.0
            );
            return false;
        }

        true
    }

    fn calculate_base_risk_score(&self, signal: &ScanResult, account: &NormalizedAccount) -> f64 {
        // Base risk calculation based on signal strength, account size, and other factors
        let mut score = 50.0; // Base score

        // Lower scores for weaker signals
        if signal.confidence < 70.0 {
            score += (70.0 - signal.confidence) * 0.5;
        }

        // Increase risk for highly volatile assets
        if signal.symbol.starts_with('V') || signal.symbol.starts_with('S') {
            // Simplified: Assume volatility symbols start with V or S
            score += 10.0;
        }

        // Factor in account risk tolerance
        score *= (1.0 - account.balance / 100000.0).max(0.5); // Smaller accounts get adjusted risk

        score.min(100.0)
    }

    fn generate_risk_adjustments(&self, risk_score: f64, signal: &ScanResult, account: &NormalizedAccount) -> Vec<RiskAdjustment> {
        let mut adjustments = Vec::new();

        if risk_score > 70.0 {
            // Suggest reducing position size
            let current_size = self.calculate_position_size(&signal.symbol, account, &PreTradeRiskCheck {
                can_proceed: true,
                risk_score,
                reason: "".to_string(),
                suggested_adjustments: vec![],
            }, None).unwrap_or(0.0);

            let scaled_size = current_size * (1.0 - (risk_score - 70.0) / 100.0);
            
            adjustments.push(RiskAdjustment {
                adjustment_type: RiskAdjustmentType::PositionSize,
                current_value: current_size,
                suggested_value: scaled_size,
                reason: format!("Reducing position size due to high risk score ({:.2})", risk_score),
            });
        }

        adjustments
    }

    pub async fn calculate_position_size(
        &self,
        symbol: &str,
        account: &NormalizedAccount,
        risk_check: &PreTradeRiskCheck,
        ml_prediction: Option<&MLModelOutput>
    ) -> Result<f64, String> {
        // Base position size calculation: a percentage of account balance
        let base_risk_amount = account.balance * self.account_risk_limits.risk_per_trade;
        
        // Adjust based on risk score (lower risk score = higher position size)
        let risk_adjustment = if risk_check.risk_score < 50.0 {
            1.0 + (50.0 - risk_check.risk_score) / 100.0
        } else {
            1.0 - (risk_check.risk_score - 50.0) / 100.0
        }.max(0.1); // Don't go below 10% of base size

        // Adjust based on ML confidence (higher confidence = higher position size)
        let confidence_adjustment = if let Some(pred) = ml_prediction {
            0.5 + (pred.confidence / 100.0) / 2.0 // Range from 0.5 to 1.0
        } else {
            0.7 // Default confidence if no ML prediction
        };

        // Apply maximum position size limit
        let max_position_value = account.balance * self.position_limits.max_position_size;

        let adjusted_risk_amount = base_risk_amount * risk_adjustment * confidence_adjustment;
        let final_risk_amount = adjusted_risk_amount.min(max_position_value);

        // Calculate position size based on entry price
        let entry_price = 100.0; // Placeholder - in reality this would come from signal or market data
        if entry_price <= 0.0 {
            return Err("Invalid entry price for position sizing calculation".to_string());
        }

        Ok(final_risk_amount / entry_price)
    }

    pub async fn calculate_exit_levels(
        &self,
        symbol: &str,
        signal_score: f64,
        account: &NormalizedAccount,
        ml_prediction: Option<&MLModelOutput>
    ) -> Result<(f64, f64), String> {
        // Placeholder prices - in reality these would come from market data
        let entry_price = 100.0;
        let current_price = 100.0;

        // Calculate stop-loss based on risk management
        let risk_percentage = 0.02; // 2% stop-loss by default
        let stop_loss = if signal_score > 70.0 {
            // For buy signals (high score), stop loss below entry
            entry_price * (1.0 - risk_percentage)
        } else {
            // For sell signals (low score), stop loss above entry
            entry_price * (1.0 + risk_percentage)
        };

        // Calculate take-profit based on signal strength and ML prediction
        let profit_target = if let Some(prediction) = ml_prediction {
            if signal_score > 70.0 {
                // For buy signals, take profit based on prediction
                entry_price * (1.0 + (prediction.prediction / 100.0) * 0.5) // Conservative: 50% of predicted movement
            } else {
                // For sell signals
                entry_price * (1.0 - (prediction.prediction / 100.0) * 0.5)
            }
        } else {
            // Default take-profit based on signal score
            if signal_score > 70.0 {
                entry_price * 1.05 // 5% take-profit for strong buy signals
            } else {
                entry_price * 0.95 // 5% take-profit for strong sell signals (short)
            }
        };

        Ok((stop_loss, profit_target))
    }
}

#[derive(Debug, Clone)]
pub struct OrderManager;

impl OrderManager {
    pub fn new() -> Self {
        OrderManager
    }

    pub async fn submit_order(&self, order: &mut NormalizedOrder) -> Result<String, ExecutionError> {
        // In a real implementation, this would submit the order to the actual broker
        // For now, we'll just generate a fake order ID and mark it as submitted
        let order_id = format!("ORDER_{}_{}", order.symbol, Utc::now().timestamp());
        order.broker_order_id = Some(order_id.clone());
        
        Ok(order_id)
    }

    pub async fn cancel_order(&self, order_id: &str) -> Result<(), ExecutionError> {
        // In a real implementation, this would cancel the order on the broker
        println!("Attempting to cancel order: {}", order_id);
        Ok(())
    }

    pub async fn get_order_status(&self, order_id: &str) -> Result<OrderStatus, ExecutionError> {
        // In a real implementation, this would query the broker for order status
        Ok(OrderStatus::New)
    }
}

#[derive(Debug, Clone)]
pub struct PositionManager {
    pub positions: HashMap<String, NormalizedPosition>,
    pub pending_executions: Vec<String>,
    pub position_history: Vec<TradeRecord>,
}

#[derive(Debug, Clone)]
pub struct TradeRecord {
    pub execution_id: String,
    pub symbol: String,
    pub side: OrderSide,
    pub quantity: f64,
    pub entry_price: f64,
    pub exit_price: Option<f64>,
    pub entry_time: DateTime<Utc>,
    pub exit_time: Option<DateTime<Utc>>,
    pub pnl: Option<f64>,
    pub fees: f64,
    pub status: TradeStatus,
}

#[derive(Debug, Clone, PartialEq)]
pub enum TradeStatus {
    Open,
    Closed,
    Liquidated,
}

impl PositionManager {
    pub fn new() -> Self {
        PositionManager {
            positions: HashMap::new(),
            pending_executions: Vec::new(),
            position_history: Vec::new(),
        }
    }

    pub fn track_pending_execution(&mut self, execution_id: &str) {
        self.pending_executions.push(execution_id.to_string());
    }

    pub async fn update_position(&mut self, execution_id: &str, execution: &ActiveExecution) -> Result<(), ExecutionError> {
        // Update the position based on execution details
        let symbol = &execution.order.symbol;

        if let Some(mut position) = self.positions.get_mut(symbol) {
            // Store old quantity before update
            let old_qty = position.qty;

            // Update existing position
            if execution.order.side == OrderSide::Buy {
                // Increase long position or decrease short position
                let new_qty = old_qty + execution.filled_quantity;

                if execution.avg_fill_price.is_some() {
                    let fill_price = execution.avg_fill_price.unwrap();

                    // Correct average price calculation:
                    // (old_value + new_value) / total_quantity
                    // old_value = position.avg_entry_price * old_qty
                    // new_value = fill_price * execution.filled_quantity
                    position.avg_entry_price = (position.avg_entry_price * old_qty +
                                               fill_price * execution.filled_quantity) /
                                               new_qty;

                    // Update cost basis correctly
                    position.cost_basis = position.avg_entry_price * new_qty;

                    // Update market value
                    position.market_value = fill_price * new_qty;
                    position.current_price = fill_price;
                }

                // Update quantity after calculating average price
                position.qty = new_qty;
            } else {
                // Decrease long position or increase short position (sell)
                let new_qty = old_qty - execution.filled_quantity;
                position.qty = new_qty;

                // When selling, average entry price stays the same
                // Update market value based on current position
                if execution.avg_fill_price.is_some() {
                    let fill_price = execution.avg_fill_price.unwrap();
                    position.market_value = fill_price * new_qty.abs();
                    position.current_price = fill_price;

                    // Calculate realized P&L on the sold portion
                    let realized_pnl = (fill_price - position.avg_entry_price) * execution.filled_quantity;
                    position.realized_pl += realized_pnl;
                }

                // Update cost basis
                position.cost_basis = position.avg_entry_price * new_qty.abs();
            }

            position.last_updated = Utc::now();
        } else {
            // Create new position
            let new_position = NormalizedPosition {
                symbol: symbol.clone(),
                asset_id: execution.order.symbol.clone(), // In a real system, this would be the proper asset ID
                exchange: execution.order.broker_name.clone(), // Use broker name as exchange placeholder
                asset_class: "STOCK".to_string(), // Placeholder
                avg_entry_price: execution.avg_fill_price.unwrap_or(0.0),
                qty: execution.filled_quantity,
                side: if execution.order.side == OrderSide::Buy { crate::brokers::models::PositionSide::Long } else { crate::brokers::models::PositionSide::Short },
                market_value: execution.avg_fill_price.unwrap_or(0.0) * execution.filled_quantity,
                cost_basis: execution.avg_fill_price.unwrap_or(0.0) * execution.filled_quantity,
                unrealized_pl: 0.0, // Would be calculated based on current market price
                unrealized_plpc: 0.0, // Percentage change
                current_price: execution.avg_fill_price.unwrap_or(0.0),
                lastday_price: 0.0, // Previous day's price
                change_today: 0.0, // Today's price change
                broker_name: execution.order.broker_name.clone(),
                account_id: execution.order.account_id.clone(),
                opened_at: Utc::now(),
                last_updated: Utc::now(),
                position_size_usd: execution.avg_fill_price.unwrap_or(0.0) * execution.filled_quantity,
                days_held: 0,
                realized_pl: 0.0,
                adx_trend_strength: None,
                volatility: None,
            };
            
            self.positions.insert(symbol.clone(), new_position);
        }

        // Move execution from pending to completed
        self.pending_executions.retain(|id| id != execution_id);

        Ok(())
    }

    pub fn get_position(&self, symbol: &str) -> Option<&NormalizedPosition> {
        self.positions.get(symbol)
    }

    pub fn get_position_mut(&mut self, symbol: &str) -> Option<&mut NormalizedPosition> {
        self.positions.get_mut(symbol)
    }

    pub fn get_all_positions(&self) -> Vec<&NormalizedPosition> {
        self.positions.values().collect()
    }

    pub fn close_position(&mut self, symbol: &str) -> Result<f64, ExecutionError> {
        if let Some(position) = self.positions.remove(symbol) {
            // Record the closed position in history
            let trade_record = TradeRecord {
                execution_id: format!("CLOSE_{}_{}", symbol, Utc::now().timestamp()),
                symbol: symbol.to_string(),
                side: if position.side == crate::brokers::models::PositionSide::Long { OrderSide::Sell } else { OrderSide::Buy },
                quantity: position.qty,
                entry_price: position.avg_entry_price,
                exit_price: Some(position.current_price),
                entry_time: position.opened_at,
                exit_time: Some(Utc::now()),
                pnl: Some(position.unrealized_pl), // For closed positions, this becomes realized P&L
                fees: 0.0, // Placeholder
                status: TradeStatus::Closed,
            };

            self.position_history.push(trade_record);

            Ok(position.unrealized_pl)
        } else {
            Err(ExecutionError::PositionNotFound(symbol.to_string()))
        }
    }
}

#[derive(Debug, Clone)]
pub struct TradeLogger;

impl TradeLogger {
    pub fn new() -> Self {
        TradeLogger
    }

    pub async fn log_new_trade_attempt(&self, execution_id: &str, signal: &ScanResult, account: &NormalizedAccount) {
        println!(
            "New trade logged - Execution ID: {}, Symbol: {}, Account: {}, Score: {}",
            execution_id, signal.symbol, account.account_id, signal.score
        );
        // In a real implementation, this would log to a database or file
    }

    pub async fn log_trade_cancellation(&self, execution_id: &str, execution: &ActiveExecution) {
        println!("Trade cancelled - Execution ID: {}, Symbol: {}", execution_id, execution.order.symbol);
        // In a real implementation, this would log to a database or file
    }

    pub async fn log_trade_exit(&self, execution_id: &str, pnl: f64, fees: f64) {
        println!("Trade exited - Execution ID: {}, P&L: ${:.2}, Fees: ${:.2}", execution_id, pnl, fees);
        // In a real implementation, this would log to a database or file
    }

    pub async fn log_risk_event(&self, event_type: &str, details: &str) {
        println!("Risk event logged - Type: {}, Details: {}", event_type, details);
        // In a real implementation, this would log to a database or file
    }

    pub async fn log_execution_cleanup(&self, execution_id: &str, execution: &ActiveExecution) {
        println!(
            "Execution cleaned up - ID: {}, Symbol: {}, Status: {:?}, Completed: {:?}",
            execution_id,
            execution.order.symbol,
            execution.status,
            execution.completed_at
        );
        // In a real implementation, this would log to a database or file
    }
}

#[derive(Debug, Clone)]
pub struct ExecutionModes {
    pub current_mode: ExecutionMode,
    pub allowed_modes: Vec<ExecutionMode>,
    pub time_based_rules: Vec<TimeBasedExecutionRule>,
    pub market_condition_rules: Vec<MarketConditionRule>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ExecutionMode {
    AlertOnly,        // Notify only, no automatic execution
    RequestPermission, // Ask for permission before executing
    FullyAutomated,   // Execute automatically
}

#[derive(Debug, Clone)]
pub struct TimeBasedExecutionRule {
    pub start_time: chrono::NaiveTime,
    pub end_time: chrono::NaiveTime,
    pub day_of_week: Option<chrono::Weekday>,
    pub execution_mode: ExecutionMode,
}

#[derive(Debug, Clone)]
pub struct MarketConditionRule {
    pub condition: MarketCondition,
    pub execution_mode_override: ExecutionMode,
}

#[derive(Debug, Clone)]
pub enum MarketCondition {
    HighVolatility,
    LowLiquidity,
    MarketHoliday,
    PreMarket,
    PostMarket,
    CircuitBreaker,
}

impl Default for ExecutionModes {
    fn default() -> Self {
        ExecutionModes {
            current_mode: ExecutionMode::FullyAutomated,
            allowed_modes: vec![
                ExecutionMode::AlertOnly,
                ExecutionMode::RequestPermission,
                ExecutionMode::FullyAutomated,
            ],
            time_based_rules: vec![],
            market_condition_rules: vec![
                MarketConditionRule {
                    condition: MarketCondition::CircuitBreaker,
                    execution_mode_override: ExecutionMode::AlertOnly,
                },
                MarketConditionRule {
                    condition: MarketCondition::HighVolatility,
                    execution_mode_override: ExecutionMode::RequestPermission,
                },
            ],
        }
    }
}

impl ExecutionModes {
    pub fn get_current_mode(&self) -> ExecutionMode {
        self.current_mode.clone()
    }

    pub fn set_execution_mode(&mut self, mode: ExecutionMode) -> Result<(), String> {
        if self.allowed_modes.contains(&mode) {
            self.current_mode = mode;
            Ok(())
        } else {
            Err(format!("Execution mode {:?} is not allowed", mode))
        }
    }

    pub fn update_for_market_conditions(&mut self, conditions: &[MarketCondition]) {
        for condition in conditions {
            if let Some(rule) = self.market_condition_rules.iter()
                .find(|r| &r.condition == condition) {
                self.current_mode = rule.execution_mode_override.clone();
                return; // Override with the first matching condition
            }
        }
    }
}

#[derive(Debug, Clone)]
pub enum ExecutionError {
    RiskLimitExceeded(String),
    ValidationError(String),
    InsufficientFunds(String),
    InvalidExecutionId(String),
    PositionNotFound(String),
    InvalidSignal(String),
    BrokerConnectionError(String),
    OrderRejection(String),
    NetworkError(String),
    Other(String),
}

impl From<String> for ExecutionError {
    fn from(error: String) -> Self {
        ExecutionError::Other(error)
    }
}

impl std::fmt::Display for ExecutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ExecutionError::RiskLimitExceeded(msg) => write!(f, "Risk limit exceeded: {}", msg),
            ExecutionError::ValidationError(msg) => write!(f, "Validation error: {}", msg),
            ExecutionError::InsufficientFunds(msg) => write!(f, "Insufficient funds: {}", msg),
            ExecutionError::InvalidExecutionId(id) => write!(f, "Invalid execution ID: {}", id),
            ExecutionError::PositionNotFound(symbol) => write!(f, "Position not found: {}", symbol),
            ExecutionError::InvalidSignal(msg) => write!(f, "Invalid signal: {}", msg),
            ExecutionError::BrokerConnectionError(msg) => write!(f, "Broker connection error: {}", msg),
            ExecutionError::OrderRejection(msg) => write!(f, "Order rejected: {}", msg),
            ExecutionError::NetworkError(msg) => write!(f, "Network error: {}", msg),
            ExecutionError::Other(msg) => write!(f, "Error: {}", msg),
        }
    }
}

impl std::error::Error for ExecutionError {}