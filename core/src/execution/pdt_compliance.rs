// Pattern Day Trader (PDT) Rule Compliance Module
// Implements SEC/Finra Rule 4210 for Pattern Day Trader restrictions
// Requires $25,000 minimum equity for day trading

use crate::brokers::models::{NormalizedAccount, NormalizedPosition, OrderSide, PositionSide};
use crate::execution::types::{PDTStatus, DayTrade};
use chrono::{DateTime, Utc, Duration, NaiveDate};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PDTComplianceConfig {
    pub minimum_equity_requirement: f64,  // $25,000 for PDT
    pub day_trade_count_threshold: usize, // 3+ day trades in 5 business days triggers PDT status
    pub restriction_duration_days: i64,   // Duration of restriction (typically until account meets equity requirement)
    pub enable_pdt_protection: bool,      // Whether to enforce PDT rules
}

impl Default for PDTComplianceConfig {
    fn default() -> Self {
        Self {
            minimum_equity_requirement: 25000.0,
            day_trade_count_threshold: 3,
            restriction_duration_days: 90, // Until account meets equity requirement
            enable_pdt_protection: true,
        }
    }
}

/// Pattern Day Trader Compliance Manager
/// Manages PDT rule enforcement, day trade tracking, and account restrictions
pub struct PDTComplianceManager {
    config: PDTComplianceConfig,
    pdt_status: Arc<RwLock<PDTStatus>>,
    trade_history: Arc<RwLock<HashMap<String, Vec<DayTrade>>>>, // symbol -> day trades
    daily_trade_cache: Arc<RwLock<HashMap<NaiveDate, Vec<String>>>>, // date -> symbols traded
}

impl PDTComplianceManager {
    /// Create a new PDT compliance manager with default configuration
    pub fn new() -> Self {
        Self {
            config: PDTComplianceConfig::default(),
            pdt_status: Arc::new(RwLock::new(PDTStatus {
                is_pattern_day_trader: false,
                day_trades_used: 0,
                day_trades_remaining: 3,
                rolling_5_day_trades: Vec::new(),
                account_value: 0.0,
                meets_minimum_equity: false,
                restriction_active: false,
                restriction_lift_date: None,
            })),
            trade_history: Arc::new(RwLock::new(HashMap::new())),
            daily_trade_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Create a new PDT compliance manager with custom configuration
    pub fn with_config(config: PDTComplianceConfig) -> Self {
        Self {
            config,
            pdt_status: Arc::new(RwLock::new(PDTStatus {
                is_pattern_day_trader: false,
                day_trades_used: 0,
                day_trades_remaining: 3,
                rolling_5_day_trades: Vec::new(),
                account_value: 0.0,
                meets_minimum_equity: false,
                restriction_active: false,
                restriction_lift_date: None,
            })),
            trade_history: Arc::new(RwLock::new(HashMap::new())),
            daily_trade_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Check if a trade would constitute a day trade
    /// A day trade is when you buy and sell (or sell and buy) the same security on the same day
    pub fn is_day_trade(&self, symbol: &str, side: OrderSide, account_equity: f64, existing_positions: &[NormalizedPosition], trade_history: &[DayTrade]) -> bool {
        if !self.config.enable_pdt_protection {
            return false;
        }

        let today = Utc::now().date_naive();

        // Check if we're opening a position that closes an existing position from today
        for position in existing_positions {
            if position.symbol == symbol {
                // Convert PositionSide to OrderSide for comparison
                let position_side_as_order_side = match position.side {
                    PositionSide::Long => OrderSide::Buy,
                    PositionSide::Short => OrderSide::Sell,
                };
                
                // If we're taking an opposite position to an existing position from today, it's a day trade
                if (side == OrderSide::Buy && position_side_as_order_side == OrderSide::Sell) || // Buy to cover short
                   (side == OrderSide::Sell && position_side_as_order_side == OrderSide::Buy) {   // Sell long position
                    
                    // Check if there were opening trades today that this would close
                    for trade in trade_history {
                        // In DayTrade, the side field is OrderSide, not PositionSide
                        if trade.symbol == symbol && 
                           trade.entry_time.date_naive() == today &&
                           ((trade.side == OrderSide::Buy && position_side_as_order_side == OrderSide::Buy) || // Selling to close long opened today
                            (trade.side == OrderSide::Sell && position_side_as_order_side == OrderSide::Sell)) { // Buying to cover short opened today
                            return true;
                        }
                    }
                }
            }
        }

        false
    }

    /// Validate a potential trade against PDT rules
    pub fn validate_trade(&self, symbol: &str, side: OrderSide, account: &NormalizedAccount, existing_positions: &[NormalizedPosition]) -> Result<(), PDTValidationError> {
        if !self.config.enable_pdt_protection {
            return Ok(());
        }

        let pdt_status = self.pdt_status.read().unwrap();
        
        // Check if account meets minimum equity requirement
        if account.equity < self.config.minimum_equity_requirement {
            // Account doesn't meet minimum equity, check day trade restrictions
            if pdt_status.is_pattern_day_trader {
                // Pattern day trader with insufficient equity - check day trade limit
                if pdt_status.day_trades_remaining == 0 {
                    return Err(PDTValidationError::DayTradeLimitExceeded {
                        message: "Pattern Day Trader restriction: no day trades remaining".to_string(),
                        remaining_trades: 0,
                    });
                }
            } else {
                // Check if this trade would make the account a pattern day trader
                // If the account has already made 2 day trades in the past 5 business days
                let day_trades_in_5_days = self.get_day_trades_in_rolling_5_business_days();
                if day_trades_in_5_days >= (self.config.day_trade_count_threshold - 1) {
                    // This trade would make it 3+ day trades, triggering PDT status
                    return Err(PDTValidationError::ApproachingPatternDayTrader {
                        message: format!(
                            "Approaching Pattern Day Trader status: {} day trades in last 5 business days. Third day trade would trigger restrictions.",
                            day_trades_in_5_days
                        ),
                        day_trades_so_far: day_trades_in_5_days,
                    });
                }
            }
        }

        Ok(())
    }

    /// Process a completed trade for PDT tracking
    pub fn process_completed_trade(&self, trade: &DayTrade, account: &NormalizedAccount) {
        if !self.config.enable_pdt_protection {
            return;
        }

        let mut pdt_status = self.pdt_status.write().unwrap();
        
        // Update account value
        pdt_status.account_value = account.equity;
        pdt_status.meets_minimum_equity = account.equity >= self.config.minimum_equity_requirement;

        // Add the trade to rolling 5-day tracking
        pdt_status.rolling_5_day_trades.push(trade.clone());
        
        // Clean up trades older than 5 business days
        self.cleanup_old_trades(&mut pdt_status);

        // Check if this trade makes the account a pattern day trader
        let day_trades_in_5_days = pdt_status.rolling_5_day_trades.len();
        if day_trades_in_5_days >= self.config.day_trade_count_threshold && !pdt_status.meets_minimum_equity {
            pdt_status.is_pattern_day_trader = true;
            pdt_status.restriction_active = true;
            
            // Set remaining day trades based on whether account meets minimum equity
            if pdt_status.meets_minimum_equity {
                pdt_status.day_trades_remaining = usize::MAX; // Unlimited for accounts meeting equity requirement
            } else {
                pdt_status.day_trades_remaining = self.config.day_trade_count_threshold - day_trades_in_5_days;
                if pdt_status.day_trades_remaining > 0 {
                    pdt_status.day_trades_remaining -= 1; // This trade just used one
                } else {
                    pdt_status.day_trades_remaining = 0; // Already exceeded
                }
            }
        }

        // Update day trades used counter
        if trade.is_same_day {
            pdt_status.day_trades_used += 1;
        }
    }

    /// Update PDT status when account equity changes
    pub fn update_account_equity(&self, account: &NormalizedAccount) {
        let mut pdt_status = self.pdt_status.write().unwrap();
        pdt_status.account_value = account.equity;
        pdt_status.meets_minimum_equity = account.equity >= self.config.minimum_equity_requirement;

        // If account now meets minimum equity, lift restrictions
        if pdt_status.meets_minimum_equity {
            pdt_status.restriction_active = false;
            pdt_status.is_pattern_day_trader = false;
            pdt_status.day_trades_remaining = usize::MAX; // Unlimited
        }
    }

    /// Get current PDT status
    pub fn get_pdt_status(&self) -> PDTStatus {
        self.pdt_status.read().unwrap().clone()
    }

    /// Reset PDT tracking for a new trading session (should be called at market open)
    pub fn reset_daily_tracking(&self) {
        let mut pdt_status = self.pdt_status.write().unwrap();
        
        // Only clean up trades older than 5 business days, don't reset the entire status
        self.cleanup_old_trades(&mut pdt_status);
    }

    /// Get the number of day trades in the last 5 business days
    fn get_day_trades_in_rolling_5_business_days(&self) -> usize {
        let pdt_status = self.pdt_status.read().unwrap();
        let now = Utc::now();
        
        pdt_status.rolling_5_day_trades
            .iter()
            .filter(|trade| (now - trade.entry_time).num_days() <= 5)
            .count()
    }

    /// Clean up trades older than 5 business days
    fn cleanup_old_trades(&self, pdt_status: &mut PDTStatus) {
        let now = Utc::now();
        pdt_status.rolling_5_day_trades.retain(|trade| {
            (now - trade.entry_time).num_days() <= 5
        });
    }

    /// Manually set PDT status (useful for testing or account recovery)
    pub fn set_pdt_status(&self, status: PDTStatus) {
        let mut pdt_status = self.pdt_status.write().unwrap();
        *pdt_status = status;
    }

    /// Check if account is currently under PDT restrictions
    pub fn is_under_pdt_restriction(&self) -> bool {
        let pdt_status = self.pdt_status.read().unwrap();
        pdt_status.restriction_active && !pdt_status.meets_minimum_equity
    }

    /// Get remaining day trades allowed
    pub fn get_remaining_day_trades(&self) -> usize {
        let pdt_status = self.pdt_status.read().unwrap();
        if pdt_status.meets_minimum_equity {
            usize::MAX // Unlimited for accounts meeting equity requirement
        } else {
            pdt_status.day_trades_remaining
        }
    }

    /// Get number of day trades used in the last 5 business days
    pub fn get_day_trades_used(&self) -> usize {
        let pdt_status = self.pdt_status.read().unwrap();
        pdt_status.day_trades_used
    }
}

#[derive(Debug, Clone)]
pub enum PDTValidationError {
    DayTradeLimitExceeded {
        message: String,
        remaining_trades: usize,
    },
    ApproachingPatternDayTrader {
        message: String,
        day_trades_so_far: usize,
    },
    InsufficientEquity {
        message: String,
        current_equity: f64,
        required_equity: f64,
    },
}

impl std::fmt::Display for PDTValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PDTValidationError::DayTradeLimitExceeded { message, remaining_trades } => {
                write!(f, "PDT Error: {} ({} trades remaining)", message, remaining_trades)
            }
            PDTValidationError::ApproachingPatternDayTrader { message, day_trades_so_far } => {
                write!(f, "PDT Warning: {} ({} day trades so far)", message, day_trades_so_far)
            }
            PDTValidationError::InsufficientEquity { message, current_equity, required_equity } => {
                write!(f, "PDT Error: {} (Current: ${:.2}, Required: ${:.2})", message, current_equity, required_equity)
            }
        }
    }
}

impl std::error::Error for PDTValidationError {}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn test_pdt_compliance_creation() {
        let pdt_manager = PDTComplianceManager::new();
        let status = pdt_manager.get_pdt_status();
        
        assert_eq!(status.day_trades_remaining, 3);
        assert_eq!(status.meets_minimum_equity, false);
        assert_eq!(status.restriction_active, false);
    }

    #[test]
    fn test_account_meets_minimum_equity() {
        let pdt_manager = PDTComplianceManager::new();
        
        // Mock account with sufficient equity
        let mut account = NormalizedAccount {
            account_id: "test_account".to_string(),
            account_number: "12345".to_string(),
            account_type: crate::brokers::models::AccountType::Cash,
            status: crate::brokers::models::AccountStatus::Active,
            balance: 30000.0,
            equity: 30000.0,
            cash: 25000.0,
            buying_power: 30000.0,
            day_trade_count: 0,
            day_trade_buying_power: 0.0,
            reg_t_margin: 0.0,
            overnight_margin: 0.0,
            initial_margin_requirement: 0.0,
            maintenance_margin_requirement: 0.0,
        };
        
        pdt_manager.update_account_equity(&account);
        let status = pdt_manager.get_pdt_status();
        
        assert_eq!(status.meets_minimum_equity, true);
        assert_eq!(status.restriction_active, false);
    }

    #[test]
    fn test_approaching_pdt_status() {
        let pdt_manager = PDTComplianceManager::new();
        
        // Mock account with insufficient equity
        let account = NormalizedAccount {
            account_id: "test_account".to_string(),
            account_number: "12345".to_string(),
            account_type: crate::brokers::models::AccountType::Cash,
            status: crate::brokers::models::AccountStatus::Active,
            balance: 10000.0,
            equity: 10000.0,
            cash: 8000.0,
            buying_power: 10000.0,
            day_trade_count: 0,
            day_trade_buying_power: 0.0,
            reg_t_margin: 0.0,
            overnight_margin: 0.0,
            initial_margin_requirement: 0.0,
            maintenance_margin_requirement: 0.0,
        };
        
        // Add 2 day trades to the rolling window
        let now = Utc::now();
        let trade1 = DayTrade {
            symbol: "AAPL".to_string(),
            side: OrderSide::Buy,
            entry_time: now - Duration::days(1),
            exit_time: now - Duration::days(1),
            is_same_day: true,
        };
        
        let trade2 = DayTrade {
            symbol: "MSFT".to_string(),
            side: OrderSide::Buy,
            entry_time: now - Duration::days(2),
            exit_time: now - Duration::days(2),
            is_same_day: true,
        };
        
        {
            let mut status = pdt_manager.pdt_status.write().unwrap();
            status.rolling_5_day_trades.push(trade1);
            status.rolling_5_day_trades.push(trade2);
            status.account_value = 10000.0;
            status.meets_minimum_equity = false;
        }
        
        // This should return ApproachingPatternDayTrader error since we already have 2 day trades
        // and this would make it 3 (triggering PDT status)
        let positions = vec![]; // No existing positions
        let result = pdt_manager.validate_trade("TSLA", OrderSide::Buy, &account, &positions);

        match result {
            Err(PDTValidationError::ApproachingPatternDayTrader { .. }) => {
                // This is expected
            }
            Err(other) => assert!(false, "Expected ApproachingPatternDayTrader error, got: {:?}", other),
            Ok(_) => assert!(false, "Expected ApproachingPatternDayTrader error, but validation succeeded"),
        }
    }

    #[test]
    fn test_pdt_limit_exceeded() {
        let pdt_manager = PDTComplianceManager::new();
        
        // Set up account as pattern day trader with no remaining trades
        let mut status = pdt_manager.pdt_status.write().unwrap();
        status.is_pattern_day_trader = true;
        status.meets_minimum_equity = false;
        status.restriction_active = true;
        status.day_trades_remaining = 0;
        drop(status);
        
        // Mock account with insufficient equity
        let account = NormalizedAccount {
            account_id: "test_account".to_string(),
            account_number: "12345".to_string(),
            account_type: crate::brokers::models::AccountType::Cash,
            status: crate::brokers::models::AccountStatus::Active,
            balance: 10000.0,
            equity: 10000.0,
            cash: 8000.0,
            buying_power: 10000.0,
            day_trade_count: 0,
            day_trade_buying_power: 0.0,
            reg_t_margin: 0.0,
            overnight_margin: 0.0,
            initial_margin_requirement: 0.0,
            maintenance_margin_requirement: 0.0,
        };
        
        let positions = vec![]; // No existing positions
        let result = pdt_manager.validate_trade("AAPL", OrderSide::Buy, &account, &positions);

        match result {
            Err(PDTValidationError::DayTradeLimitExceeded { remaining_trades, .. }) => {
                assert_eq!(remaining_trades, 0);
            }
            Err(other) => assert!(false, "Expected DayTradeLimitExceeded error, got: {:?}", other),
            Ok(_) => assert!(false, "Expected DayTradeLimitExceeded error, but validation succeeded"),
        }
    }
}