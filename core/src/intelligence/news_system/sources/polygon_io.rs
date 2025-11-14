use crate::intelligence::news_system::{NormalizedNews, NewsError};
use crate::intelligence::news_system::types::{NewsSource, NewsSourceError};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::hash::{Hash, Hasher};
use std::collections::hash_map::DefaultHasher;
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use futures_util::{StreamExt, SinkExt};
use async_trait::async_trait;
use tokio::time::{sleep, Duration};
use serde_json::json;
use reqwest::Url;

const POLYGON_IO_REST_LIMIT: u32 = 1000; // Polygon.io allows up to 1000 articles per REST call

/// Configuration for Polygon.io integration
#[derive(Clone)]
pub struct PolygonIoConfig {
    pub api_key: String,
    pub base_url: String,
    pub websocket_url: String,
}

impl PolygonIoConfig {
    /// Create a new validated configuration
    /// Returns an error if API key is missing or empty
    pub fn new() -> Result<Self, String> {
        let api_key = std::env::var("POLYGON_IO_KEY")
            .map_err(|_| "POLYGON_IO_KEY environment variable is not set".to_string())?;

        if api_key.trim().is_empty() {
            return Err("POLYGON_IO_KEY environment variable is empty".to_string());
        }

        Ok(PolygonIoConfig {
            api_key,
            base_url: "https://api.polygon.io/v2".to_string(),
            websocket_url: "wss://socket.polygon.io/stocks".to_string(),
        })
    }

    /// Create configuration with a provided API key (for testing)
    pub fn with_api_key(api_key: String) -> Result<Self, String> {
        if api_key.trim().is_empty() {
            return Err("API key cannot be empty".to_string());
        }

        Ok(PolygonIoConfig {
            api_key,
            base_url: "https://api.polygon.io/v2".to_string(),
            websocket_url: "wss://socket.polygon.io/stocks".to_string(),
        })
    }
}

impl Default for PolygonIoConfig {
    fn default() -> Self {
        PolygonIoConfig {
            api_key: std::env::var("POLYGON_IO_KEY").unwrap_or_default(),
            base_url: "https://api.polygon.io/v2".to_string(),
            websocket_url: "wss://socket.polygon.io/stocks".to_string(), // Or /forex, /crypto
        }
    }
}

/// Polygon.io implementation of the NewsSource trait
pub struct PolygonIoNewsSource {
    config: PolygonIoConfig,
    client: reqwest::Client,
    news_sender: Option<mpsc::Sender<NormalizedNews>>, // Channel to send real-time news to aggregator
}

impl PolygonIoNewsSource {
    /// Create a new PolygonIoNewsSource with validated configuration
    pub fn new(config: PolygonIoConfig) -> Result<Self, String> {
        // Validate API key is not empty
        if config.api_key.trim().is_empty() {
            return Err("Polygon.io API key is empty. Please set the POLYGON_IO_KEY environment variable.".to_string());
        }

        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .map_err(|e| format!("Failed to build HTTP client: {}", e))?;

        Ok(PolygonIoNewsSource {
            config,
            client,
            news_sender: None,
        })
    }

    /// Create a new instance from environment (convenience method)
    pub fn from_env() -> Result<Self, String> {
        let config = PolygonIoConfig::new()?;
        Self::new(config)
    }

    pub async fn connect_websocket(
        &mut self,
        news_sender: mpsc::Sender<NormalizedNews>,
    ) -> Result<(), NewsError> {
        self.news_sender = Some(news_sender.clone());
        let url = Url::parse(&self.config.websocket_url)
            .map_err(|e| NewsError::NetworkError(format!("Invalid WebSocket URL: {}", e)))?;

        let (ws_stream, _) = connect_async(url).await
            .map_err(|e| NewsError::NetworkError(format!("Failed to connect to WebSocket: {}", e)))?;

        let (mut write, mut read) = ws_stream.split();

        // Send authentication message
        let auth_msg = json!({
            "action": "auth",
            "params": self.config.api_key
        }).to_string();
        write.send(Message::Text(auth_msg)).await
            .map_err(|e| NewsError::NetworkError(format!("Failed to send auth message: {}", e)))?;

        // Subscribe to a news channel (Polygon.io news is often via reference data API and not streaming via websocket)
        // For stocks, often symbols are subscribed for trades/quotes. 
        // Assuming 'news' might come from a general channel or a specific data stream if available.
        // For simplicity, we'll imagine a 'news' action here, but in reality, Polygon.io news is primarily REST-based.
        // If Polygon.io offered a real-time news stream similar to a trades/quotes stream, the action would be different.
        let subscribe_msg = json!({
            "action": "subscribe",
            "params": "news"
        }).to_string(); // This 'news' parameter is speculative; Polygon.io's official docs focus on trades/quotes over WS
       
        write.send(Message::Text(subscribe_msg)).await
            .map_err(|e| NewsError::NetworkError(format!("Failed to send subscribe message: {}", e)))?;

        // Spawn a task to handle incoming messages
        tokio::spawn(async move {
            while let Some(message) = read.next().await {
                match message {
                    Ok(msg) => {
                        let text = msg.to_string();
                        // Polygon.io WebSocket messages are typically for trades, quotes, etc., not news articles directly.
                        // We'll simulate parsing a news message if it were to come through here.
                        // Real implementation would involve parsing actual Polygon.io WebSocket news message format.
                        if text.contains("auth_success") {
                            println!("Polygon.io WebSocket authenticated successfully.");
                            continue;
                        }
                        if let Ok(json_msg) = serde_json::from_str::<serde_json::Value>(&text) {
                            // This is a placeholder for actual real-time news parsing logic
                            if json_msg["ev"].as_str() == Some("CN") { // Example for simulated news event
                                println!("Received simulated Polygon.io news event: {}", json_msg);
                                // In a real scenario, deserialize into a PolygonIoArticle and then normalize.
                                // For now, we'll just log and create a dummy NormalizedNews
                                let dummy_news = NormalizedNews {
                                    id: format!("polygon_ws_{}", Utc::now().timestamp_nanos_opt().unwrap_or(0)),
                                    title: format!("Real-time News: {}", json_msg["T"].as_str().unwrap_or("Unknown")), // Ticker
                                    summary: format!("WebSocket update for {}: {}", json_msg["T"].as_str().unwrap_or("Unknown"), &text),
                                    content: Some(text.clone()),
                                    url: format!("ws://polygon.io/{:?}", json_msg["T"].as_str().unwrap_or("Unknown")),
                                    image_url: None,
                                    source: "PolygonIo_WS".to_string(),
                                    source_type: "PolygonIo".to_string(),
                                    source_name: "PolygonIo_WS".to_string(),
                                    author: Some("Polygon.io".to_string()),
                                    published_at: Utc::now(),
                                    symbols: vec![json_msg["T"].as_str().unwrap_or("UNK").to_string()],
                                    sentiment_score: Some(0.0),
                                    sentiment_magnitude: Some(0.0),
                                    relevance_score: Some(0.5),
                                    language: Some("en".to_string()),
                                    categories: vec!["realtime".to_string()],
                                    topics: vec![],
                                    keywords: vec![],
                                    entities: vec![],
                                    source_reliability: Some(0.8),
                                    credibility_score: Some(0.7),
                                    news_type: "financial".to_string(),
                                    market_impact: None,
                                    volatility_prediction: None,
                                    geopolitical_relevance: None,
                                    disaster_relevance: None,
                                    duplicate_of: None,
                                    is_duplicate: false,
                                    tags: vec![],
                                    sectors: vec![],
                                    confidence: 50.0,
                                    status: crate::intelligence::news_system::EventStatus::Active,
                                    affected_regions: vec![],
                                    estimated_affected_population: None,
                                    estimated_economic_impact: None,
                                    disaster_type: None,
                                    severity_score: 0.0,
                                };
                                if let Err(e) = news_sender.send(dummy_news).await {
                                    eprintln!("Failed to send real-time news: {}", e);
                                }
                            } else {
                                // println!("Received non-news WebSocket message: {}", text);
                            }
                        }
                    },
                    Err(e) => {
                        eprintln!("Polygon.io WebSocket error: {}", e);
                        // Implement reconnection logic here
                        break;
                    }
                }
            }
            eprintln!("Polygon.io WebSocket connection closed.");
        });

        Ok(())
    }

    /// Fetch news by symbol using REST API for Polygon.io. Supports pagination.
    async fn fetch_news_by_symbol_internal(&self, symbol: &str) -> Result<Vec<NormalizedNews>, NewsError> {
        let encoded_symbol = urlencoding::encode(symbol);
        let mut all_articles = Vec::new();
        let mut page_cursor: Option<String> = None; // Polygon.io uses next_url for pagination

        loop {
            let mut url = format!(
                "{}/reference/news?ticker={}&limit={}&apiKey={}",
                self.config.base_url, encoded_symbol, POLYGON_IO_REST_LIMIT, self.config.api_key
            );

            if let Some(cursor) = &page_cursor {
                // Polygon.io pagination is typically done via a 'next_url' in the response
                // For simplicity, we assume a direct 'cursor' parameter if next_url is not readily available for modification.
                // A real implementation would parse 'next_url' from previous response and use that URL directly.
                url = cursor.clone(); // If Polygon.io provided full next_url in previous response
            }

            let (articles, next_url) = self.fetch_and_parse_rest_news(&url).await?;
            all_articles.extend(articles);

            if let Some(n_url) = next_url {
                page_cursor = Some(n_url);
                sleep(Duration::from_millis(200)).await; // Be kind to the API, add a small delay
            } else {
                break;
            }
        }

        Ok(all_articles)
    }

    /// Fetch general market news using REST API for Polygon.io. Supports pagination.
    async fn fetch_general_news(&self) -> Result<Vec<NormalizedNews>, NewsError> {
        let mut all_articles = Vec::new();
        let mut page_cursor: Option<String> = None;

        loop {
            let mut url = format!(
                "{}/reference/news?limit={}&apiKey={}",
                self.config.base_url, POLYGON_IO_REST_LIMIT, self.config.api_key
            );

            if let Some(cursor) = &page_cursor {
                url = cursor.clone(); // Use the full next_url provided by Polygon.io
            }

            let (articles, next_url) = self.fetch_and_parse_rest_news(&url).await?;
            all_articles.extend(articles);

            if let Some(n_url) = next_url {
                page_cursor = Some(n_url);
                sleep(Duration::from_millis(200)).await; // Small delay for sequential requests
            } else {
                break;
            }
        }
        Ok(all_articles)
    }

    /// Internal method to fetch and parse news from REST URL, returning articles and next_url for pagination
    async fn fetch_and_parse_rest_news(&self, url: &str) -> Result<(Vec<NormalizedNews>, Option<String>), NewsError> {
        let response = self
            .client
            .get(url)
            .header("Authorization", format!("Bearer {}", self.config.api_key))
            .send()
            .await
            .map_err(|e| NewsError::NetworkError(e.to_string()))?;

        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().await.unwrap_or_else(|_| "Unknown error".to_string());
            // Specific error handling for Polygon.io API
            if status == reqwest::StatusCode::UNAUTHORIZED {
                return Err(NewsError::AuthenticationError);
            } else if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                return Err(NewsError::ApiError(format!("rateLimited: {}", text)));
            }
            return Err(NewsError::ApiError(format!(
                "HTTP {}: {}",
                status,
                text
            )));
        }

        let json_value: serde_json::Value = response
            .json()
            .await
            .map_err(|e| NewsError::ParseError(e.to_string()))?;


        if let Some(error_message) = json_value["error"].as_str() {
            return Err(NewsError::ApiError(format!("Polygon.io API Error: {}", error_message)));
        }
        if let Some(message) = json_value["message"].as_str() {
            return Err(NewsError::ApiError(format!("Polygon.io API Message: {}", message)));
        }

        let results_value = json_value.get("results")
            .ok_or_else(|| NewsError::ParseError("No 'results' field in Polygon.io response. Response: ".to_string() + &json_value.to_string()))?;

        let results: Vec<PolygonIoArticle> = serde_json::from_value(results_value.clone())
            .map_err(|e| NewsError::ParseError(format!("Failed to parse Polygon.io articles: {}", e.to_string())))?;

        let mut normalized_news = Vec::new();
        for article in results {
            // Basic validation for articles
            if article.title.is_empty() || article.article_url.is_empty() {
                eprintln!("Skipping Polygon.io article due to missing title or URL.");
                continue;
            }
            if let Some(normalized) = self.normalize_article(article, "PolygonIo").await {
                normalized_news.push(normalized);
            }
        }

        let next_url = json_value["next_url"].as_str().map(|s| s.to_string());
        Ok((normalized_news, next_url))
    }

    /// Convert Polygon.io article to NormalizedNews
    async fn normalize_article(&self, article: PolygonIoArticle, source_name: &str) -> Option<NormalizedNews> {
        let symbols = if let Some(ticker) = article.ticker {
            vec![ticker]
        } else {
            // Attempt to extract from title/description if ticker is missing
            let combined_text = format!("{} {}", article.title, article.description.as_deref().unwrap_or(""));
            // This would ideally use a more robust symbol extractor, similar to NewsAPI's enhanced one
            self.extract_symbols_from_text(&combined_text)
        };

        // Using basic sentiment analysis inherited from NewsApiSource-like implementation
        let (sentiment_score, sentiment_magnitude) = self.calculate_sentiment(&article.title).await;

        let published_at = match DateTime::parse_from_rfc3339(&article.published_utc) {
            Ok(dt) => dt.with_timezone(&Utc),
            Err(e) => {
                eprintln!("Failed to parse published_utc timestamp from Polygon.io: {} - Error: {}", article.published_utc, e);
                Utc::now()
            }
        };

        Some(NormalizedNews {
            id: format!("polygon_{}", article.id.unwrap_or_else(|| {
                let mut hasher = DefaultHasher::new();
                article.article_url.hash(&mut hasher);
                hasher.finish().to_string()
            })),
            title: article.title,
            summary: article.description.as_ref().map(|d| d.clone()).unwrap_or_default(),
            content: article.content.clone().or_else(|| article.description.as_ref().map(|d| d.clone())),
            url: article.article_url.clone(),
            image_url: article.image_url,
            source: source_name.to_string(),
            source_type: "PolygonIo".to_string(),
            source_name: source_name.to_string(),
            author: article.author,
            published_at,
            symbols,
            sentiment_score: Some(sentiment_score),
            sentiment_magnitude: Some(sentiment_magnitude),
            relevance_score: Some(0.8), // Default relevance for now
            language: Some(article.publisher.homepage_url.split('.').nth(1).unwrap_or("en").to_string()), // Basic language guess from domain
            categories: article.keywords.unwrap_or_default(), // Using keywords as categories
            topics: vec![],
            keywords: vec![],
            entities: vec![],
            source_reliability: Some(0.8),
            credibility_score: Some(0.7),
            news_type: "financial".to_string(),
            market_impact: None,
            volatility_prediction: None,
            geopolitical_relevance: None,
            disaster_relevance: None,
            duplicate_of: None,
            is_duplicate: false,
            tags: vec![],
            sectors: vec![],
            confidence: 70.0, // Default confidence
            status: crate::intelligence::news_system::EventStatus::Active,
            affected_regions: vec![],
            estimated_affected_population: None,
            estimated_economic_impact: None,
            disaster_type: None,
            severity_score: 0.0,
        })
    }

    // Placeholder for symbol extraction, ideally using a centralized utility
    fn extract_symbols_from_text(&self, text: &str) -> Vec<String> {
        // This is a simplified version - in production, this would use a comprehensive symbol database
        // For now, mirroring the basic logic from NewsApiSource before its regex enhancement
        let common_financial_symbols = [
            "AAPL", "MSFT", "GOOGL", "AMZN", "TSLA", "META", "NVDA", "JPM", "JNJ", "V", 
            "WMT", "PG", "MA", "DIS", "ADBE", "CRM", "NFLX", "PYPL", "BA", "HD", "INTC",
            "VZ", "KO", "NKE", "MRK", "PFE", "XOM", "CVX", "IBM", "CSCO", "PEP", "T",
            "ABBV", "LLY", "AVGO", "TXN", "ACN", "BMY", "CMCSA", "DHR", "NEE", "HON", 
            "UNH", "WFC", "GS", "AXP", "CAT", "MMM", "MDT", "UNP", "TMO", "COP", "QCOM",
            "SPY", "QQQ", "IWM", "DIA", "GLD", "TLT", "VXX", "USO", "XLE", "XLF", "XLK"
        ];
        
        let mut found_symbols = Vec::new();
        let text_upper = text.to_uppercase();
        
        for symbol in &common_financial_symbols {
            if text_upper.contains(&format!(" {}", symbol)) || 
               text_upper.contains(&format!("{},", symbol)) ||
               text_upper.contains(&format!("{} ", symbol)) {
                if !found_symbols.contains(&symbol.to_string()) {
                    found_symbols.push(symbol.to_string());
                }
            }
        }
        
        found_symbols
    }

    /// Calculate sentiment score for an article title
    async fn calculate_sentiment(&self, text: &str) -> (f64, f64) {
        // This is a basic sentiment analysis based on keywords, should be centralized later
        let bullish_keywords = [
            "surge", "rally", "gain", "rise", "up", "bullish", "buy", "outperform", "beat",
            "exceed", "strong", "positive", "advance", "gain", "boost", "upgrade", "rebound",
            "profit", "earnings", "beats", "outlook", "optimistic", "growth", "expansion"
        ];
        
        let bearish_keywords = [
            "fall", "drop", "decline", "lose", "down", "bearish", "sell", "underperform", "miss",
            "disappoint", "weak", "negative", "plunge", "slide", "cut", "downgrade", "crash",
            "concern", "worry", "risk", "trouble", "decline", "loss", "misses", "pessimistic",
            "shrink", "contraction", "trouble", "problem", "issue", "declining"
        ];
        
        let text_lower = text.to_lowercase();
        let mut bullish_count = 0;
        let mut bearish_count = 0;
        
        for keyword in &bullish_keywords {
            if text_lower.contains(keyword) {
                bullish_count += 1;
            }
        }
        
        for keyword in &bearish_keywords {
            if text_lower.contains(keyword) {
                bearish_count += 1;
            }
        }
        
        let total_sentiment = (bullish_count + bearish_count) as f64;
        if total_sentiment == 0.0 {
            return (0.0, 0.0); // Neutral sentiment
        }
        
        let sentiment_score = if bullish_count > bearish_count {
            (bullish_count as f64 - bearish_count as f64) / total_sentiment
        } else if bearish_count > bullish_count {
            -(bearish_count as f64 - bullish_count as f64) / total_sentiment
        } else {
            0.0 // Equal bullish and bearish
        };
        
        let sentiment_magnitude = total_sentiment / 10.0; // Scale to 0-1 range (assuming max 10 sentiment words)
        let sentiment_magnitude = sentiment_magnitude.min(1.0);
        
        (sentiment_score, sentiment_magnitude)
    }
}

#[async_trait]
impl NewsSource for PolygonIoNewsSource {
    async fn fetch_news(&self, query: &str) -> Result<Vec<NormalizedNews>, NewsSourceError> {
        // If query is provided and not empty, fetch news by symbol; otherwise fetch general news
        let result = if !query.is_empty() {
            self.fetch_news_by_symbol_internal(query).await
        } else {
            self.fetch_general_news().await
        };

        result.map_err(|e| match e {
            NewsError::ApiError(msg) => NewsSourceError::ApiError(msg),
            NewsError::ParseError(msg) => NewsSourceError::ParseError(msg),
            NewsError::AuthenticationError => NewsSourceError::AuthenticationError("PolygonIo".to_string()),
            NewsError::RateLimit => NewsSourceError::RateLimitExceeded("PolygonIo".to_string()),
            NewsError::NetworkError(msg) => NewsSourceError::Other(format!("Network error: {}", msg)),
            NewsError::StorageError(msg) => NewsSourceError::Other(format!("Storage error: {}", msg)),
        })
    }

    async fn fetch_news_by_symbol(&self, symbol: &str) -> Result<Vec<NormalizedNews>, Box<dyn std::error::Error + Send + Sync>> {
        match self.fetch_news_by_symbol_internal(symbol).await {
            Ok(news) => Ok(news),
            Err(e) => {
                eprintln!("Error fetching news for symbol {} from Polygon.io: {}", symbol, e);
                Err(Box::new(e))
            },
        }
    }

    fn name(&self) -> &str {
        "PolygonIo"
    }
}

// Polygon.io specific API response structures

/// Main response structure from Polygon.io News API
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct PolygonIoApiResponse {
    pub results: Option<Vec<PolygonIoArticle>>,
    pub status: String,
    pub request_id: String,
    pub count: u32,
    pub next_url: Option<String>,
    pub results_count: u32,
    // success, error, message, or other fields may be present
}

/// Article structure from Polygon.io News API
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct PolygonIoArticle {
    pub id: Option<String>,
    pub ticker: Option<String>,
    pub title: String,
    pub author: Option<String>,
    pub description: Option<String>,
    pub article_url: String,
    pub published_utc: String,
    pub publisher: Publisher,
    pub image_url: Option<String>,
    pub keywords: Option<Vec<String>>,
    pub amp_url: Option<String>,
    pub content: Option<String>, // Added content field, sometimes present, often requires another API call
    // Other fields might be present depending on the endpoint like `score` for sentiment in other APIs
}

/// Publisher information for a Polygon.io news article
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Publisher {
    pub name: String,
    pub homepage_url: String,
    pub logo_url: String,
    pub favicon_url: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio;
    use wiremock::{matchers::{method, path, query_param, header}, Mock, MockServer, ResponseTemplate};
    use serde_json::json;

    // Helper to create a mock Polygon.io article
    fn create_mock_polygon_article(title: &str, ticker: Option<&str>, description: &str, url: &str, published_utc: &str, id: Option<&str>) -> PolygonIoArticle {
        PolygonIoArticle {
            id: id.map(|s| s.to_string()),
            ticker: ticker.map(|s| s.to_string()),
            title: title.to_string(),
            author: Some("Mock Author".to_string()),
            description: Some(description.to_string()),
            article_url: url.to_string(),
            published_utc: published_utc.to_string(),
            publisher: Publisher {
                name: "Mock Publisher".to_string(),
                homepage_url: "http://mockpublisher.com".to_string(),
                logo_url: "http://mockpublisher.com/logo.png".to_string(),
                favicon_url: "http://mockpublisher.com/favicon.ico".to_string(),
            },
            image_url: None,
            keywords: Some(vec!["mock".to_string()]),
            amp_url: None,
            content: Some("Mock content.".to_string()),
        }
    }

    #[tokio::test]
    async fn test_polygon_io_source_creation() {
        let config = PolygonIoConfig::with_api_key("test_key".to_string()).unwrap();
        let source = PolygonIoNewsSource::new(config).unwrap();
        assert_eq!(source.name(), "PolygonIo");
    }

    #[tokio::test]
    async fn test_normalize_article_no_ticker() {
        let config = PolygonIoConfig::with_api_key("test_key".to_string()).unwrap();
        let source = PolygonIoNewsSource::new(config).unwrap();
        let article = create_mock_polygon_article(
            "General Market News", 
            None, 
            "Some description", 
            "http://someurl.com", 
            &Utc::now().to_rfc3339(),
            Some("1")
        );
        let normalized = source.normalize_article(article, "PolygonIo").await.unwrap();
        assert!(normalized.symbols.is_empty()); // Should be empty if no ticker and basic symbol extraction finds none
    }

    #[tokio::test]
    async fn test_fetch_general_news_rest_success() {
        let mock_server = MockServer::start().await;
        let current_time = Utc::now().to_rfc3339();
        let article1 = create_mock_polygon_article("General News 1", None, "Desc 1", "http://url1.com", &current_time, Some("id1"));
        let article2 = create_mock_polygon_article("General News 2", None, "Desc 2", "http://url2.com", &current_time, Some("id2"));

        Mock::given(method("GET"))
            .and(path("/v2/reference/news"))
            .and(query_param("limit", POLYGON_IO_REST_LIMIT.to_string()))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "results": [article1, article2],
                "status": "ok",
                "request_id": "req1",
                "count": 2,
                "results_count": 2,
                "next_url": null
            })))
            .mount(&mock_server)
            .await;

        let mut config = PolygonIoConfig::with_api_key("test_key".to_string()).unwrap();
        config.base_url = mock_server.uri();
        config.websocket_url = "ws://test.polygon.io".to_string();
        let source = PolygonIoNewsSource::new(config).unwrap();

        let news = source.fetch_news("").await.unwrap();
        assert_eq!(news.len(), 2);
        assert_eq!(news[0].title, "General News 1");
        assert_eq!(news[1].title, "General News 2");
    }

    #[tokio::test]
    async fn test_fetch_news_by_symbol_rest_pagination() {
        let mock_server = MockServer::start().await;
        let current_time = Utc::now().to_rfc3339();

        // Page 1 response
        let article1 = create_mock_polygon_article("AAPL News 1", Some("AAPL"), "Desc 1", "http://url_aapl1.com", &current_time, Some("aapl1"));
        let article2 = create_mock_polygon_article("AAPL News 2", Some("AAPL"), "Desc 2", "http://url_aapl2.com", &current_time, Some("aapl2"));
        Mock::given(method("GET"))
            .and(path("/v2/reference/news"))
            .and(query_param("ticker", "AAPL"))
            .and(query_param("limit", POLYGON_IO_REST_LIMIT.to_string()))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "results": [article1, article2],
                "status": "ok",
                "request_id": "req_aapl_1",
                "count": 2,
                "results_count": 2,
                "next_url": format!("{}/v2/reference/news?ticker=AAPL&limit={}&cursor=page2", mock_server.uri(), POLYGON_IO_REST_LIMIT) // Mock next_url
            })))
            .up_to_n_times(1)
            .mount(&mock_server)
            .await;
        
        // Page 2 response
        let article3 = create_mock_polygon_article("AAPL News 3", Some("AAPL"), "Desc 3", "http://url_aapl3.com", &current_time, Some("aapl3"));
        Mock::given(method("GET"))
            .and(path("/v2/reference/news"))
            .and(query_param("ticker", "AAPL"))
            .and(query_param("limit", POLYGON_IO_REST_LIMIT.to_string()))
            .and(query_param("cursor", "page2")) // Match cursor for next page
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "results": [article3],
                "status": "ok",
                "request_id": "req_aapl_2",
                "count": 1,
                "results_count": 1,
                "next_url": null // No more pages
            })))
            .up_to_n_times(1)
            .mount(&mock_server)
            .await;

        let mut config = PolygonIoConfig::with_api_key("test_key".to_string()).unwrap();
        config.base_url = mock_server.uri();
        config.websocket_url = "ws://test.polygon.io".to_string();
        let source = PolygonIoNewsSource::new(config).unwrap();

        let news = source.fetch_news_by_symbol("AAPL").await.unwrap();
        assert_eq!(news.len(), 3);
        assert_eq!(news[0].title, "AAPL News 1");
        assert_eq!(news[2].title, "AAPL News 3");
    }

    #[tokio::test]
    async fn test_websocket_connection_and_auth() {
        // This test requires a real WebSocket server or a more complex mock specific to WS
        // For now, we'll mock the HTTP portion for auth and basic connection setup in unit test
        // This test only validates the initial connection attempt and auth message sending
        // A full functional test would require a compatible mock WebSocket server, which is beyond simple wiremock
        
        // Mock for the HTTP upgrade request (not fully simulating WS frames)
        // This part won't actually establish a WebSocket, but tests the error path if not handled.
        let server_uri = "ws://127.0.0.1:----/"; // A dummy, non-existent WS URL

        let mut config = PolygonIoConfig::with_api_key("test_key".to_string()).unwrap();
        config.websocket_url = server_uri.to_string();
        let mut source = PolygonIoNewsSource::new(config).unwrap();
        let (tx, mut rx) = mpsc::channel(100);

        // Attempt to connect; this will likely fail because the mock server doesn't support WS upgrade
        let result = source.connect_websocket(tx).await;
        assert!(result.is_err()); // Expect an error as it cannot connect to a dummy URI
    }

    #[tokio::test]
    async fn test_api_key_authentication_error() {
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v2/reference/news"))
            .and(header("Authorization", "Bearer wrong_key"))
            .respond_with(ResponseTemplate::new(401).set_body_json(json!({ "message": "invalid api key" })))
            .mount(&mock_server)
            .await;

        let mut config = PolygonIoConfig::with_api_key("wrong_key".to_string()).unwrap();
        config.base_url = mock_server.uri();
        config.websocket_url = "ws://test.polygon.io".to_string();
        let source = PolygonIoNewsSource::new(config).unwrap();

        let error = source.fetch_general_news().await.unwrap_err();
        match *error {
            NewsError::AuthenticationError => assert!(true),
            other => assert!(false, "Expected AuthenticationError, got: {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_api_rate_limit_error() {
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v2/reference/news"))
            .respond_with(ResponseTemplate::new(429).set_body_json(json!({ "message": "You have exceeded your API rate limit." })))
            .mount(&mock_server)
            .await;

        let mut config = PolygonIoConfig::with_api_key("test_key".to_string()).unwrap();
        config.base_url = mock_server.uri();
        config.websocket_url = "ws://test.polygon.io".to_string();
        let source = PolygonIoNewsSource::new(config).unwrap();

        let error = source.fetch_general_news().await.unwrap_err();
        match *error {
            NewsError::ApiError(msg) => assert!(msg.contains("rateLimited")),
            other => assert!(false, "Expected API Error with rateLimited, got: {:?}", other),
        }
    }
}