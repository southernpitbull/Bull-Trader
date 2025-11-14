use crate::intelligence::news_system::{NormalizedNews, NewsError};
use crate::intelligence::news_system::types::{NewsSource, NewsSourceError};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::hash::{Hash, Hasher};
use std::collections::hash_map::DefaultHasher;
use tokio::time::{sleep, Duration};

const ALPHAVANTAGE_FREE_TIER_LIMIT_PER_MINUTE: u64 = 5;
const ALPHAVANTAGE_FREE_TIER_INTERVAL_SECS: u64 = 60 / ALPHAVANTAGE_FREE_TIER_LIMIT_PER_MINUTE; // 12 seconds per request

/// Configuration for Alpha Vantage integration
#[derive(Clone)]
pub struct AlphaVantageConfig {
    pub api_key: String,
    pub base_url: String,
    pub request_interval: Duration,
}

impl AlphaVantageConfig {
    /// Create a new validated configuration
    /// Returns an error if API key is missing or empty
    pub fn new() -> Result<Self, String> {
        let api_key = std::env::var("ALPHAVANTAGE_KEY")
            .map_err(|_| "ALPHAVANTAGE_KEY environment variable is not set".to_string())?;

        if api_key.trim().is_empty() {
            return Err("ALPHAVANTAGE_KEY environment variable is empty".to_string());
        }

        Ok(AlphaVantageConfig {
            api_key,
            base_url: "https://www.alphavantage.co".to_string(),
            request_interval: Duration::from_secs(ALPHAVANTAGE_FREE_TIER_INTERVAL_SECS),
        })
    }

    /// Create configuration with a provided API key (for testing)
    pub fn with_api_key(api_key: String) -> Result<Self, String> {
        if api_key.trim().is_empty() {
            return Err("API key cannot be empty".to_string());
        }

        Ok(AlphaVantageConfig {
            api_key,
            base_url: "https://www.alphavantage.co".to_string(),
            request_interval: Duration::from_secs(ALPHAVANTAGE_FREE_TIER_INTERVAL_SECS),
        })
    }
}

impl Default for AlphaVantageConfig {
    fn default() -> Self {
        AlphaVantageConfig {
            api_key: std::env::var("ALPHAVANTAGE_KEY").unwrap_or_default(),
            base_url: "https://www.alphavantage.co".to_string(),
            request_interval: Duration::from_secs(ALPHAVANTAGE_FREE_TIER_INTERVAL_SECS),
        }
    }
}

/// Alpha Vantage implementation of the NewsSource trait
pub struct AlphaVantageNewsSource {
    config: AlphaVantageConfig,
    client: reqwest::Client,
    max_articles_per_request: u32,
}

impl AlphaVantageNewsSource {
    /// Create a new AlphaVantageNewsSource with validated configuration
    pub fn new(config: AlphaVantageConfig) -> Result<Self, String> {
        // Validate API key is not empty
        if config.api_key.trim().is_empty() {
            return Err("AlphaVantage API key is empty. Please set the ALPHAVANTAGE_KEY environment variable.".to_string());
        }

        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .map_err(|e| format!("Failed to build HTTP client: {}", e))?;

        Ok(AlphaVantageNewsSource {
            config,
            client,
            max_articles_per_request: 100, // Alpha Vantage free tier documentation mentions a limit of 100 articles per call.
        })
    }

    /// Create a new instance from environment (convenience method)
    pub fn from_env() -> Result<Self, String> {
        let config = AlphaVantageConfig::new()?;
        Self::new(config)
    }

    /// Fetch news by symbol for Alpha Vantage. Alpha Vantage's NEWS_SENTIMENT API does not support pagination.
    async fn fetch_news_by_symbol_internal(&self, symbol: &str) -> Result<Vec<NormalizedNews>, NewsError> {
        sleep(self.config.request_interval).await; // Respect rate limit
        let encoded_symbol = urlencoding::encode(symbol);
        let url = format!(
            "{}query?function=NEWS_SENTIMENT&tickers={}&limit={}&apikey={}",
            self.config.base_url, encoded_symbol, self.max_articles_per_request, self.config.api_key
        );
        self.fetch_and_parse_news(&url).await
    }

    /// Fetch general market news for Alpha Vantage. Alpha Vantage's NEWS_SENTIMENT API does not support pagination.
    async fn fetch_general_news(&self) -> Result<Vec<NormalizedNews>, NewsError> {
        sleep(self.config.request_interval).await; // Respect rate limit
        let url = format!(
            "{}query?function=NEWS_SENTIMENT&limit={}&apikey={}",
            self.config.base_url, self.max_articles_per_request, self.config.api_key
        );
        self.fetch_and_parse_news(&url).await
    }

    /// Internal method to fetch and parse news from URL
    async fn fetch_and_parse_news(&self, url: &str) -> Result<Vec<NormalizedNews>, NewsError> {
        let response = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|e| NewsError::NetworkError(e.to_string()))?;

        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().await.unwrap_or_else(|_| "Unknown error".to_string());

            // Specific handling for Alpha Vantage API error messages
            if text.contains("Invalid API key") || text.contains("thank you for using Alpha Vantage") {
                return Err(NewsError::AuthenticationError);
            } else if text.contains("frequency control") {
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

        // Check for common Alpha Vantage error responses in the JSON body
        if let Some(error_message) = json_value["Error Message"].as_str() {
            if error_message.contains("Invalid API key") {
                return Err(NewsError::AuthenticationError);
            } else if error_message.contains("Our standard API call frequency is 5 calls per minute and 500 calls per day") {
                return Err(NewsError::ApiError("rateLimited: Alpha Vantage API call frequency exceeded.".to_string()));
            } else {
                return Err(NewsError::ApiError(format!("Alpha Vantage API Error: {}", error_message)));
            }
        }
        if let Some(note_message) = json_value["Note"].as_str() {
            // Alpha Vantage sometimes sends a 'Note' instead of an error for rate limits in the JSON body
            if note_message.contains("Thank you for using Alpha Vantage! Our standard API call frequency is 5 calls per minute and 500 calls per day") {
                return Err(NewsError::ApiError("rateLimited: Alpha Vantage API call frequency exceeded.".to_string()));
            } else {
                // Treat other notes as API errors for now unless specified otherwise
                return Err(NewsError::ApiError(format!("Alpha Vantage API Note: {}", note_message)));
            }
        }
        if let Some(information_message) = json_value["Information"].as_str() {
            return Err(NewsError::ApiError(format!("Alpha Vantage API Information: {}", information_message)));
        }

        // Parse the news articles
        let feed_value = json_value.get("feed")
            .ok_or_else(|| NewsError::ParseError("No 'feed' field in response from Alpha Vantage. Response: ".to_string() + &json_value.to_string()))?;

        let feed: Vec<AlphaVantageArticle> = serde_json::from_value(feed_value.clone())
            .map_err(|e| NewsError::ParseError(format!("Failed to parse Alpha Vantage articles: {}", e.to_string())))?;

        let mut normalized_news = Vec::new();
        for article in feed {
            // Ensure required fields for NormalizedNews are present before full normalization
            if article.title.is_empty() || article.summary.is_empty() || article.url.is_empty() {
                eprintln!("Skipping Alpha Vantage article due to missing title, summary, or URL.");
                continue;
            }
            if let Some(normalized) = self.normalize_article(article, "AlphaVantage").await {
                normalized_news.push(normalized);
            }
        }

        Ok(normalized_news)
    }

    /// Convert Alpha Vantage article to NormalizedNews
    async fn normalize_article(&self, article: AlphaVantageArticle, source_name: &str) -> Option<NormalizedNews> {
        // Alpha Vantage provides `topics` and `tickers` directly, which is useful.
        let symbols = article.tickers.iter()
            .map(|ticker_info| ticker_info.ticker.clone())
            .collect();

        // Alpha Vantage already provides sentiment score in a suitable range (-1 to 1)
        let sentiment_score = self.map_sentiment_score(&article.overall_sentiment_score);
        let sentiment_magnitude = article.overall_sentiment_score.abs().clamp(0.0, 1.0); // Ensure magnitude is 0.0 to 1.0

        // Alpha Vantage's time_published is RFC3339 already
        let published_at = match DateTime::parse_from_rfc3339(&article.time_published) {
            Ok(dt) => dt.with_timezone(&Utc),
            Err(e) => {
                eprintln!("Failed to parse published_at timestamp from Alpha Vantage: {} - Error: {}", article.time_published, e);
                Utc::now()
            }
        };

        Some(NormalizedNews {
            id: format!("alphavantage_{}", {
                let mut hasher = DefaultHasher::new();
                article.url.hash(&mut hasher);
                hasher.finish()
            }),
            title: article.title,
            summary: article.summary,
            content: article.body,
            url: article.url,
            image_url: article.banner_image,
            source: source_name.to_string(),
            source_type: "AlphaVantage".to_string(),
            source_name: source_name.to_string(),
            author: article.authors.first().cloned(),
            published_at,
            symbols,
            sentiment_score: Some(sentiment_score),
            sentiment_magnitude: Some(sentiment_magnitude),
            relevance_score: Some(article.relevance_score.clamp(0.0, 1.0)),
            language: Some(article.language.clone()),
            categories: article.topics.iter().map(|t| t.topic.clone()).collect(),
            topics: article.topics.iter().map(|t| t.topic.clone()).collect(),
            keywords: article.topics.iter().map(|t| t.topic.clone()).collect(), // Using topics as keywords for now
            entities: vec![],
            source_reliability: Some(0.9),
            credibility_score: Some(0.85),
            news_type: "financial".to_string(),
            market_impact: None,
            volatility_prediction: None,
            geopolitical_relevance: None,
            disaster_relevance: None,
            duplicate_of: None,
            is_duplicate: false,
            tags: vec![],
            sectors: vec![],
            confidence: 85.0, // Medium-high confidence for Alpha Vantage
            status: crate::intelligence::news_system::EventStatus::Detected,
            affected_regions: vec![], // Will be populated by geolocation services
            estimated_affected_population: None, // Will be calculated by impact analysis
            estimated_economic_impact: None, // Will be calculated by impact analysis
            disaster_type: None, // Will be classified by disaster system
            severity_score: 0.0, // Will be calculated by severity calculator
        })
    }

    /// Map Alpha Vantage sentiment score to our scale (-1.0 to 1.0)
    /// Avantages of Alpha Vantage: it already provides a score in the -1 to 1 range
    fn map_sentiment_score(&self, score: &f64) -> f64 {
        score.clamp(-1.0, 1.0)
    }
}

#[async_trait::async_trait]
impl NewsSource for AlphaVantageNewsSource {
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
            NewsError::AuthenticationError => NewsSourceError::AuthenticationError("AlphaVantage".to_string()),
            NewsError::RateLimit => NewsSourceError::RateLimitExceeded("AlphaVantage".to_string()),
            NewsError::NetworkError(msg) => NewsSourceError::Other(format!("Network error: {}", msg)),
            NewsError::StorageError(msg) => NewsSourceError::Other(format!("Storage error: {}", msg)),
        })
    }

    async fn fetch_news_by_symbol(&self, symbol: &str) -> Result<Vec<NormalizedNews>, Box<dyn std::error::Error + Send + Sync>> {
        match self.fetch_news_by_symbol_internal(symbol).await {
            Ok(news) => Ok(news),
            Err(e) => {
                eprintln!("Error fetching news for symbol {} from AlphaVantage: {}", symbol, e);
                Err(Box::new(e))
            },
        }
    }

    fn name(&self) -> &str {
        "AlphaVantage"
    }
}

/// Response structure from Alpha Vantage
#[derive(Deserialize, Serialize, Debug)]
struct AlphaVantageApiResponse {
    #[serde(rename = "feed")]
    feed: Vec<AlphaVantageArticle>,
    #[serde(rename = "items")] // Alpha Vantage sometimes returns 'items' for total articles
    items: Option<String>,
}

/// Article structure from Alpha Vantage
#[derive(Deserialize, Serialize, Debug)]
struct AlphaVantageArticle {
    title: String,
    summary: String,
    banner_image: Option<String>,
    url: String,
    time_published: String,
    authors: Vec<String>,
    source: String,
    category_within_source: String,
    source_domain: String,
    topics: Vec<Topic>,
    #[serde(rename = "sentiment_score")] // Renaming for clarity if needed
    overall_sentiment_score: f64,
    overall_sentiment_label: String,
    tickers: Vec<Ticker>,
    relevance_score: f64,
    uuid: String,
    body: Option<String>,
    language: String, // Added language field from AV data
}

/// Topic structure
#[derive(Deserialize, Serialize, Debug)]
struct Topic {
    topic: String,
    relevance_score: String, // Alpha Vantage provides this as a string, parse later if needed
}

/// Ticker structure
#[derive(Deserialize, Serialize, Debug)]
struct Ticker {
    ticker: String,
    relevance_score: String, // Alpha Vantage provides this as a string, parse later if needed
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio;
    use wiremock::{matchers::{method, path, query_param}, Mock, MockServer, ResponseTemplate};
    use serde_json::json;

    // Helper function to create a mock article
    fn create_mock_article(title: &str, symbol: &str, sentiment_score: f64) -> AlphaVantageArticle {
        AlphaVantageArticle {
            title: title.to_string(),
            summary: format!("Summary for {}.", title),
            banner_image: None,
            url: format!("http://example.com/{}", title),
            time_published: Utc::now().to_rfc3339(),
            authors: vec!["test_author".to_string()],
            source: "test_source".to_string(),
            category_within_source: "test_category".to_string(),
            source_domain: "test.com".to_string(),
            topics: vec![Topic { topic: "test_topic".to_string(), relevance_score: "0.8".to_string() }],
            overall_sentiment_score: sentiment_score,
            overall_sentiment_label: if sentiment_score > 0.0 { "Bullish".to_string() } else { "Bearish".to_string() },
            tickers: vec![Ticker { ticker: symbol.to_string(), relevance_score: "0.9".to_string() }],
            relevance_score: 0.8,
            uuid: uuid::Uuid::new_v4().to_string(),
            body: Some(format!("Body for {}.", title)),
            language: "en".to_string(),
        }
    }

    #[tokio::test]
    async fn test_alphavantage_source_creation() {
        let config = AlphaVantageConfig::with_api_key("test_key".to_string()).unwrap();
        let source = AlphaVantageNewsSource::new(config).unwrap();
        assert_eq!(source.name(), "AlphaVantage");
    }

    #[tokio::test]
    async fn test_sentiment_mapping() {
        let config = AlphaVantageConfig::with_api_key("test_key".to_string()).unwrap();
        let source = AlphaVantageNewsSource::new(config).unwrap();
        
        assert_eq!(source.map_sentiment_score(&1.5), 1.0); // Clamped to max
        assert_eq!(source.map_sentiment_score(&-1.5), -1.0); // Clamped to min
        assert_eq!(source.map_sentiment_score(&0.5), 0.5); // Within range
        assert_eq!(source.map_sentiment_score(&0.0), 0.0); // Zero
    }

    #[tokio::test]
    async fn test_fetch_general_news_success() {
        let mock_server = MockServer::start().await;
        let mock_article = create_mock_article("General News Title", "MSFT", 0.7);
        
        Mock::given(method("GET"))
            .and(path("/query"))
            .and(query_param("function", "NEWS_SENTIMENT"))
            .and(query_param("limit", "100"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "feed": [mock_article],
                "items": "1"
            })))
            .mount(&mock_server)
            .await;

        let mut config = AlphaVantageConfig::with_api_key("test_key".to_string()).unwrap();
        config.base_url = mock_server.uri();
        config.request_interval = Duration::from_millis(0); // No delay for test
        let source = AlphaVantageNewsSource::new(config).unwrap();

        let news = source.fetch_news("").await.unwrap();
        assert_eq!(news.len(), 1);
        assert_eq!(news[0].title, "General News Title");
        assert!(news[0].symbols.contains(&"MSFT".to_string()));
        assert_eq!(news[0].sentiment_score.unwrap(), 0.7);
    }

    #[tokio::test]
    async fn test_fetch_news_by_symbol_success() {
        let mock_server = MockServer::start().await;
        let mock_article = create_mock_article("Symbol News Title", "AAPL", 0.9);

        Mock::given(method("GET"))
            .and(path("/query"))
            .and(query_param("function", "NEWS_SENTIMENT"))
            .and(query_param("tickers", "AAPL"))
            .and(query_param("limit", "100"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "feed": [mock_article],
                "items": "1"
            })))
            .mount(&mock_server)
            .await;

        let mut config = AlphaVantageConfig::with_api_key("test_key".to_string()).unwrap();
        config.base_url = mock_server.uri();
        config.request_interval = Duration::from_millis(0); // No delay for test
        let source = AlphaVantageNewsSource::new(config).unwrap();

        let news = source.fetch_news_by_symbol("AAPL").await.unwrap();
        assert_eq!(news.len(), 1);
        assert_eq!(news[0].title, "Symbol News Title");
        assert!(news[0].symbols.contains(&"AAPL".to_string()));
        assert_eq!(news[0].sentiment_score, 0.9);
    }

    #[tokio::test]
    async fn test_alphavantage_rate_limit_error() {
        let mock_server = MockServer::start().await;
        
        Mock::given(method("GET"))
            .and(path("/query"))
            .and(query_param("function", "NEWS_SENTIMENT"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "Note": "Thank you for using Alpha Vantage! Our standard API call frequency is 5 calls per minute and 500 calls per day." 
            }))).mount(&mock_server).await;

        let config = AlphaVantageConfig {
            api_key: "test_key".to_string(),
            base_url: mock_server.uri(),
            request_interval: Duration::from_millis(0), // No delay for test, as we are testing the error detection
        };
        let source = AlphaVantageNewsSource::new(config);

        let err = source.fetch_general_news().await.unwrap_err();
        match *err {
            NewsError::ApiError(msg) => assert!(msg.contains("rateLimited")),
            other => assert!(false, "Expected API Error with rateLimited, got: {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_alphavantage_invalid_api_key_error() {
        let mock_server = MockServer::start().await;
        
        Mock::given(method("GET"))
            .and(path("/query"))
            .and(query_param("function", "NEWS_SENTIMENT"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "Error Message": "Invalid API key. Please claim your free API key on our website: https://www.alphavantage.co/support/#api-key" 
            }))).mount(&mock_server).await;

        let mut config = AlphaVantageConfig::with_api_key("invalid_key".to_string()).unwrap();
        config.base_url = mock_server.uri();
        config.request_interval = Duration::from_millis(0); // No delay for test
        let source = AlphaVantageNewsSource::new(config).unwrap();

        let err = source.fetch_general_news().await.unwrap_err();
        match *err {
            NewsError::AuthenticationError => assert!(true),
            other => assert!(false, "Expected AuthenticationError, got: {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_empty_feed_response() {
        let mock_server = MockServer::start().await;
    
        Mock::given(method("GET"))
            .and(path("/query"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "feed": [],
                "items": "0"
            })))
            .mount(&mock_server)
            .await;
    
        let mut config = AlphaVantageConfig::with_api_key("test_key".to_string()).unwrap();
        config.base_url = mock_server.uri();
        config.request_interval = Duration::from_millis(0); // No delay for test
        let source = AlphaVantageNewsSource::new(config).unwrap();
    
        let news = source.fetch_general_news().await.unwrap();
        assert!(news.is_empty());
    }

    #[tokio::test]
    async fn test_normalize_article_missing_fields() {
        let config = AlphaVantageConfig::with_api_key("test_key".to_string()).unwrap();
        let source = AlphaVantageNewsSource::new(config).unwrap();
        
        // Article with missing title, summary, url
        let mut article = create_mock_article("Valid Title", "IBM", 0.5);
        article.title = "".to_string(); // Simulate missing title
        article.summary = "".to_string(); // Simulate missing summary
        article.url = "".to_string(); // Simulate missing URL

        let normalized = source.normalize_article(article, "AlphaVantage").await;
        assert!(normalized.is_none(), "Article with missing essential fields should not be normalized");
    }
}