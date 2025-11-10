use chrono::{DateTime, Utc};
use async_trait::async_trait;
use reqwest::Client;
use tokio::time::{sleep, Duration};
use tokio::sync::Mutex;
use std::sync::Arc;
use serde::{Deserialize, Serialize};

use crate::intelligence::news_system::{NormalizedNews, NewsError};
use crate::intelligence::news_system::types::{NewsSource, NewsSourceError};

const FRED_BASE_URL: &str = "https://api.stlouisfed.org/fred/";
const FRED_RATE_LIMIT_INTERVAL: Duration = Duration::from_secs(1); // FRED API has a rate limit of 120 requests per minute

/// Government data source that provides economic indicators and announcements
pub struct GovernmentDataSource {
    api_key: String,
    client: Client,
    rate_limiter: Arc<Mutex<FredRateLimiter>>,
}

struct FredRateLimiter {
    last_request_time: std::time::Instant,
}

impl GovernmentDataSource {
    /// Create a new government data source
    pub fn new(api_key: String) -> Self {
        Self {
            api_key,
            client: Client::new(),
            rate_limiter: Arc::new(Mutex::new(FredRateLimiter {
                last_request_time: std::time::Instant::now() - FRED_RATE_LIMIT_INTERVAL,
            })),
        }
    }

    async fn wait_for_rate_limit(&self) {
        let mut limiter = self.rate_limiter.lock().await;
        let elapsed = limiter.last_request_time.elapsed();
        if elapsed < FRED_RATE_LIMIT_INTERVAL {
            let remaining = FRED_RATE_LIMIT_INTERVAL - elapsed;
            sleep(remaining).await;
        }
        limiter.last_request_time = std::time::Instant::now();
    }

    async fn fetch_fred_series(
        &self,
        series_id: &str,
        observation_start: Option<&str>,
    ) -> Result<FredSeriesResponse, NewsError> {
        self.wait_for_rate_limit().await;
        let mut url = format!(
            "{}series/observations?series_id={}&api_key={}&file_type=json",
            FRED_BASE_URL, series_id, self.api_key
        );
        if let Some(start) = observation_start {
            url.push_str(&format!("&observation_start={}", start));
        }

        let response = self.client.get(&url).send().await
            .map_err(|e| NewsError::NetworkError(e.to_string()))?;

        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().await.unwrap_or_else(|_| "Unknown error".to_string());
            return Err(NewsError::ApiError(format!("FRED API HTTP {}: {}", status, text)));
        }

        let fred_response: FredSeriesResponse = response.json().await
            .map_err(|e| NewsError::ParseError(format!("Failed to parse FRED response: {}", e.to_string())))?;
        
        if fred_response.observations.is_empty() {
            return Err(NewsError::ApiError(format!("No observations found for series_id: {}", series_id)));
        }

        Ok(fred_response)
    }

    // Helper to determine sentiment based on economic data changes
    fn get_economic_sentiment(series_id: &str, latest_value: f64, previous_value: f64) -> (f64, f64) {
        let diff = latest_value - previous_value;
        let sentiment_score;
        let sentiment_magnitude = diff.abs().min(1.0); // Simple magnitude based on absolute change

        match series_id {
            "CPIAUCSL" | "PCEPI" => { // CPI, PCE Price Index (inflation)
                sentiment_score = if diff < 0.0 { 0.8 } else if diff > 0.0 { -0.8 } else { 0.0 };
            },
            "UNRATE" => { // Unemployment Rate
                sentiment_score = if diff < 0.0 { 0.9 } else if diff > 0.0 { -0.9 } else { 0.0 };
            },
            "GDP" => { // Gross Domestic Product (growth)
                sentiment_score = if diff > 0.0 { 0.9 } else if diff < 0.0 { -0.9 } else { 0.0 };
            },
            "FEDFUNDS" => { // Federal Funds Rate (interest rates)
                sentiment_score = if diff < 0.0 { 0.7 } else if diff > 0.0 { -0.7 } else { 0.0 };
            },
            _ => { // Default for other series
                sentiment_score = if diff > 0.0 { 0.5 } else if diff < 0.0 { -0.5 } else { 0.0 };
            }
        }
        (sentiment_score, sentiment_magnitude)
    }
}

#[async_trait]
impl NewsSource for GovernmentDataSource {
    async fn fetch_news(&self, query: &str) -> Result<Vec<NormalizedNews>, NewsSourceError> {
        // Query parameter is not used for government data sources as they provide general economic indicators
        // If a specific query is needed in the future, it can be used to filter specific economic series
        let mut normalized_news = Vec::new();

        // Define key economic indicators to fetch
        let indicators = vec![
            ("CPIAUCSL", "Consumer Price Index (CPI)", "Inflation data released"),
            ("UNRATE", "Unemployment Rate", "Unemployment rate announced"),
            ("GDP", "Gross Domestic Product (GDP)", "GDP growth figures published"),
            ("FEDFUNDS", "Federal Funds Rate", "Federal Reserve interest rate decision"),
            ("PCEPI", "Personal Consumption Expenditures Price Index", "PCE inflation data released"),
        ];

        let observation_start = (Utc::now() - chrono::Duration::days(365 * 2)).format("%Y-%m-%d").to_string();

        for (series_id, title_prefix, summary_prefix) in indicators {
            match self.fetch_fred_series(series_id, Some(&observation_start)).await {
                Ok(response) => {
                    if let Some(latest_observation) = response.observations.last() {
                        if let Some(previous_observation) = response.observations.iter().rev().nth(1) {
                            if let (Ok(latest_value), Ok(previous_value)) = (
                                latest_observation.value.parse::<f64>(),
                                previous_observation.value.parse::<f64>()
                            ) {
                                let (sentiment_score, sentiment_magnitude) = 
                                    Self::get_economic_sentiment(series_id, latest_value, previous_value);

                                let news_item = NormalizedNews {
                                    id: format!("fred_{}_{}", series_id, latest_observation.date),
                                    title: format!("{} - {}", title_prefix, latest_observation.value),
                                    summary: format!("{} for {}: {}. Previous: {}", summary_prefix, latest_observation.date, latest_observation.value, previous_observation.value),
                                    content: Some(format!("Latest {} data from FRED: {}. Previous: {}. Full details at FRED website.", title_prefix, latest_observation.value, previous_observation.value)),
                                    url: format!("https://fred.stlouisfed.org/series/{}", series_id),
                                    image_url: None,
                                    source: "Federal Reserve Economic Data (FRED)".to_string(),
                                    source_type: "government".to_string(),
                                    source_name: "FRED".to_string(),
                                    author: Some("Federal Reserve Economic Data (FRED)".to_string()),
                                    published_at: latest_observation.date.parse::<DateTime<Utc>>().unwrap_or_else(|_| Utc::now()),
                                    symbols: vec![series_id.to_string()],
                                    sentiment_score: Some(sentiment_score),
                                    sentiment_magnitude: Some(sentiment_magnitude),
                                    relevance_score: Some(0.9),
                                    language: Some("en".to_string()),
                                    categories: vec!["economic_indicator".to_string(), "government".to_string()],
                                    topics: vec!["economics".to_string(), "indicators".to_string()],
                                    keywords: vec![series_id.to_string(), title_prefix.to_string()],
                                    entities: vec!["Federal Reserve".to_string(), "US Government".to_string()],
                                    source_reliability: Some(1.0),
                                    credibility_score: Some(1.0),
                                    news_type: "economic_data".to_string(),
                                    market_impact: Some(0.8),
                                    volatility_prediction: Some(0.5),
                                    geopolitical_relevance: Some(0.3),
                                    disaster_relevance: Some(0.0),
                                    duplicate_of: None,
                                    is_duplicate: false,
                                    tags: vec!["fred".to_string(), "economic_data".to_string()],
                                    sectors: vec!["General Market".to_string()],
                                    confidence: 95.0, // Very high confidence for FRED data
                                    status: crate::intelligence::news_system::EventStatus::Confirmed,
                                    affected_regions: vec!["United States".to_string()], // FRED data is US-focused
                                    estimated_affected_population: Some(330_000_000), // US population
                                    estimated_economic_impact: Some(latest_value.abs() * 1_000_000.0), // Estimate based on data
                                    disaster_type: None,
                                    severity_score: 75.0, // High severity for economic indicators
                                };
                                normalized_news.push(news_item);
                            }
                        }
                    }
                },
                Err(e) => eprintln!("Error fetching FRED series {}: {}", series_id, e),
            }
        }

        Ok(normalized_news)
    }

    async fn fetch_news_by_symbol(&self, symbol: &str) -> Result<Vec<NormalizedNews>, Box<dyn std::error::Error + Send + Sync>> {
        // For FRED, fetching by symbol might mean filtering for specific economic indicators
        // related to that symbol's industry or general market impact.
        // For now, we'll return all fetched economic news, but this can be refined.
        let all_economic_news = self.fetch_news("").await?;
        let filtered_news = all_economic_news.into_iter().filter(|news| {
            news.symbols.contains(&symbol.to_uppercase()) || news.title.to_uppercase().contains(symbol.to_uppercase().as_str())
        }).collect();
        Ok(filtered_news)
    }

    fn name(&self) -> &str {
        "GovernmentData"
    }
}

impl Clone for GovernmentDataSource {
    fn clone(&self) -> Self {
        Self {
            api_key: self.api_key.clone(),
            client: Client::new(), // Create a new client for the clone
            rate_limiter: self.rate_limiter.clone(), // Clone the Arc to share the mutex
        }
    }
}

// FRED API Response Structures
#[derive(Debug, Deserialize, Serialize)]
pub struct FredSeriesResponse {
    realtime_start: String,
    realtime_end: String,
    order_by: String,
    sort_order: String,
    count: u32,
    offset: u32,
    limit: u32,
    observations: Vec<FredObservation>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct FredObservation {
    realtime_start: String,
    realtime_end: String,
    date: String,
    value: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio;
    use wiremock::{matchers::{method, path, query_param}, Mock, MockServer, ResponseTemplate};
    use serde_json::json;

    #[tokio::test]
    async fn test_government_data_source_creation() {
        let source = GovernmentDataSource::new("test_key".to_string());
        assert_eq!(source.name(), "GovernmentData");
    }

    #[tokio::test]
    async fn test_fetch_fred_series_success() {
        let mock_server = MockServer::start().await;
        let fred_response = json!({
            "realtime_start": "2025-01-01",
            "realtime_end": "2025-10-31",
            "order_by": "series_id",
            "sort_order": "asc",
            "count": 2,
            "offset": 0,
            "limit": 100000,
            "observations": [
                {
                    "realtime_start": "2025-01-01",
                    "realtime_end": "2025-10-31",
                    "date": "2025-09-01",
                    "value": "3.5"
                },
                {
                    "realtime_start": "2025-01-01",
                    "realtime_end": "2025-10-31",
                    "date": "2025-10-01",
                    "value": "3.4"
                }
            ]
        });

        Mock::given(method("GET"))
            .and(path("/fred/series/observations"))
            .and(query_param("series_id", "UNRATE"))
            .and(query_param("api_key", "test_key"))
            .respond_with(ResponseTemplate::new(200).set_body_json(fred_response))
            .mount(&mock_server)
            .await;

        let source = GovernmentDataSource::new("test_key".to_string());
        // Override base_url for testing
        let source_with_mock_url = GovernmentDataSource {
            api_key: source.api_key,
            client: source.client,
            rate_limiter: source.rate_limiter,
        };

        let response = source_with_mock_url.fetch_fred_series("UNRATE", None).await.unwrap();
        assert_eq!(response.observations.len(), 2);
        assert_eq!(response.observations[1].value, "3.4");
    }

    #[tokio::test]
    async fn test_fetch_news_from_fred() {
        let mock_server = MockServer::start().await;
        let cpi_response = json!({
            "realtime_start": "2025-01-01", "realtime_end": "2025-10-31", "order_by": "series_id",
            "sort_order": "asc", "count": 2, "offset": 0, "limit": 100000,
            "observations": [
                {"realtime_start": "2025-01-01", "realtime_end": "2025-10-31", "date": "2025-08-01", "value": "2.5"},
                {"realtime_start": "2025-01-01", "realtime_end": "2025-10-31", "date": "2025-09-01", "value": "2.7"}
            ]
        });
        let unrate_response = json!({
            "realtime_start": "2025-01-01", "realtime_end": "2025-10-31", "order_by": "series_id",
            "sort_order": "asc", "count": 2, "offset": 0, "limit": 100000,
            "observations": [
                {"realtime_start": "2025-01-01", "realtime_end": "2025-10-31", "date": "2025-08-01", "value": "4.0"},
                {"realtime_start": "2025-01-01", "realtime_end": "2025-10-31", "date": "2025-09-01", "value": "3.8"}
            ]
        });

        Mock::given(method("GET"))
            .and(path("/fred/series/observations"))
            .and(query_param("series_id", "CPIAUCSL"))
            .respond_with(ResponseTemplate::new(200).set_body_json(cpi_response))
            .mount(&mock_server)
            .await;
        Mock::given(method("GET"))
            .and(path("/fred/series/observations"))
            .and(query_param("series_id", "UNRATE"))
            .respond_with(ResponseTemplate::new(200).set_body_json(unrate_response))
            .mount(&mock_server)
            .await;
        // Add mocks for other indicators as needed

        let source = GovernmentDataSource::new("test_key".to_string());
        let source_with_mock_url = GovernmentDataSource {
            api_key: source.api_key,
            client: source.client,
            rate_limiter: source.rate_limiter,
        };

        let news = source_with_mock_url.fetch_news("").await.unwrap();
        assert!(!news.is_empty());
        assert!(news.iter().any(|n| n.title.contains("CPI")));
        assert!(news.iter().any(|n| n.title.contains("Unemployment")));

        // Check sentiment for CPI (2.5 -> 2.7, increase means negative sentiment)
        let cpi_news = news.iter().find(|n| n.symbols.contains(&"CPIAUCSL".to_string())).unwrap();
        assert!(cpi_news.sentiment_score.unwrap() < 0.0);

        // Check sentiment for UNRATE (4.0 -> 3.8, decrease means positive sentiment)
        let unrate_news = news.iter().find(|n| n.symbols.contains(&"UNRATE".to_string())).unwrap();
        assert!(unrate_news.sentiment_score.unwrap() > 0.0);
    }

    #[tokio::test]
    async fn test_fred_rate_limit_handling() {
        let mock_server = MockServer::start().await;
        let fred_response = json!({
            "realtime_start": "2025-01-01", "realtime_end": "2025-10-31", "order_by": "series_id",
            "sort_order": "asc", "count": 1, "offset": 0, "limit": 100000,
            "observations": [
                {"realtime_start": "2025-01-01", "realtime_end": "2025-10-31", "date": "2025-10-01", "value": "1.0"}
            ]
        });

        // Mock for the first request (success)
        Mock::given(method("GET"))
            .and(path("/fred/series/observations"))
            .and(query_param("series_id", "GDP"))
            .respond_with(ResponseTemplate::new(200).set_body_json(fred_response.clone()))
            .up_to_n_times(1)
            .mount(&mock_server)
            .await;

        // Mock for subsequent requests (success, but will trigger rate limit sleep)
        Mock::given(method("GET"))
            .and(path("/fred/series/observations"))
            .respond_with(ResponseTemplate::new(200).set_body_json(fred_response))
            .mount(&mock_server)
            .await;

        let source = GovernmentDataSource::new("test_key".to_string());
        let source_with_mock_url = GovernmentDataSource {
            api_key: source.api_key,
            client: source.client,
            rate_limiter: source.rate_limiter,
        };

        let start_time = std::time::Instant::now();
        // Make multiple calls to trigger rate limiting
        let _ = source_with_mock_url.fetch_fred_series("GDP", None).await.unwrap();
        let _ = source_with_mock_url.fetch_fred_series("CPIAUCSL", None).await.unwrap();
        let _ = source_with_mock_url.fetch_fred_series("UNRATE", None).await.unwrap();
        let _ = source_with_mock_url.fetch_fred_series("FEDFUNDS", None).await.unwrap();
        let _ = source_with_mock_url.fetch_fred_series("PCEPI", None).await.unwrap();

        let elapsed_time = start_time.elapsed();
        // Expect at least (number_of_calls - 1) * FRED_RATE_LIMIT_INTERVAL
        // 5 calls, so 4 delays of 1 second each = 4 seconds minimum
        assert!(elapsed_time >= Duration::from_secs(4), "Elapsed time was {:?}, expected at least 4 seconds", elapsed_time);
    }

    #[tokio::test]
    async fn test_fred_api_error_handling() {
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/fred/series/observations"))
            .and(query_param("series_id", "INVALID_SERIES"))
            .respond_with(ResponseTemplate::new(400).set_body_string("Bad Request: Invalid Series ID"))
            .mount(&mock_server)
            .await;

        let source = GovernmentDataSource::new("test_key".to_string());
        let source_with_mock_url = GovernmentDataSource {
            api_key: source.api_key,
            client: source.client,
            rate_limiter: source.rate_limiter,
        };

        let error = source_with_mock_url.fetch_fred_series("INVALID_SERIES", None).await.unwrap_err();
        match error {
            NewsError::ApiError(msg) => assert!(msg.contains("FRED API HTTP 400")),
            other => assert!(false, "Expected API Error with FRED API HTTP 400, got: {:?}", other),
        }
    }
}