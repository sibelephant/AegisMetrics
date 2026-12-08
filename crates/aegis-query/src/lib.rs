//! Query layer: PromQL selector subset + Prometheus HTTP API v1.
//!
//! Phase 1: exact-match label selectors only (`metric{label="val"}`), instant
//! and range queries, and the `/series` endpoint. Full PromQL (aggregations,
//! binary ops, regex, subqueries) is a Phase 2 concern.

use aegis_core::{Label, MetricName};
use aegis_storage::Storage;
use anyhow::{bail, Result};
use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::Json,
    routing::get,
    Router,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

/// A parsed Phase 1 selector: optional metric name + exact-match label matchers.
#[derive(Debug, Clone, Default)]
pub struct Selector {
    pub metric_name: Option<MetricName>,
    pub labels: Vec<Label>,
}

impl Selector {
    pub fn parse(query: &str) -> Result<Self> {
        let query = query.trim();
        if query.is_empty() {
            bail!("empty query");
        }
        let (metric, rest) = split_metric(query);
        let metric_name = metric.map(MetricName::new);
        let labels = if let Some(rest) = rest.strip_prefix('{') {
            let inner = rest
                .strip_suffix('}')
                .ok_or_else(|| anyhow::anyhow!("unclosed '{{' in selector"))?;
            parse_labels(inner)?
        } else if rest.is_empty() {
            Vec::new()
        } else {
            bail!("unexpected trailing characters: {}", rest);
        };
        Ok(Selector {
            metric_name,
            labels,
        })
    }

    /// Build the Prometheus metric dictionary (__name__ + labels).
    pub fn metric_map(&self) -> BTreeMap<String, Value> {
        let mut m = BTreeMap::new();
        if let Some(n) = &self.metric_name {
            m.insert("__name__".into(), Value::String(n.0.clone()));
        }
        for l in &self.labels {
            m.insert(l.name.clone(), Value::String(l.value.clone()));
        }
        m
    }
}

fn split_metric(s: &str) -> (Option<&str>, &str) {
    let brace = s.find('{').unwrap_or(s.len());
    let (name, rest) = s.split_at(brace);
    let name = name.trim();
    let name = if name.is_empty() { None } else { Some(name) };
    (name, rest)
}

fn parse_labels(inner: &str) -> Result<Vec<Label>> {
    if inner.trim().is_empty() {
        return Ok(Vec::new());
    }
    inner
        .split(',')
        .map(|pair| {
            let pair = pair.trim();
            let eq = pair
                .find('=')
                .ok_or_else(|| anyhow::anyhow!("missing '=' in {}", pair))?;
            let name = pair[..eq].trim();
            let rest = pair[eq + 1..].trim();
            let value = rest
                .strip_prefix('"')
                .and_then(|v| v.strip_suffix('"'))
                .ok_or_else(|| anyhow::anyhow!("expected quoted value in {}", pair))?;
            if name.is_empty() || value.is_empty() {
                bail!("empty label name or value in {}", pair);
            }
            Ok(Label::new(name.to_string(), value.to_string()))
        })
        .collect()
}

/// Prometheus API v1 query parameters.
#[derive(Debug, Deserialize)]
pub struct QueryParams {
    pub query: String,
    #[serde(rename = "time")]
    pub time: Option<i64>,
    pub start: Option<i64>,
    pub end: Option<i64>,
    pub step: Option<f64>,
}

#[derive(Debug, Deserialize)]
pub struct SeriesParams {
    #[serde(rename = "match[]")]
    pub matches: Vec<String>,
    pub start: Option<i64>,
    pub end: Option<i64>,
}

/// Query service wiring storage to Prometheus API v1 endpoints.
#[derive(Clone)]
pub struct QueryService {
    storage: Arc<Storage>,
}

impl QueryService {
    pub fn new(storage: Arc<Storage>) -> Self {
        Self { storage }
    }

    pub fn router(self) -> Router {
        Router::new()
            .route("/api/v1/query", get(Self::query_instant))
            .route("/api/v1/query_range", get(Self::query_range))
            .route("/api/v1/series", get(Self::series))
            .with_state(self)
    }

    async fn query_instant(
        State(state): State<Self>,
        Query(params): Query<QueryParams>,
    ) -> Result<Json<Value>, StatusCode> {
        let selector = Selector::parse(&params.query).map_err(internal)?;
        let time = params.time.unwrap_or(0);
        let series_id = match &selector.metric_name {
            Some(name) => state.storage.find_series_id(name, &selector.labels).await,
            None => None,
        };
        let Some(series_id) = series_id else {
            let data = json!({"resultType": "vector", "result": []});
            return Ok(Json(json!({"status": "success", "data": data})));
        };
        let samples = state
            .storage
            .query(series_id, 0, time)
            .await
            .map_err(internal)?;
        let sample = samples.iter().rev().find(|s| s.timestamp_ms <= time);
        let result = match sample {
            Some(s) => vec![json!({
                "metric": selector.metric_map(),
                "value": [s.timestamp_ms, format!("{}", s.value)]
            })],
            None => Vec::new(),
        };
        Ok(Json(json!({
            "status": "success",
            "data": {"resultType": "vector", "result": result}
        })))
    }

    async fn query_range(
        State(state): State<Self>,
        Query(params): Query<QueryParams>,
    ) -> Result<Json<Value>, StatusCode> {
        let selector = Selector::parse(&params.query).map_err(internal)?;
        let start = params.start.unwrap_or(0);
        let end = params.end.unwrap_or(start);
        let series_id = match &selector.metric_name {
            Some(name) => state.storage.find_series_id(name, &selector.labels).await,
            None => None,
        };
        let mut result = Vec::new();
        if let Some(series_id) = series_id {
            let samples = state
                .storage
                .query(series_id, start, end)
                .await
                .map_err(internal)?;
            if !samples.is_empty() {
                result.push(json!({
                    "metric": selector.metric_map(),
                    "values": samples
                        .into_iter()
                        .map(|s| json!([s.timestamp_ms, format!("{}", s.value)]))
                        .collect::<Vec<Value>>()
                }));
            }
        }
        Ok(Json(json!({
            "status": "success",
            "data": {"resultType": "matrix", "result": result}
        })))
    }

    async fn series(
        State(state): State<Self>,
        Query(params): Query<SeriesParams>,
    ) -> Result<Json<Value>, StatusCode> {
        // Phase 1: we only know series that have been written. Return the
        // metric dictionaries for each selector that resolves to a series.
        let mut data = Vec::new();
        for m in &params.matches {
            if let Ok(selector) = Selector::parse(m) {
                if selector.metric_name.is_none() && selector.labels.is_empty() {
                    continue;
                }
                let series_id = match &selector.metric_name {
                    Some(name) => state.storage.find_series_id(name, &selector.labels).await,
                    None => None,
                };
                if let Some(_id) = series_id {
                    data.push(selector.metric_map());
                }
            }
        }
        Ok(Json(json!({"status": "success", "data": data})))
    }
}

fn internal<E: std::fmt::Display>(e: E) -> StatusCode {
    let _ = e;
    StatusCode::INTERNAL_SERVER_ERROR
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_selector_with_metric_and_labels() {
        let s = Selector::parse(r#"http_requests_total{job="api",env="prod"}"#).unwrap();
        assert_eq!(s.metric_name.unwrap().0, "http_requests_total");
        assert_eq!(s.labels.len(), 2);
        assert_eq!(s.labels[0].name, "job");
        assert_eq!(s.labels[0].value, "api");
        assert_eq!(s.labels[1].name, "env");
        assert_eq!(s.labels[1].value, "prod");
    }

    #[test]
    fn parse_selector_labels_only() {
        let s = Selector::parse(r#"{job="api"}"#).unwrap();
        assert!(s.metric_name.is_none());
        assert_eq!(s.labels.len(), 1);
    }

    #[test]
    fn parse_selector_metric_only() {
        let s = Selector::parse("http_requests_total").unwrap();
        assert_eq!(s.metric_name.unwrap().0, "http_requests_total");
        assert!(s.labels.is_empty());
    }

    #[test]
    fn metric_map_includes_name() {
        let s = Selector::parse(r#"http_requests_total{job="api"}"#).unwrap();
        let m = s.metric_map();
        assert_eq!(
            m.get("__name__").unwrap(),
            &Value::String("http_requests_total".into())
        );
        assert_eq!(m.get("job").unwrap(), &Value::String("api".into()));
    }
}
