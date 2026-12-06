use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Result, anyhow, bail, ensure};
use serde::Deserialize;
use serde_json::{Value, json};

use super::Embedder;

const HINDSIGHT: &str = "remote:hindsight/hs-embed-1-v1";
const GEMMA: &str = "remote:cloudflare/embeddinggemma-2-v1";
const MAX_TEXT_BYTES: usize = 8192;
static BUDGET: OnceLock<AtomicU64> = OnceLock::new();

#[derive(Clone, Copy)]
enum Provider {
    Hindsight,
    Cloudflare,
}

pub fn is_remote_model(model: &str) -> bool {
    model.starts_with("remote:")
}

pub fn validate_remote_dimensions(model: &str, dim: usize) -> Result<()> {
    match model {
        HINDSIGHT => ensure!(dim == 384, "hosted Hindsight requires 384 dimensions"),
        GEMMA => ensure!(
            [128, 256, 512, 768].contains(&dim),
            "Cloudflare EmbeddingGemma 2 requires 128, 256, 512 or 768 dimensions"
        ),
        _ if is_remote_model(model) => bail!("unsupported remote embedding model"),
        _ => {}
    }
    Ok(())
}

pub(super) struct RemoteEmbedder {
    provider: Provider,
    dim: usize,
    endpoint: String,
    key: String,
    agent: ureq::Agent,
    budget: &'static AtomicU64,
}

impl RemoteEmbedder {
    pub(super) fn load(model: &str, dim: usize) -> Result<Self> {
        validate_remote_dimensions(model, dim)?;
        ensure!(
            std::env::var("POND_REMOTE_EMBEDDINGS").as_deref() == Ok("1"),
            "remote embedding requires explicit per-process POND_REMOTE_EMBEDDINGS=1; text will leave this machine"
        );
        let (provider, endpoint, key) = match model {
            HINDSIGHT => (
                Provider::Hindsight,
                "https://inference.hindsight.ai/v1/embeddings".to_owned(),
                secret("POND_HINDSIGHT_API_KEY")?,
            ),
            GEMMA => {
                let account = secret("CLOUDFLARE_ACCOUNT_ID")?;
                ensure!(
                    account.len() == 32 && account.bytes().all(|b| b.is_ascii_hexdigit()),
                    "invalid Cloudflare account id"
                );
                (
                    Provider::Cloudflare,
                    format!("https://api.cloudflare.com/client/v4/accounts/{account}/ai/run/@cf/google/embeddinggemma-2"),
                    secret("CLOUDFLARE_API_TOKEN")?,
                )
            }
            _ => bail!("unsupported remote embedding model"),
        };
        let limit = std::env::var("POND_REMOTE_MAX_INPUT_BYTES")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|n| *n > 0)
            .ok_or_else(|| anyhow!("set a positive POND_REMOTE_MAX_INPUT_BYTES for this process"))?;
        let budget = BUDGET.get_or_init(|| AtomicU64::new(limit));
        let config = ureq::Agent::config_builder()
            .https_only(true)
            .max_redirects(0)
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(90)))
            .build();
        Ok(Self { provider, dim, endpoint, key, agent: config.into(), budget })
    }

    fn request(&self, input: &[String]) -> Result<Vec<Vec<f32>>> {
        if input.is_empty() {
            return Ok(Vec::new());
        }
        ensure!(input.len() <= self.preferred_batch_size(), "remote batch too large");
        let bytes = input.iter().map(|s| s.len() as u64).sum();
        reserve(self.budget, bytes)?;
        let body = match self.provider {
            Provider::Hindsight => json!({
                "model": "hs-embed-1", "input": input, "dimensions": self.dim,
                "encoding_format": "float"
            }),
            Provider::Cloudflare => json!({
                "input": input, "dimensions": self.dim, "encoding_format": "float"
            }),
        };
        // Do not include request/response bodies or credentials in errors. A failed
        // request may have been billed; do not retry automatically.
        let mut response = self.agent.post(&self.endpoint)
            .header("Authorization", &format!("Bearer {}", self.key))
            .send_json(&body)
            .map_err(|_| anyhow!("remote embedding transport failed; check network and provider"))?;
        let status = response.status().as_u16();
        ensure!((200..300).contains(&status), "remote embedding HTTP {status}; inspect provider quota or credentials");
        let value: Value = response.body_mut().read_json()
            .map_err(|_| anyhow!("invalid remote embedding response"))?;
        let rows = parse_vectors(value, input.len(), self.dim)?;
        tracing::debug!(messages = input.len(), input_bytes = bytes, "remote embedding batch completed");
        Ok(rows)
    }

    fn role(&self, texts: &[String], query: bool) -> Result<Vec<Vec<f32>>> {
        let mut vectors = Vec::with_capacity(texts.len());
        for chunk in texts.chunks(self.preferred_batch_size()) {
            let input = chunk.iter().map(|s| prepare(self.provider, s, query)).collect::<Vec<_>>();
            vectors.extend(self.request(&input)?);
        }
        Ok(vectors)
    }
}

impl Embedder for RemoteEmbedder {
    fn device(&self) -> &str {
        match self.provider {
            Provider::Hindsight => "hindsight-api",
            Provider::Cloudflare => "cloudflare-api",
        }
    }

    fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        self.embed_documents(texts)
    }

    fn embed_queries(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        self.role(texts, true)
    }

    fn embed_documents(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        self.role(texts, false)
    }

    fn preferred_batch_size(&self) -> usize {
        match self.provider {
            Provider::Hindsight => 128,
            Provider::Cloudflare => 32,
        }
    }
}

fn secret(name: &str) -> Result<String> {
    std::env::var(name).ok().filter(|value| !value.trim().is_empty())
        .ok_or_else(|| anyhow!("missing {name}"))
}

fn reserve(budget: &AtomicU64, bytes: u64) -> Result<()> {
    budget.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| remaining.checked_sub(bytes))
        .map_err(|_| anyhow!("remote embedding input-byte budget exhausted"))?;
    Ok(())
}

fn prepare(provider: Provider, text: &str, query: bool) -> String {
    let prefix = match (provider, query) {
        (Provider::Hindsight, _) => "",
        (Provider::Cloudflare, true) => "task: search result | query: ",
        (Provider::Cloudflare, false) => "title: none | text: ",
    };
    let mut end = text.len().min(MAX_TEXT_BYTES - prefix.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{prefix}{}", &text[..end])
}

#[derive(Deserialize)]
struct Response {
    data: Vec<Row>,
}

#[derive(Deserialize)]
struct Row {
    index: usize,
    embedding: Vec<f32>,
}

fn parse_vectors(value: Value, count: usize, dim: usize) -> Result<Vec<Vec<f32>>> {
    ensure!(value.get("success").and_then(Value::as_bool) != Some(false), "remote provider refused embedding");
    let payload = value.get("result").cloned().unwrap_or(value);
    let response: Response = serde_json::from_value(payload)
        .map_err(|_| anyhow!("invalid remote embedding response schema"))?;
    ensure!(response.data.len() == count, "remote embedding count mismatch");
    let mut ordered = vec![None; count];
    for Row { index, mut embedding } in response.data {
        ensure!(index < count && ordered[index].is_none(), "remote embedding index missing or duplicated");
        ensure!(embedding.len() == dim && embedding.iter().all(|v| v.is_finite()), "invalid remote embedding width or value");
        let norm = embedding.iter().map(|v| f64::from(*v).powi(2)).sum::<f64>().sqrt();
        ensure!(norm.is_finite() && norm > 0.0, "invalid remote embedding norm");
        for value in &mut embedding {
            *value = (f64::from(*value) / norm) as f32;
        }
        ordered[index] = Some(embedding);
    }
    ordered.into_iter().map(|row| row.ok_or_else(|| anyhow!("missing remote embedding"))).collect()
}

#[cfg(test)]
#[expect(clippy::unwrap_used, reason = "tests fail by panicking")]
mod tests {
    use super::*;

    #[test]
    fn remote_response_order_and_normalization() {
        let value = json!({"success": true, "result": {"data": [
            {"index": 1, "embedding": [0.0, 2.0]},
            {"index": 0, "embedding": [3.0, 0.0]}
        ]}});
        assert_eq!(parse_vectors(value, 2, 2).unwrap(), vec![vec![1.0, 0.0], vec![0.0, 1.0]]);
        let duplicate = json!({"data": [
            {"index": 0, "embedding": [1.0, 0.0]},
            {"index": 0, "embedding": [0.0, 1.0]}
        ]});
        assert!(parse_vectors(duplicate, 2, 2).is_err());
        assert!(parse_vectors(json!({"data": [{"index": 0, "embedding": [0.0, 0.0]}]}), 1, 2).is_err());
        assert!(parse_vectors(json!({"data": [{"index": 0, "embedding": [1.0]}]}), 1, 2).is_err());
    }

    #[test]
    fn remote_role_dimensions_and_budget() {
        assert!(validate_remote_dimensions(HINDSIGHT, 384).is_ok());
        assert!(validate_remote_dimensions(GEMMA, 384).is_err());
        assert!(validate_remote_dimensions("remote:unknown", 256).is_err());
        assert_eq!(prepare(Provider::Hindsight, "hello", true), "hello");
        assert_eq!(prepare(Provider::Cloudflare, "hello", true), "task: search result | query: hello");
        assert_eq!(prepare(Provider::Cloudflare, "hello", false), "title: none | text: hello");
        assert!(prepare(Provider::Cloudflare, &"é".repeat(8192), false).len() <= MAX_TEXT_BYTES);
        let budget = AtomicU64::new(10);
        assert!(reserve(&budget, 6).is_ok());
        assert!(reserve(&budget, 5).is_err());
        assert_eq!(budget.load(Ordering::Relaxed), 4);
    }
}
