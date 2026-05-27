use crate::agent::{Message, Provider, ProviderCall};
use crate::provider::{ProviderChunk, ProviderFailureError, openai_format};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use futures_util::StreamExt;
use futures_util::stream::BoxStream;
use reqwest::Client;
use std::time::Duration;

pub struct OpenAiProvider {
    base_url: String,
    api_key: Option<String>,
    client: Client,
    provider_id: String,
}

impl OpenAiProvider {
    pub fn new(base_url: &str, api_key: Option<String>) -> Self {
        Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key,
            client: Client::builder()
                .timeout(Duration::from_secs(180))
                .build()
                .expect("failed to build reqwest client"),
            provider_id: "openai".to_string(),
        }
    }

    pub fn with_provider_id(mut self, id: impl Into<String>) -> Self {
        self.provider_id = id.into();
        self
    }

    fn classify_response_error(
        &self,
        status: u16,
        body: &str,
        retry_after: Option<&str>,
        model: &str,
    ) -> anyhow::Error {
        if let Some(kind) = openai_format::classify_error(status, body, retry_after) {
            let message = serde_json::from_str::<serde_json::Value>(body)
                .ok()
                .and_then(|v| v["error"]["message"].as_str().map(String::from))
                .unwrap_or_else(|| body.to_string());
            anyhow::Error::new(ProviderFailureError {
                provider_id: self.provider_id.clone(),
                model: model.to_string(),
                kind,
                message,
            })
        } else {
            anyhow!("provider error {status}: {body}")
        }
    }
}

#[async_trait]
impl Provider for OpenAiProvider {
    async fn complete(&self, call: ProviderCall) -> Result<Message> {
        let model = call.model.clone();
        let body = openai_format::build_chat_request(&call, false);
        let url = format!("{}/chat/completions", self.base_url);
        let mut req = self.client.post(&url).json(&body);
        if let Some(key) = &self.api_key {
            req = req.header("Authorization", format!("Bearer {key}"));
        }
        let response = req.send().await?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let retry_after = response
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .map(String::from);
            let text = response.text().await.unwrap_or_default();
            return Err(self.classify_response_error(
                status,
                &text,
                retry_after.as_deref(),
                &model,
            ));
        }
        let data = response.json().await?;
        openai_format::parse_chat_response(&data)
    }

    async fn stream(
        &self,
        call: ProviderCall,
    ) -> Result<BoxStream<'static, Result<ProviderChunk>>> {
        let model = call.model.clone();
        let body = openai_format::build_chat_request(&call, true);
        let url = format!("{}/chat/completions", self.base_url);
        let mut req = self.client.post(&url).json(&body);
        if let Some(key) = &self.api_key {
            req = req.header("Authorization", format!("Bearer {key}"));
        }
        let response = req.send().await?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let retry_after = response
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .map(String::from);
            let text = response.text().await.unwrap_or_default();
            return Err(self.classify_response_error(
                status,
                &text,
                retry_after.as_deref(),
                &model,
            ));
        }

        let bytes_stream = response.bytes_stream();
        let line_stream = bytes_stream_to_lines(bytes_stream);

        let chunk_stream = line_stream.filter_map(
            |line_result: std::result::Result<String, anyhow::Error>| async move {
                match line_result {
                    Ok(line) => {
                        match openai_format::parse_sse_chunk(&line) {
                            Ok(Some(chunk)) => Some(Ok::<ProviderChunk, anyhow::Error>(chunk)),
                            Ok(None) => None, // DONE or empty line
                            Err(err) => Some(Err::<ProviderChunk, anyhow::Error>(err)),
                        }
                    }
                    Err(err) => Some(Err::<ProviderChunk, anyhow::Error>(err)),
                }
            },
        );

        Ok(chunk_stream.boxed())
    }
}

fn bytes_stream_to_lines<S, E>(
    stream: S,
) -> impl futures_util::Stream<Item = std::result::Result<String, anyhow::Error>>
where
    S: futures_util::Stream<Item = std::result::Result<axum::body::Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    futures_util::stream::unfold(
        (stream, Vec::<u8>::new()),
        |(mut stream, mut buffer)| async move {
            loop {
                if let Some(pos) = buffer.iter().position(|&b| b == b'\n') {
                    let mut line_bytes = buffer.split_off(pos + 1);
                    std::mem::swap(&mut buffer, &mut line_bytes);
                    let mut line_str = String::from_utf8_lossy(&line_bytes).into_owned();
                    if line_str.ends_with('\n') {
                        line_str.pop();
                    }
                    if line_str.ends_with('\r') {
                        line_str.pop();
                    }
                    return Some((Ok(line_str), (stream, buffer)));
                }
                match stream.next().await {
                    Some(Ok(bytes)) => {
                        buffer.extend_from_slice(&bytes);
                    }
                    Some(Err(err)) => {
                        return Some((Err(anyhow!("stream error: {err}")), (stream, buffer)));
                    }
                    None => {
                        if !buffer.is_empty() {
                            let line_bytes = std::mem::take(&mut buffer);
                            let mut line_str = String::from_utf8_lossy(&line_bytes).into_owned();
                            if line_str.ends_with('\n') {
                                line_str.pop();
                            }
                            if line_str.ends_with('\r') {
                                line_str.pop();
                            }
                            return Some((Ok(line_str), (stream, buffer)));
                        }
                        return None;
                    }
                }
            }
        },
    )
}
