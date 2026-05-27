use anyhow::Result;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

pub fn parse_params<T: DeserializeOwned>(params: Option<Value>) -> Result<T> {
    serde_json::from_value(params.unwrap_or_else(|| json!({}))).map_err(Into::into)
}

pub fn parse_params_or_default<T>(params: Option<Value>) -> Result<T>
where
    T: DeserializeOwned + Default,
{
    match params {
        Some(value) => serde_json::from_value(value).map_err(Into::into),
        None => Ok(T::default()),
    }
}

pub async fn send_json<T: Serialize>(
    sender: &mut futures_util::stream::SplitSink<
        axum::extract::ws::WebSocket,
        axum::extract::ws::Message,
    >,
    value: &T,
) -> Result<()> {
    use axum::extract::ws::Message;
    use futures_util::SinkExt;

    sender
        .send(Message::Text(serde_json::to_string(value)?.into()))
        .await?;
    Ok(())
}
