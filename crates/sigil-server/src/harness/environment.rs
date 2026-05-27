use crate::agent::Message;
use crate::domain::sessions::SessionRecord;
use crate::events::EventSink;
use crate::harness::tools::RunContext;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub struct RunEnvironment {
    pub run_id: String,
    pub session: SessionRecord,
    pub history: Vec<Message>,
    pub sink: Arc<dyn EventSink>,
    pub context: RunContext,
    pub cancellation: CancellationToken,
}
