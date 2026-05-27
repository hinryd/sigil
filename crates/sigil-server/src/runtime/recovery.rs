use crate::events::{AgentEvent, Event};
use anyhow::Result;
use serde_json::Value;
use std::collections::HashMap;

use super::Runtime;

impl Runtime {
    pub fn recover_interrupted(&self) -> Result<()> {
        let events = self.store.events_after(0, 100_000)?;
        let mut runs = HashMap::new();
        for event in events {
            runs.entry(event.run_id.clone())
                .or_insert_with(Vec::new)
                .push(event);
        }

        for (run_id, run_events) in runs {
            let has_started = run_events.iter().any(|event| event.kind == "run_started");
            let has_finished = run_events
                .iter()
                .any(|event| event.kind == "run_finished" || event.kind == "run_failed");

            if has_started && !has_finished {
                let first_event = &run_events[0];
                let agent_id = first_event.agent_id.clone();
                let session_id = first_event.session_id.clone();
                let parent_run_id = first_event.parent_run_id.clone();

                self.store.append_event(AgentEvent {
                    run_id: run_id.clone(),
                    session_id,
                    agent_id,
                    parent_run_id,
                    event: Event::RunFailed {
                        error: "interrupted by restart".to_string(),
                    },
                })?;

                for event in &run_events {
                    if event.kind == "assistant_message" {
                        let mut payload = event.payload.clone();
                        if let Some(object) = payload.as_object_mut() {
                            object.insert("interrupted".to_string(), Value::Bool(true));
                            self.store.update_event_payload(event.id, &payload)?;
                        }
                    }
                }
            }
        }

        Ok(())
    }
}
