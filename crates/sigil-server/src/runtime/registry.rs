use crate::agent::Agent;
use crate::agent::Message;
use crate::agent::RunBudget;
use crate::harness::tools::RunContext;
use serde::{Deserialize, Serialize};

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, RwLock};
use tokio::sync::{Notify, Semaphore};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunPhase {
    Queued,
    RunningAgent,
    WaitingForTool,
    WaitingForApproval,
    Compacting,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActiveRunState {
    pub run_id: String,
    pub session_id: String,
    pub agent_id: String,
    pub parent_run_id: Option<String>,
    pub status: String,
    pub phase: RunPhase,
    pub message_preview: String,
    pub started_at: String,
    pub updated_at: String,
    pub last_event_id: Option<i64>,
    pub current_tool_call: Option<String>,
    pub pending_approval_id: Option<String>,
    pub budget: RunBudget,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunInboxMessage {
    pub id: String,
    pub run_id: String,
    pub kind: String,
    pub content: String,
    pub created_at: String,
}

#[derive(Debug, Clone)]
pub struct ActiveRunHandle {
    pub run_id: String,
    state: Arc<Mutex<ActiveRunState>>,
}

impl ActiveRunHandle {
    pub fn new(run_id: String, state: Arc<Mutex<ActiveRunState>>) -> Self {
        Self { run_id, state }
    }

    pub fn state(&self) -> ActiveRunState {
        self.state
            .lock()
            .expect("active run state lock poisoned")
            .clone()
    }
}

/// A pending run waiting in the FIFO queue.
pub struct PendingRun {
    pub agent: Arc<Agent>,
    pub run_id: String,
    pub session_id: String,
    pub agent_id: String,
    pub provider_id: String,
    pub parent_run_id: Option<String>,
    pub message: String,
    pub context_messages: Vec<Message>,
    pub history: Vec<Message>,
    pub sink: Arc<dyn crate::events::EventSink>,
    pub ctx: RunContext,
    pub budget: RunBudget,
    pub active_run_handle: Option<ActiveRunHandle>,
}

/// Central registry for active runs, concurrency limits, and run queueing.
/// Holds the active_runs map, semaphores for global and per-provider limits,
/// and a FIFO queue for pending runs.
pub struct RunRegistry {
    active_runs: Arc<Mutex<HashMap<String, ActiveRunState>>>,
    run_inboxes: Arc<Mutex<HashMap<String, Vec<RunInboxMessage>>>>,
    global_semaphore: Arc<Semaphore>,
    provider_semaphores: Arc<RwLock<HashMap<String, Arc<Semaphore>>>>,
    queue: Mutex<VecDeque<PendingRun>>,
    notify: Notify,
}

impl RunRegistry {
    pub fn new() -> Self {
        Self {
            active_runs: Arc::new(Mutex::new(HashMap::new())),
            run_inboxes: Arc::new(Mutex::new(HashMap::new())),
            global_semaphore: Arc::new(Semaphore::new(256)),
            provider_semaphores: Arc::new(RwLock::new(HashMap::new())),
            queue: Mutex::new(VecDeque::new()),
            notify: Notify::new(),
        }
    }

    // ── Active run management ──────────────────────────────────────────

    pub fn register(&self, run_id: String, state: ActiveRunState) {
        self.active_runs.lock().unwrap().insert(run_id, state);
    }

    pub fn get(&self, run_id: &str) -> Option<ActiveRunState> {
        self.active_runs.lock().unwrap().get(run_id).cloned()
    }

    pub fn get_mut<F, R>(&self, run_id: &str, f: F) -> Option<R>
    where
        F: FnOnce(&mut ActiveRunState) -> R,
    {
        let mut map = self.active_runs.lock().unwrap();
        map.get_mut(run_id).map(f)
    }

    pub fn list_active(&self) -> Vec<ActiveRunState> {
        self.active_runs.lock().unwrap().values().cloned().collect()
    }

    pub fn remove(&self, run_id: &str) -> Option<ActiveRunState> {
        self.active_runs.lock().unwrap().remove(run_id)
    }

    pub fn update_state<F>(&self, run_id: &str, f: F)
    where
        F: FnOnce(&mut ActiveRunState),
    {
        if let Some(state) = self.active_runs.lock().unwrap().get_mut(run_id) {
            f(state);
        }
    }

    pub fn is_active(&self, run_id: &str) -> bool {
        self.active_runs.lock().unwrap().contains_key(run_id)
    }

    pub fn count(&self) -> usize {
        self.active_runs.lock().unwrap().len()
    }

    pub fn active_runs_clone(&self) -> Arc<Mutex<HashMap<String, ActiveRunState>>> {
        self.active_runs.clone()
    }

    // ── Run inbox management ───────────────────────────────────────────

    pub fn send_message(&self, message: RunInboxMessage) -> Result<(), String> {
        if !self.is_active(&message.run_id) {
            return Err(format!("unknown active run: {}", message.run_id));
        }
        self.run_inboxes
            .lock()
            .unwrap()
            .entry(message.run_id.clone())
            .or_default()
            .push(message);
        Ok(())
    }

    pub fn drain_inbox(&self, run_id: &str) -> Vec<RunInboxMessage> {
        self.run_inboxes
            .lock()
            .unwrap()
            .remove(run_id)
            .unwrap_or_default()
    }

    pub fn remove_inbox(&self, run_id: &str) {
        self.run_inboxes.lock().unwrap().remove(run_id);
    }

    // ── Concurrency semaphores ─────────────────────────────────────────

    /// Try to acquire a global concurrency permit. Returns None if at capacity.
    pub fn try_acquire_global(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.global_semaphore.clone().try_acquire_owned().ok()
    }

    /// Try to acquire a per-provider concurrency permit. Returns None if at capacity.
    /// Creates the per-provider semaphore lazily if it doesn't exist yet.
    pub fn try_acquire_provider(
        &self,
        provider_id: &str,
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        let semaphore = if let Some(s) = self
            .provider_semaphores
            .read()
            .unwrap()
            .get(provider_id)
            .cloned()
        {
            s
        } else {
            let new_sem = Arc::new(Semaphore::new(64));
            self.provider_semaphores
                .write()
                .unwrap()
                .entry(provider_id.to_string())
                .or_insert(new_sem)
                .clone()
        };
        semaphore.try_acquire_owned().ok()
    }

    // ── FIFO queue ─────────────────────────────────────────────────────

    pub fn enqueue(&self, pending: PendingRun) {
        self.queue.lock().unwrap().push_back(pending);
        self.notify.notify_one();
    }

    pub fn dequeue(&self) -> Option<PendingRun> {
        self.queue.lock().unwrap().pop_front()
    }

    pub fn queue_depth(&self) -> usize {
        self.queue.lock().unwrap().len()
    }

    /// Notify the dequeue worker that permits may be available.
    pub fn notify(&self) {
        self.notify.notify_one();
    }

    /// Returns a reference to the notify for the dequeue background worker.
    pub fn notify_ref(&self) -> &Notify {
        &self.notify
    }

    /// Cancel a queued (not-yet-started) run by removing it from the queue.
    /// Returns the removed `PendingRun` if found, or `None` if the run was not queued.
    pub fn cancel_queued(&self, run_id: &str) -> Option<PendingRun> {
        let mut queue = self.queue.lock().unwrap();
        let pos = queue.iter().position(|p| p.run_id == run_id);
        pos.map(|i| queue.remove(i).unwrap())
    }

    /// Try to dequeue and return a pending run whose provider has capacity.
    /// Returns `None` if no queued run can be dispatched right now.
    pub fn try_dequeue(&self) -> Option<PendingRun> {
        let mut queue = self.queue.lock().unwrap();
        // Simple FIFO: check the front. If its provider is at capacity, we can't dispatch it.
        // For MVP, just pop front; the dequeue worker retries on notify.
        let front = queue.front()?;
        let provider_id = &front.provider_id;
        // Try to acquire permits — if both work, we can dispatch this run.
        let Ok(global_permit) = self.global_semaphore.clone().try_acquire_owned() else {
            return None;
        };
        let Some(provider_permit) = self.try_acquire_provider(provider_id) else {
            // Release the global permit we just acquired
            drop(global_permit);
            return None;
        };
        // Both permits acquired — pop the run
        let pending = queue.pop_front().unwrap();
        // Leak the permits — they'll be held until the run finishes
        std::mem::forget(global_permit);
        std::mem::forget(provider_permit);
        Some(pending)
    }
}

impl Default for RunRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Snapshot of scheduler state for inspection.
#[derive(Debug, Clone, Serialize)]
pub struct SchedulerStats {
    pub max_concurrent: u16,
    pub max_per_provider: u16,
    pub active_runs: usize,
    pub global_queue_depth: usize,
}

impl RunRegistry {
    /// Returns a snapshot of current scheduler statistics.
    pub fn stats(&self) -> SchedulerStats {
        SchedulerStats {
            max_concurrent: 256,
            max_per_provider: 64,
            active_runs: self.count(),
            global_queue_depth: self.queue_depth(),
        }
    }
}
