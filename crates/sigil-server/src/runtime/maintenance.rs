use std::sync::Arc;

use super::Runtime;

impl Runtime {
    #[allow(clippy::collapsible_if)]
    pub fn start_retention_cleanup(self: &Arc<Self>) {
        let runtime = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
                if let Ok(Some(hours_text)) = runtime.store.get_setting("delta_retention_hours") {
                    if let Ok(hours) = hours_text.parse::<i64>()
                        && hours > 0
                    {
                        match runtime.store.cleanup_deltas(hours) {
                            Ok(count) => {
                                if count > 0 {
                                    tracing::info!(
                                        count,
                                        "cleaned up delta events older than {hours}h"
                                    );
                                }
                            }
                            Err(error) => tracing::warn!(?error, "delta retention cleanup failed"),
                        }
                    }
                }
            }
        });
    }
}
