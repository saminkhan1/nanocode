//! `SessionLog::delete` removes one scope's events through the log's own writer, and no other scope's.

use std::sync::Arc;

use nanocode_agent::{LogEntry, SessionLog};
use serde_json::value::to_raw_value;

fn run<F: std::future::Future<Output = ()>>(test: F) {
    nanocode_executor::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .expect("a runtime")
        .block_on(test);
}

fn entry(text: &str) -> LogEntry {
    LogEntry {
        request_id: None,
        event: to_raw_value(&serde_json::json!({ "type": "note", "text": text })).unwrap(),
    }
}

#[test]
fn deleting_a_session_log_removes_its_events_and_no_other_sessions() {
    run(async {
        let dir = std::env::temp_dir().join(format!("session-log-delete-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let host = Arc::new(
            nanocode_store_sqlite::Sqlite::open(&dir.join("log.sqlite"), nanocode_store_sqlite::Synchronous::Full)
                .unwrap(),
        );
        let migrated = SessionLog::migrate(&*host).await.unwrap();
        let gone = SessionLog::new(Arc::clone(&host), "gone", &migrated);
        let kept = SessionLog::new(Arc::clone(&host), "kept", &migrated);
        gone.append(&[entry("a"), entry("b")]).await.unwrap();
        kept.append(&[entry("c")]).await.unwrap();

        assert!(gone.delete().await.unwrap());
        assert!(!gone.delete().await.unwrap());
        assert!(gone.page(0, 10).await.unwrap().events.is_empty());
        assert_eq!(kept.page(0, 10).await.unwrap().events.len(), 1);
        // The log's own writer saw the delete: it writes nothing more, and a new log starts the scope afresh.
        assert!(gone.append(&[entry("late")]).await.is_err());
        let fresh = SessionLog::new(Arc::clone(&host), "gone", &migrated);
        assert!(fresh.page(0, 10).await.unwrap().events.is_empty());
        fresh.append(&[entry("d")]).await.unwrap();
        let events = fresh.page(0, 10).await.unwrap().events;
        assert_eq!(events.len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    });
}
