//! `Board::forget` rewrites every row naming a task, its platform thread's events included, so no row or checkpoint
//! keeps its text, and leaves every other task's rows as written.

use std::collections::BTreeMap;
use std::sync::Arc;

use nanocode_board::access::{Identity, Verifier};
use nanocode_board::checkpoint::Opened;
use nanocode_board::mirror::{Author, Join, Mode, SyncOp, Target};
use nanocode_board::{Board, NewTask, Op, TaskId};
use nanocode_turnlog::{LogHost, SqlLog};

const SCOPE: &str = "forget";

struct Own;

impl Verifier for Own {
    fn verify(&self, credential: &str) -> Option<String> {
        Some(credential.to_owned())
    }
}

fn run<F: std::future::Future<Output = ()>>(test: F) {
    nanocode_executor::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .expect("a runtime")
        .block_on(test);
}

async fn open(host: &Arc<dyn LogHost>) -> Board {
    Board::open(
        Arc::clone(host),
        SCOPE,
        Identity::verify(&Own, "agent:sync").unwrap(),
    )
    .await
    .unwrap()
}

/// A task started from a platform thread, as `nanocode-board-sync` writes one: its post, its link, a message in its
/// thread, an edit of it, and an answer out.
async fn task(board: &mut Board, name: &str, text: &str) {
    let id = TaskId(name.to_owned());
    let thread = Target::new("slack", format!("C1:{name}"));
    let sync = |sync: SyncOp| Op::Sync { sync };
    let spec = NewTask {
        id: id.clone(),
        parent: None,
        spec: format!("{text} root"),
        labels: BTreeMap::new(),
        needs: Vec::new(),
        terms: Default::default(),
    };
    board
        .submit_keyed(&format!("{name}/post"), 1, Op::Post { task: spec })
        .await
        .unwrap();
    let link = SyncOp::Link {
        task: id.clone(),
        target: thread.clone(),
        join: Join::Root {
            message: name.to_owned(),
        },
        mode: Mode::Always,
    };
    board
        .submit_keyed(&format!("{name}/link"), 2, sync(link))
        .await
        .unwrap();
    let author = Author {
        user: "U1".to_owned(),
        name: "someone".to_owned(),
        bot: false,
    };
    let import = SyncOp::Import {
        thread: thread.clone(),
        message: format!("{name}.2"),
        author,
        body: format!("{text} note"),
        context: None,
        sub: None,
        marker: None,
    };
    board
        .submit_keyed(&format!("{name}/note"), 3, sync(import))
        .await
        .unwrap();
    let edit = SyncOp::Edit {
        thread,
        message: format!("{name}.2"),
        body: format!("{text} edited"),
        version: 1,
    };
    board
        .submit_keyed(&format!("{name}/edit"), 4, sync(edit))
        .await
        .unwrap();
    let answer = SyncOp::Answer {
        task: id,
        body: format!("{text} reply"),
        reply_to: None,
        controls: Vec::new(),
    };
    board
        .submit_keyed(&format!("{name}/answer"), 5, sync(answer))
        .await
        .unwrap();
}

#[test]
fn forgetting_a_task_leaves_no_row_or_checkpoint_with_its_text_and_every_other_task_as_it_was() {
    run(async {
        let dir = std::env::temp_dir().join(format!("board-forget-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let sql = Arc::new(
            nanocode_store_sqlite::Sqlite::open(
                &dir.join("board.sqlite"),
                nanocode_store_sqlite::Synchronous::Full,
            )
            .unwrap(),
        );
        let migrated = SqlLog::migrate(&*sql).await.unwrap();
        let host: Arc<dyn LogHost> = Arc::new(SqlLog::new(sql, &migrated));
        let mut board = open(&host).await;
        board
            .submit_keyed("charter", 0, Op::Charter {})
            .await
            .unwrap();
        task(&mut board, "gone", "secret-gone").await;
        task(&mut board, "kept", "still-kept").await;
        assert!(board.checkpoint().await.unwrap());
        let mut other = open(&host).await;
        let before = host.load(SCOPE).await.unwrap();

        let erased = board.forget(&TaskId("gone".to_owned())).await.unwrap();

        assert_eq!(erased, 5);
        let rows = host.load(SCOPE).await.unwrap();
        assert_eq!(rows.len(), before.len());
        assert!(rows.iter().all(|(_, body)| !body.contains("secret-gone")));
        for text in [
            "still-kept root",
            "still-kept note",
            "still-kept edited",
            "still-kept reply",
        ] {
            assert!(
                rows.iter().any(|(_, body)| body.contains(text)),
                "{text} was kept"
            );
        }
        let saved = host.checkpoint(SCOPE).unwrap().await.unwrap().unwrap();
        assert_eq!(saved.seq, board.fold().next());
        for board in [&board, &open(&host).await] {
            assert!(board.fold().task(&TaskId("gone".to_owned())).is_none());
            assert!(board.fold().task(&TaskId("kept".to_owned())).is_some());
            assert!(!board.fold().snapshot_json().contains("secret-gone"));
            assert!(board.fold().snapshot_json().contains("still-kept reply"));
        }
        assert!(matches!(
            open(&host).await.opened(),
            Opened::Checkpoint { .. }
        ));
        // A retried write of the forgotten task is answered by its row and writes nothing.
        let retried = SyncOp::Answer {
            task: TaskId("gone".to_owned()),
            body: "secret-gone again".to_owned(),
            reply_to: None,
            controls: Vec::new(),
        };
        let applied = board
            .submit_keyed("gone/answer", 6, Op::Sync { sync: retried })
            .await
            .unwrap();
        assert!(applied.seq < before.len() as u64);
        assert_eq!(host.load(SCOPE).await.unwrap().len(), before.len());
        // Another handle opened before reads the rewritten rows only once it opens again; forgetting twice rewrites nothing.
        assert!(other.fold().snapshot_json().contains("secret-gone"));
        other = open(&host).await;
        assert!(!other.fold().snapshot_json().contains("secret-gone"));
        assert_eq!(other.forget(&TaskId("gone".to_owned())).await.unwrap(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    });
}
