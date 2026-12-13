//! The reader `websocket` spawns holds the socket's read half. Dropping the heartbeat it returns (its serving task
//! ended or was aborted) drops that half too, so the socket closes and the peer sees it.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use nanocode_code_mode::remote::{MessageWriter, SocketMessage, websocket};

/// A socket's read half that never yields and records when it is dropped.
struct ReadHalf(Arc<AtomicBool>);

impl Drop for ReadHalf {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl nanocode_sync::Stream for ReadHalf {
    type Item = Result<String, ()>;

    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Pending
    }
}

struct WriteHalf;

impl nanocode_sync::Sink<String> for WriteHalf {
    type Error = ();

    fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), ()>> {
        Poll::Ready(Ok(()))
    }

    fn start_send(self: Pin<&mut Self>, _: String) -> Result<(), ()> {
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), ()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), ()>> {
        Poll::Ready(Ok(()))
    }
}

#[test]
fn dropping_the_heartbeat_releases_the_sockets_read_half() {
    nanocode_executor::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a runtime")
        .block_on(async {
            let dropped = Arc::new(AtomicBool::new(false));
            let (writer, _writing) = MessageWriter::new_text(WriteHalf);
            let (_link, heartbeat) = websocket(
                ReadHalf(Arc::clone(&dropped)),
                writer,
                None,
                None,
                None,
                SocketMessage::Text,
                String::new,
                (Duration::from_secs(60), Duration::from_secs(60)),
            );
            nanocode_platform::sleep(Duration::from_millis(50)).await;
            assert!(
                !dropped.load(Ordering::SeqCst),
                "the read half lives while the heartbeat does"
            );
            drop(heartbeat);
            for _ in 0..200 {
                if dropped.load(Ordering::SeqCst) {
                    break;
                }
                nanocode_platform::sleep(Duration::from_millis(10)).await;
            }
            assert!(
                dropped.load(Ordering::SeqCst),
                "dropping the heartbeat drops the read half"
            );
        });
}
