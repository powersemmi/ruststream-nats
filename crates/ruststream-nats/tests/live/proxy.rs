//! A TCP proxy between a client and the server, for the links a test cannot get from the server
//! itself: a slow one, one that goes silent, one that carries a refusal.

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};

/// How a status line of the server starts, up to the digit that tells `404` from `408`.
const STATUS: &[u8] = b"NATS/1.0 40";

/// What the proxy does to the bytes on their way to the client. The other direction is untouched.
#[derive(Clone, Copy)]
pub(crate) enum Link {
    /// Passes them at no more than this many bytes a second.
    Slow(u32),
    /// Passes them up to the first `404` or `408` the server sends, and nothing after it.
    SilentFromTheFirstStatus,
    /// Turns every `404` and `408` into a `409`.
    Refusing,
}

/// The proxy. Dropping it stops it from accepting.
pub(crate) struct Proxy {
    url: String,
    accepting: JoinHandle<()>,
}

impl Proxy {
    /// A proxy in front of the server at `server`, a `nats://host:port` URL.
    pub(crate) async fn open(server: &str, link: Link) -> Self {
        let upstream = server.trim_start_matches("nats://").to_owned();
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the proxy did not bind");
        let port = listener
            .local_addr()
            .expect("the proxy has no address")
            .port();
        let accepting = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = TcpStream::connect(&upstream)
                    .await
                    .expect("the proxy did not reach the server");
                let (from_client, to_client) = client.into_split();
                let (from_server, to_server) = server.into_split();
                tokio::spawn(forward(from_client, to_server));
                tokio::spawn(shape(from_server, to_client, link));
            }
        });
        Self {
            url: format!("nats://127.0.0.1:{port}"),
            accepting,
        }
    }

    pub(crate) fn url(&self) -> &str {
        &self.url
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.accepting.abort();
    }
}

async fn forward(mut from: OwnedReadHalf, mut to: OwnedWriteHalf) {
    let _ = tokio::io::copy(&mut from, &mut to).await;
}

async fn shape(mut from: OwnedReadHalf, mut to: OwnedWriteHalf, link: Link) {
    let mut chunk = [0; 4096];
    // The end of a read that may be the start of a status line waits for the rest of it.
    let mut held = Vec::new();
    let mut due = Instant::now();
    loop {
        let Ok(read @ 1..) = from.read(&mut chunk).await else {
            return;
        };
        let mut bytes = std::mem::take(&mut held);
        bytes.extend_from_slice(&chunk[..read]);
        match link {
            Link::Slow(rate) => {
                let len = u32::try_from(bytes.len()).expect("a read is short");
                due = due.max(Instant::now()) + Duration::from_secs(1) * len / rate;
                sleep_until(due).await;
            }
            Link::SilentFromTheFirstStatus => {
                if let Some(at) = status_at(&bytes) {
                    let _ = to.write_all(&bytes[..at]).await;
                    // Reading on keeps the server from seeing a slow consumer.
                    while matches!(from.read(&mut chunk).await, Ok(1..)) {}
                    return;
                }
                held = bytes.split_off(bytes.len() - cut_status(&bytes));
            }
            Link::Refusing => {
                let mut start = 0;
                while let Some(at) = status_at(&bytes[start..]) {
                    let digit = start + at + STATUS.len();
                    if let Some(digit) = bytes.get_mut(digit) {
                        *digit = b'9';
                    }
                    start = digit;
                }
                held = bytes.split_off(bytes.len() - cut_status(&bytes));
            }
        }
        if to.write_all(&bytes).await.is_err() {
            return;
        }
    }
}

fn status_at(bytes: &[u8]) -> Option<usize> {
    bytes.windows(STATUS.len()).position(|seen| seen == STATUS)
}

/// How many bytes at the end are a status line cut short.
fn cut_status(bytes: &[u8]) -> usize {
    (1..=STATUS.len().min(bytes.len()))
        .rev()
        .find(|&len| STATUS.starts_with(&bytes[bytes.len() - len..]))
        .unwrap_or_default()
}
