//! Who may speak on the raft port.
//!
//! What arrives there is obeyed: votes, log entries, whole snapshots, client
//! commands that were authenticated on another node. So a peer first proves
//! that it holds the cluster secret, and so does the node it called.
//!
//! ```text
//! caller                               listener
//!        <- nonce L
//!        -> nonce C, MAC("caller", L, C)
//!        <- MAC("listener", L, C)
//! ```
//!
//! The secret itself never travels, a recorded handshake is worth nothing
//! against a new nonce, and the two roles differ, so an answer cannot be
//! played back to whoever asked. It costs a round trip or two per connection,
//! and connections are kept. What follows is neither encrypted nor signed: on
//! a network others can write to, that is what `--tls-replication` is for.

use std::io;
use std::sync::Arc;

use aws_lc_rs::{hmac, rand};
use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const NONCE_LEN: usize = 32;
const TAG_LEN: usize = 32;

type Nonce = [u8; NONCE_LEN];

#[derive(Clone)]
pub struct ClusterSecret(Arc<hmac::Key>);

impl std::fmt::Debug for ClusterSecret {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ClusterSecret(..)")
    }
}

#[derive(Clone, Copy)]
enum Role {
    Caller,
    Listener,
}

impl ClusterSecret {
    pub fn new(secret: &Bytes) -> Self {
        Self(Arc::new(hmac::Key::new(hmac::HMAC_SHA256, secret)))
    }

    /// Nonces have a fixed length, so what is signed reads only one way.
    fn message(role: Role, listener: &Nonce, caller: &Nonce) -> Vec<u8> {
        let role: &[u8] = match role {
            Role::Caller => b"alias-cache raft caller",
            Role::Listener => b"alias-cache raft listener",
        };
        [role, listener, caller].concat()
    }

    fn sign(&self, role: Role, listener: &Nonce, caller: &Nonce) -> hmac::Tag {
        hmac::sign(&self.0, &Self::message(role, listener, caller))
    }

    /// In constant time.
    fn check(&self, role: Role, listener: &Nonce, caller: &Nonce, tag: &[u8]) -> io::Result<()> {
        hmac::verify(&self.0, &Self::message(role, listener, caller), tag).map_err(|_| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                "the raft peer does not hold this cluster's secret",
            )
        })
    }

    /// The side that opened the connection.
    pub async fn call(&self, stream: &mut (impl AsyncRead + AsyncWrite + Unpin)) -> io::Result<()> {
        let mut listener = [0; NONCE_LEN];
        stream.read_exact(&mut listener).await?;
        let caller = nonce()?;
        let tag = self.sign(Role::Caller, &listener, &caller);
        stream.write_all(&[&caller, tag.as_ref()].concat()).await?;
        stream.flush().await?;
        let mut tag = [0; TAG_LEN];
        stream.read_exact(&mut tag).await?;
        self.check(Role::Listener, &listener, &caller, &tag)
    }

    /// The side that accepted it. Reads a fixed number of bytes and nothing
    /// a stranger could make larger.
    pub async fn answer(
        &self,
        stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    ) -> io::Result<()> {
        let listener = nonce()?;
        stream.write_all(&listener).await?;
        stream.flush().await?;
        let mut caller = [0; NONCE_LEN];
        stream.read_exact(&mut caller).await?;
        let mut tag = [0; TAG_LEN];
        stream.read_exact(&mut tag).await?;
        self.check(Role::Caller, &listener, &caller, &tag)?;
        let tag = self.sign(Role::Listener, &listener, &caller);
        stream.write_all(tag.as_ref()).await?;
        stream.flush().await
    }
}

fn nonce() -> io::Result<Nonce> {
    let mut nonce = [0; NONCE_LEN];
    rand::fill(&mut nonce).map_err(|_| io::Error::other("no randomness for a raft handshake"))?;
    Ok(nonce)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn shake(caller: &str, listener: &str) -> (io::Result<()>, io::Result<()>) {
        let secret = |value: &str| ClusterSecret::new(&Bytes::copy_from_slice(value.as_bytes()));
        let (caller, listener) = (secret(caller), secret(listener));
        let (mut one, mut other) = tokio::io::duplex(256);
        let listening = tokio::spawn(async move { listener.answer(&mut other).await });
        let called = caller.call(&mut one).await;
        (called, listening.await.expect("listener should finish"))
    }

    #[tokio::test]
    async fn both_sides_have_to_hold_the_secret() {
        let (called, answered) = shake("secret", "secret").await;
        assert!(called.is_ok() && answered.is_ok());
        let (called, answered) = shake("guess", "secret").await;
        assert!(called.is_err() && answered.is_err());
    }

    #[tokio::test]
    async fn a_tag_made_for_the_other_role_is_refused() {
        let secret = ClusterSecret::new(&Bytes::from_static(b"secret"));
        let (mut stranger, mut node) = tokio::io::duplex(256);
        let listener = secret.clone();
        let listening = tokio::spawn(async move { listener.answer(&mut node).await });
        let mut nonce = [0; NONCE_LEN];
        stranger.read_exact(&mut nonce).await.expect("nonce");
        // What a listener would say to these nonces, played back to one.
        let tag = secret.sign(Role::Listener, &nonce, &nonce);
        stranger
            .write_all(&[&nonce, tag.as_ref()].concat())
            .await
            .expect("reply");
        assert!(listening.await.expect("listener should finish").is_err());
    }
}
