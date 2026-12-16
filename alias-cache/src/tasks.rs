//! The tasks a node cannot do without, and what the node does when one of
//! them is gone.
//!
//! A panic inside a spawned task does not take the process down: tokio
//! catches it, the task is over, and nothing else notices. A node whose
//! commit loop or Raft listener has died keeps its port open and answers
//! errors, or waits for ever; to anything that only checks the port it
//! looks alive. So the tasks the node needs are started through
//! [`CriticalTasks`], and when one of them panics, fails or returns without
//! a shutdown to show for it, the node stops, says why, and the process
//! exits with an error.

use std::fmt::Display;
use std::future::Future;
use std::sync::Arc;
use tokio::sync::watch;
use tracing::error;

/// Says why the node has to stop. The first thing that went down is the
/// cause and the one kept; what goes down after it is fallout.
#[derive(Clone, Default)]
pub struct FatalSignal(Arc<watch::Sender<Option<String>>>);

impl FatalSignal {
    pub fn channel() -> (Self, watch::Receiver<Option<String>>) {
        let (sender, receiver) = watch::channel(None);
        (Self(Arc::new(sender)), receiver)
    }

    /// Stop the node. `task` is what is gone and `what` happened to it.
    pub fn raise(&self, task: &'static str, what: impl Display) {
        let first = self.0.send_if_modified(|reason| {
            if reason.is_some() {
                return false;
            }
            *reason = Some(format!("{task} {what}"));
            true
        });
        if first {
            error!(task, %what, "a task the node needs is gone, stopping");
        }
    }

    /// Why the node has to stop, if it has to.
    pub fn reason(&self) -> Option<String> {
        self.0.borrow().clone()
    }
}

/// Starts the tasks the node needs and watches every one of them.
#[derive(Clone)]
pub struct CriticalTasks {
    fatal: FatalSignal,
    /// Raised by whoever runs the node when it is time for it to stop.
    shutdown: watch::Receiver<bool>,
    /// Raised by [`CriticalTasks::stop`]: the node is stopping, and it does
    /// not matter any more how a task ends.
    stopping: watch::Sender<bool>,
}

impl CriticalTasks {
    pub fn new(fatal: FatalSignal, shutdown: watch::Receiver<bool>) -> Self {
        Self {
            fatal,
            shutdown,
            stopping: watch::channel(false).0,
        }
    }

    /// For a node nobody can stop, in a test: a task that dies reports into
    /// a channel with no receiver, and nothing comes of it.
    pub fn detached() -> Self {
        let (fatal, _unwatched) = FatalSignal::channel();
        Self::new(fatal, watch::channel(false).1)
    }

    /// The node is stopping. A task that ends after this was expected to.
    pub fn stop(&self) {
        let _ = self.stopping.send(true);
    }

    /// Why the node has to stop, if a task gave a reason.
    pub fn reason(&self) -> Option<String> {
        self.fatal.reason()
    }

    /// A task that ends normally. Ending is for when a shutdown has been
    /// asked for; any other end stops the node.
    pub fn spawn(&self, name: &'static str, task: impl Future<Output = ()> + Send + 'static) {
        self.watch(name, async move {
            task.await;
            Ok::<(), std::convert::Infallible>(())
        });
    }

    /// A task that says how it ended. `Ok` is for when a shutdown has been
    /// asked for; anything else stops the node.
    pub fn spawn_fallible<E: Display + Send + 'static>(
        &self,
        name: &'static str,
        task: impl Future<Output = Result<(), E>> + Send + 'static,
    ) {
        self.watch(name, task);
    }

    fn watch<E: Display + Send + 'static>(
        &self,
        name: &'static str,
        task: impl Future<Output = Result<(), E>> + Send + 'static,
    ) {
        let (fatal, mut stopping) = (self.fatal.clone(), self.stopping.subscribe());
        let mut shutdown = self.shutdown.clone();
        tokio::spawn(async move {
            let joined = tokio::spawn(task).await;
            // The node is stopping: how the task ended is not a fault.
            if *shutdown.borrow_and_update() || *stopping.borrow_and_update() {
                return;
            }
            match joined {
                Ok(Ok(())) => fatal.raise(name, "returned without a shutdown"),
                Ok(Err(what)) => fatal.raise(name, format_args!("failed: {what}")),
                Err(joined) if joined.is_panic() => fatal.raise(name, "panicked"),
                // Taken down with the runtime.
                Err(_) => {}
            }
        });
    }

    /// Stop the node for this, unless it is stopping already.
    pub fn raise_unless_stopping(&self, task: &'static str, what: impl Display) {
        if !self.is_stopping() {
            self.fatal.raise(task, what);
        }
    }

    /// Whether the node is stopping, because a shutdown was asked for or
    /// because it is going down.
    pub fn is_stopping(&self) -> bool {
        *self.shutdown.borrow() || *self.stopping.subscribe().borrow()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::sync::oneshot;

    async fn reason_of(receiver: &mut watch::Receiver<Option<String>>) -> String {
        receiver
            .wait_for(Option::is_some)
            .await
            .unwrap()
            .clone()
            .unwrap()
    }

    #[tokio::test]
    async fn a_panicking_task_stops_the_node_and_is_named() {
        let (fatal, mut stopped) = FatalSignal::channel();
        let (shutdown, shutdown_receiver) = watch::channel(false);
        let critical = CriticalTasks::new(fatal.clone(), shutdown_receiver);
        critical.spawn("commit loop", async {
            tokio::task::yield_now().await;
            panic!("a bug in the loop");
        });
        assert_eq!(
            reason_of(&mut stopped).await,
            "commit loop panicked",
            "the panic itself is caught by tokio, this is what makes it count"
        );
        // What goes down later does not overwrite the cause.
        fatal.raise("raft rpc listener", "failed: closed");
        assert_eq!(fatal.reason().as_deref(), Some("commit loop panicked"));
        drop(shutdown);
    }

    #[tokio::test]
    async fn a_task_that_returns_on_its_own_stops_the_node() {
        let (fatal, mut stopped) = FatalSignal::channel();
        let (_shutdown, shutdown_receiver) = watch::channel(false);
        CriticalTasks::new(fatal, shutdown_receiver).spawn("expiry worker", async {});
        assert_eq!(
            reason_of(&mut stopped).await,
            "expiry worker returned without a shutdown"
        );
    }

    #[tokio::test]
    async fn a_task_that_fails_stops_the_node_and_says_why() {
        let (fatal, mut stopped) = FatalSignal::channel();
        let (_shutdown, shutdown_receiver) = watch::channel(false);
        CriticalTasks::new(fatal, shutdown_receiver)
            .spawn_fallible("raft rpc listener", async { Err("address in use") });
        assert_eq!(
            reason_of(&mut stopped).await,
            "raft rpc listener failed: address in use"
        );
    }

    #[tokio::test]
    async fn a_task_that_ends_after_the_shutdown_is_no_fault() {
        let (fatal, _stopped) = FatalSignal::channel();
        let (shutdown, shutdown_receiver) = watch::channel(false);
        let critical = CriticalTasks::new(fatal.clone(), shutdown_receiver);
        let (gone, waiting) = oneshot::channel::<()>();
        critical.spawn("expiry worker", async move {
            let _ = waiting.await;
        });
        shutdown.send(true).unwrap();
        let _ = gone.send(());
        // Long enough for the watcher to have seen the task end.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fatal.reason(), None);
        assert!(critical.is_stopping());
        // Nor is anything raised from a task once the node is stopping.
        critical.raise_unless_stopping("raft core", "stopped");
        assert_eq!(fatal.reason(), None);
    }

    #[tokio::test]
    async fn a_fault_raised_before_any_shutdown_counts() {
        let (fatal, _stopped) = FatalSignal::channel();
        let (_shutdown, shutdown_receiver) = watch::channel(false);
        let critical = CriticalTasks::new(fatal.clone(), shutdown_receiver);
        critical.raise_unless_stopping("raft core", "stopped");
        assert_eq!(
            fatal.reason().as_deref(),
            Some("raft core stopped"),
            "no shutdown was asked for, so it counts"
        );
    }

    #[tokio::test]
    async fn the_node_stopping_on_its_own_excuses_what_ends_after_it() {
        let (fatal, _stopped) = FatalSignal::channel();
        let (_shutdown, shutdown_receiver) = watch::channel(false);
        let critical = CriticalTasks::new(fatal.clone(), shutdown_receiver);
        let (gone, waiting) = oneshot::channel::<()>();
        critical.spawn("raft core watchdog", async move {
            let _ = waiting.await;
        });
        critical.stop();
        let _ = gone.send(());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fatal.reason(), None);
        assert!(critical.is_stopping());
    }
}
