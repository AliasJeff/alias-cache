//! Pub/Sub: who on this node is subscribed to what, and how a message
//! reaches them.
//!
//! Nothing here goes through the log. A publish is delivered to this node's
//! subscribers at once and handed to the other nodes, each of which does the
//! same for its own, so a message reaches a subscriber once whichever node it
//! was published on. What is promised is what Redis promises: a subscriber
//! has to be connected to get a message, and nobody keeps a copy for one
//! that was not.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use crate::tls::PeerConnector;
use bytes::Bytes;
use openraft::rt::WatchReceiver;
use tokio::sync::{Notify, mpsc};

use crate::protocol::{Frame, Request};
use crate::raft::RaftHandle;
use crate::state_machine::glob_match;

/// The pub/sub commands.
const COMMANDS: &[&[u8]] = &[
    b"SUBSCRIBE",
    b"UNSUBSCRIBE",
    b"PSUBSCRIBE",
    b"PUNSUBSCRIBE",
    b"SSUBSCRIBE",
    b"SUNSUBSCRIBE",
    b"PUBLISH",
    b"SMESSAGE",
    b"PUBSUB",
];

/// What a subscriber may have waiting before its connection is dropped: one
/// that reads slower than messages arrive must not take the node's memory
/// with it. The limit Redis ships with for a subscriber's output buffer.
const PENDING_LIMIT: usize = 32 * 1024 * 1024;

/// What may be waiting for one other node: it is down or far behind, and a
/// publish is not going to be kept for it without end. Over it, a message is
/// not kept for that node at all.
const PEER_LIMIT: usize = 64 * 1024 * 1024;

/// About what one hand-off to another node carries: what is queued goes
/// together up to this, and the rest in the next one. One round trip for a
/// burst instead of one a message.
const HAND_OFF_BYTES: usize = 1024 * 1024;

/// What a connection in subscribe mode may still run under RESP2, where the
/// replies to anything else could not be told from a message.
const ALLOWED_IN_SUBSCRIBE_MODE: &[&[u8]] = &[
    b"SUBSCRIBE",
    b"UNSUBSCRIBE",
    b"PSUBSCRIBE",
    b"PUNSUBSCRIBE",
    b"SSUBSCRIBE",
    b"SUNSUBSCRIBE",
    b"PING",
    b"QUIT",
    b"RESET",
];

pub(crate) fn is_command(command: &[u8]) -> bool {
    COMMANDS
        .iter()
        .any(|name| command.eq_ignore_ascii_case(name))
}

/// A connection in subscribe mode may run this under RESP2.
pub(crate) fn allowed_in_subscribe_mode(command: &[u8]) -> bool {
    ALLOWED_IN_SUBSCRIBE_MODE
        .iter()
        .any(|name| command.eq_ignore_ascii_case(name))
}

/// The answer to anything else, `name` being the command as CLIENT LIST
/// writes it.
pub(crate) fn not_in_this_context(name: &str) -> Frame {
    Frame::error(format!(
        "ERR Can't execute '{name}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
    ))
}

/// Whether a command takes or drops subscriptions, and so answers with
/// confirmations instead of one reply.
fn is_subscription_command(command: &[u8]) -> bool {
    ALLOWED_IN_SUBSCRIBE_MODE
        .iter()
        .take(6)
        .any(|name| command.eq_ignore_ascii_case(name))
}

/// The three kinds of subscription. A pattern never matches a shard channel,
/// and a shard channel's subscribers are counted on their own.
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Channel,
    Pattern,
    Shard,
}

impl Kind {
    /// The kind a subscription command is about.
    fn of(command: &[u8]) -> Self {
        if ["PSUBSCRIBE", "PUNSUBSCRIBE"]
            .iter()
            .any(|name| command.eq_ignore_ascii_case(name.as_bytes()))
        {
            Kind::Pattern
        } else if ["SSUBSCRIBE", "SUNSUBSCRIBE"]
            .iter()
            .any(|name| command.eq_ignore_ascii_case(name.as_bytes()))
        {
            Kind::Shard
        } else {
            Kind::Channel
        }
    }

    /// Whether the command is the one that takes subscriptions of this kind.
    fn takes(self, command: &[u8]) -> bool {
        let word = match self {
            Kind::Channel => "SUBSCRIBE",
            Kind::Pattern => "PSUBSCRIBE",
            Kind::Shard => "SSUBSCRIBE",
        };
        command.eq_ignore_ascii_case(word.as_bytes())
    }

    fn subscribe_word(self) -> &'static str {
        match self {
            Kind::Channel => "subscribe",
            Kind::Pattern => "psubscribe",
            Kind::Shard => "ssubscribe",
        }
    }

    fn unsubscribe_word(self) -> &'static str {
        match self {
            Kind::Channel => "unsubscribe",
            Kind::Pattern => "punsubscribe",
            Kind::Shard => "sunsubscribe",
        }
    }
}

/// What one connection is subscribed to, and what was delivered to it and
/// not written yet.
pub struct Subscriber {
    pending: Mutex<VecDeque<Frame>>,
    pending_bytes: AtomicUsize,
    /// Signalled whenever something lands in `pending`.
    delivered: Notify,
    /// Set when the connection is to be dropped, for reading too slowly.
    dropped: AtomicBool,
    /// Whether there is any subscription, kept beside the lists so that a
    /// connection's loop can ask without a lock, once for every batch of
    /// commands it reads.
    subscribed: AtomicBool,
    subscriptions: Mutex<Subscriptions>,
}

/// A connection's subscriptions, in the order they were made and none twice.
#[derive(Default)]
struct Subscriptions {
    channels: Vec<Bytes>,
    patterns: Vec<Bytes>,
    shards: Vec<Bytes>,
}

impl Subscriptions {
    fn list(&mut self, kind: Kind) -> &mut Vec<Bytes> {
        match kind {
            Kind::Channel => &mut self.channels,
            Kind::Pattern => &mut self.patterns,
            Kind::Shard => &mut self.shards,
        }
    }

    /// What the confirmations of a subscribe or unsubscribe count: channels
    /// and patterns together, shard channels on their own.
    fn count(&self, kind: Kind) -> i64 {
        match kind {
            Kind::Shard => self.shards.len() as i64,
            _ => (self.channels.len() + self.patterns.len()) as i64,
        }
    }

    fn is_empty(&self) -> bool {
        self.channels.is_empty() && self.patterns.is_empty() && self.shards.is_empty()
    }
}

impl Subscriber {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            pending: Mutex::new(VecDeque::new()),
            pending_bytes: AtomicUsize::new(0),
            delivered: Notify::new(),
            dropped: AtomicBool::new(false),
            subscribed: AtomicBool::new(false),
            subscriptions: Mutex::new(Subscriptions::default()),
        })
    }

    fn pending(&self) -> std::sync::MutexGuard<'_, VecDeque<Frame>> {
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn subscriptions(&self) -> std::sync::MutexGuard<'_, Subscriptions> {
        self.subscriptions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Put a delivery in front of the connection. Over the limit, the
    /// connection is dropped instead: what it never reads is not kept.
    fn offer(&self, frame: Frame) {
        let bytes = encoded_size(&frame);
        let mut pending = self.pending();
        if self.dropped.load(Ordering::Acquire) {
            return;
        }
        if self.pending_bytes.load(Ordering::Relaxed) + bytes > PENDING_LIMIT {
            self.dropped.store(true, Ordering::Release);
            pending.clear();
            self.pending_bytes.store(0, Ordering::Relaxed);
        } else {
            pending.push_back(frame);
            self.pending_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
        drop(pending);
        self.delivered.notify_one();
    }

    /// Resolve once the connection has a push to write, or is to be dropped.
    pub(crate) async fn waiting(&self) {
        let notified = self.delivered.notified();
        if self.has_pending() || self.is_dropped() {
            return;
        }
        notified.await
    }

    pub(crate) fn has_pending(&self) -> bool {
        !self.pending().is_empty()
    }

    pub(crate) fn is_dropped(&self) -> bool {
        self.dropped.load(Ordering::Acquire)
    }

    /// Everything delivered and not written yet, oldest first.
    pub(crate) fn take_pending(&self) -> Vec<Frame> {
        let frames = std::mem::take(&mut *self.pending()).into_iter().collect();
        self.pending_bytes.store(0, Ordering::Relaxed);
        frames
    }

    /// Confirmations of the connection's own commands, for its loop to
    /// write next.
    pub(crate) fn queue(&self, frames: Vec<Frame>) {
        let mut pending = self.pending();
        for frame in frames {
            pending.push_back(frame);
        }
        drop(pending);
        self.delivered.notify_one();
    }

    pub(crate) fn is_subscribed(&self) -> bool {
        self.subscribed.load(Ordering::Acquire)
    }

    /// Said once the lists have changed, under their lock still.
    fn settled(&self, own: &Subscriptions) {
        self.subscribed.store(!own.is_empty(), Ordering::Release);
    }

    /// Channel, pattern and shard channel counts, for CLIENT LIST.
    pub(crate) fn counts(&self) -> (usize, usize, usize) {
        let subscriptions = self.subscriptions();
        (
            subscriptions.channels.len(),
            subscriptions.patterns.len(),
            subscriptions.shards.len(),
        )
    }
}

/// Roughly what a frame takes on the wire: its bulk strings and nothing of
/// the framing, which is small next to them.
fn encoded_size(frame: &Frame) -> usize {
    match frame {
        Frame::BulkString(bytes) | Frame::SimpleString(bytes) | Frame::Error(bytes) => bytes.len(),
        Frame::Array(values) | Frame::Push(values) => {
            values.iter().map(|value| encoded_size(value) + 16).sum()
        }
        _ => 16,
    }
}

/// Whether a weak reference is to a subscriber that is still connected.
fn points_at(subscriber: &Weak<Subscriber>, live: &Subscriber) -> bool {
    std::ptr::eq(subscriber.as_ptr(), live)
}

struct Inner {
    channels: HashMap<Bytes, Vec<Weak<Subscriber>>>,
    patterns: HashMap<Bytes, Vec<Weak<Subscriber>>>,
    shards: HashMap<Bytes, Vec<Weak<Subscriber>>>,
}

impl Inner {
    fn table(&mut self, kind: Kind) -> &mut HashMap<Bytes, Vec<Weak<Subscriber>>> {
        match kind {
            Kind::Channel => &mut self.channels,
            Kind::Pattern => &mut self.patterns,
            Kind::Shard => &mut self.shards,
        }
    }
}

/// What is queued for one other node: the queue, and how many bytes of it
/// are waiting to be sent.
struct HandOff {
    sender: mpsc::UnboundedSender<(Bytes, Bytes)>,
    waiting: Arc<AtomicUsize>,
}

/// Every subscription on this node.
pub struct PubSub {
    inner: Mutex<Inner>,
    /// One queue per peer node, in the order messages were published here.
    peers: Mutex<HashMap<String, HandOff>>,
}

impl PubSub {
    fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                channels: HashMap::new(),
                patterns: HashMap::new(),
                shards: HashMap::new(),
            }),
            peers: Mutex::new(HashMap::new()),
        }
    }

    fn inner(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// References to connections that ended go as they are passed over.
    fn live(subscribers: &mut Vec<Weak<Subscriber>>) -> Vec<Arc<Subscriber>> {
        subscribers.retain(|subscriber| subscriber.strong_count() > 0);
        subscribers.iter().filter_map(Weak::upgrade).collect()
    }

    /// One confirmation per name, in the order asked for. A name subscribed
    /// to already is confirmed again, the way Redis does, without being
    /// counted twice.
    fn subscribe(&self, subscriber: &Arc<Subscriber>, names: &[Bytes], kind: Kind) -> Vec<Frame> {
        let weak = Arc::downgrade(subscriber);
        let mut inner = self.inner();
        let mut own = subscriber.subscriptions();
        let confirmations: Vec<Frame> = names
            .iter()
            .map(|name| {
                if !own.list(kind).iter().any(|known| known == name) {
                    inner
                        .table(kind)
                        .entry(name.clone())
                        .or_default()
                        .push(weak.clone());
                    own.list(kind).push(name.clone());
                }
                confirmation(kind.subscribe_word(), Some(name.clone()), own.count(kind))
            })
            .collect();
        subscriber.settled(&own);
        confirmations
    }

    /// No names means every subscription of the kind. The connection is told
    /// of each one it loses, and told once with a nil name when it had none.
    fn unsubscribe(
        &self,
        subscriber: &Subscriber,
        names: Option<&[Bytes]>,
        kind: Kind,
    ) -> Vec<Frame> {
        let mut inner = self.inner();
        let mut own = subscriber.subscriptions();
        let names: Vec<Bytes> = names.map_or_else(|| own.list(kind).clone(), <[Bytes]>::to_vec);
        if names.is_empty() {
            // Told once, with no name, that there was nothing to lose: the
            // count it is left with all the same.
            return vec![confirmation(kind.unsubscribe_word(), None, own.count(kind))];
        }
        let confirmations: Vec<Frame> = names
            .iter()
            .map(|name| {
                own.list(kind).retain(|known| known != name);
                if let Some(subscribers) = inner.table(kind).get_mut(name) {
                    subscribers.retain(|waiting| !points_at(waiting, subscriber));
                    if subscribers.is_empty() {
                        inner.table(kind).remove(name);
                    }
                }
                confirmation(kind.unsubscribe_word(), Some(name.clone()), own.count(kind))
            })
            .collect();
        subscriber.settled(&own);
        confirmations
    }

    /// A connection ended, or starts over: nothing of it stays subscribed.
    pub(crate) fn remove(&self, subscriber: &Subscriber) {
        let kinds = [Kind::Channel, Kind::Pattern, Kind::Shard];
        let mut inner = self.inner();
        let mut own = subscriber.subscriptions();
        for kind in kinds {
            for name in std::mem::take(own.list(kind)) {
                if let Some(subscribers) = inner.table(kind).get_mut(&name) {
                    subscribers.retain(|waiting| !points_at(waiting, subscriber));
                    if subscribers.is_empty() {
                        inner.table(kind).remove(&name);
                    }
                }
            }
        }
        subscriber.settled(&own);
    }

    /// Deliver a message to this node's subscribers. The number of clients
    /// that received it, counted once per subscription the way Redis counts
    /// it: one subscribed by channel and by a matching pattern is two.
    pub(crate) fn publish(&self, channel: &Bytes, message: &Bytes, shard: bool) -> i64 {
        let kind = if shard { Kind::Shard } else { Kind::Channel };
        let mut inner = self.inner();
        let mut delivered = 0_i64;
        if let Some(subscribers) = inner.table(kind).get_mut(channel) {
            for subscriber in Self::live(subscribers) {
                subscriber.offer(message_frame(channel, message, shard));
                delivered += 1;
            }
            if subscribers.is_empty() {
                inner.table(kind).remove(channel);
            }
        }
        if shard {
            // A shard channel is not broadcast, and a pattern does not match it.
            return delivered;
        }
        for (pattern, subscribers) in inner.patterns.iter_mut() {
            if !glob_match(pattern, channel) {
                continue;
            }
            for subscriber in Self::live(subscribers) {
                subscriber.offer(Frame::Push(vec![
                    Frame::bulk_string("pmessage"),
                    Frame::bulk_string(pattern.clone()),
                    Frame::bulk_string(channel.clone()),
                    Frame::bulk_string(message.clone()),
                ]));
                delivered += 1;
            }
        }
        inner
            .patterns
            .retain(|_, subscribers| !subscribers.is_empty());
        delivered
    }

    /// The channels with a subscriber on this node, alphabetically, that
    /// match `pattern` if there is one.
    pub(crate) fn channels(&self, pattern: Option<&[u8]>, shard: bool) -> Vec<Bytes> {
        let kind = if shard { Kind::Shard } else { Kind::Channel };
        let mut inner = self.inner();
        let table = inner.table(kind);
        table.retain(|_, subscribers| {
            Self::live(subscribers);
            !subscribers.is_empty()
        });
        table
            .keys()
            .filter(|channel| pattern.is_none_or(|pattern| glob_match(pattern, channel)))
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// Subscribers on this node for each channel, in the order asked for.
    pub(crate) fn numsub(&self, channels: &[Bytes], shard: bool) -> Vec<(Bytes, i64)> {
        let kind = if shard { Kind::Shard } else { Kind::Channel };
        let mut inner = self.inner();
        channels
            .iter()
            .map(|channel| {
                let count = inner.table(kind).get_mut(channel).map_or(0, |subscribers| {
                    Self::live(subscribers);
                    subscribers.len() as i64
                });
                (channel.clone(), count)
            })
            .collect()
    }

    /// Patterns with a subscriber on this node.
    pub(crate) fn numpat(&self) -> i64 {
        let mut inner = self.inner();
        inner.patterns.retain(|_, subscribers| {
            Self::live(subscribers);
            !subscribers.is_empty()
        });
        inner.patterns.len() as i64
    }

    /// The other nodes of the cluster, by address. A node that has not
    /// heard from the leader yet knows none, and hands nothing on.
    pub(crate) fn peer_addresses(raft: &RaftHandle) -> Vec<String> {
        let metrics = raft.metrics();
        let me = metrics.borrow_watched().id;
        let peers: Vec<String> = metrics
            .borrow_watched()
            .membership_config
            .nodes()
            .filter(|(id, _)| **id != me)
            .map(|(_, node)| node.addr.clone())
            .collect();
        drop(metrics);
        peers
    }

    /// Queue a message for each of `peers`, in the order published here, so
    /// that their own subscribers get it too. The publishing connection does
    /// not wait for any of them: each node has a task of its own that sends
    /// what is queued for it. Best effort, as a publish is: a node that is
    /// down or too far behind does not get this message.
    fn hand_out(
        &self,
        peers: &[String],
        channel: &Bytes,
        message: &Bytes,
        peer_connector: Option<PeerConnector>,
    ) {
        let mut hand_offs = self
            .peers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // A node that left the cluster is queued nothing more; its task ends
        // once it has sent what it was given.
        hand_offs.retain(|address, _| peers.contains(address));
        for address in peers {
            let hand_off = hand_offs
                .entry(address.clone())
                .or_insert_with(|| Self::hand_off(address, peer_connector.clone()));
            let queued = hand_off.offer(channel, message);
            if !queued && hand_off.sender.is_closed() {
                // Its task is gone, which is to say the runtime is. The next
                // message finds a new queue.
                hand_offs.remove(address);
            }
        }
    }

    /// Hand a message to every other node, in the order published here, so
    /// that their own subscribers get it too.
    async fn hand_to_peers(
        &self,
        raft: &RaftHandle,
        channel: &Bytes,
        message: &Bytes,
        peer_connector: Option<PeerConnector>,
    ) {
        let peers = Self::peer_addresses(raft);
        self.hand_out(&peers, channel, message, peer_connector);
    }

    /// The queue to one node, with the task that empties it. The task sends
    /// what it is given a lot at a time, each lot in order: two messages
    /// published in order reach the node in order, and a burst costs one
    /// round trip.
    fn hand_off(address: &str, peer_connector: Option<PeerConnector>) -> HandOff {
        let (sender, mut receiver) = mpsc::unbounded_channel::<(Bytes, Bytes)>();
        let waiting = Arc::new(AtomicUsize::new(0));
        let task_waiting = Arc::clone(&waiting);
        let target = address.to_string();
        tokio::spawn(async move {
            while let Some(first) = receiver.recv().await {
                let (messages, bytes) = lot(&mut receiver, first);
                task_waiting.fetch_sub(bytes, Ordering::Relaxed);
                if crate::raft::send_publish(&target, messages, peer_connector.clone())
                    .await
                    .is_err()
                {
                    // The node is not there. What queued up behind this lot
                    // was published while it was away, and nobody there was
                    // subscribed to it: it is not kept to be sent late.
                    give_up(&task_waiting, &mut receiver);
                }
            }
        });
        HandOff { sender, waiting }
    }
}

impl HandOff {
    /// Queue a message for the node, unless too much is waiting for it
    /// already. Whether the message was queued.
    fn offer(&self, channel: &Bytes, message: &Bytes) -> bool {
        let bytes = channel.len() + message.len();
        if self.waiting.fetch_add(bytes, Ordering::Relaxed) + bytes > PEER_LIMIT {
            self.waiting.fetch_sub(bytes, Ordering::Relaxed);
            return false;
        }
        let queued = self.sender.send((channel.clone(), message.clone())).is_ok();
        if !queued {
            self.waiting.fetch_sub(bytes, Ordering::Relaxed);
        }
        queued
    }
}

/// `first` and what else is queued behind it, until one more would take the
/// lot past [`HAND_OFF_BYTES`]. A lot never has a message out of order: what
/// is left is the head of the next one.
fn lot(
    receiver: &mut mpsc::UnboundedReceiver<(Bytes, Bytes)>,
    first: (Bytes, Bytes),
) -> (Vec<(Bytes, Bytes)>, usize) {
    let mut messages = vec![first];
    let mut bytes = messages[0].0.len() + messages[0].1.len();
    while bytes < HAND_OFF_BYTES {
        let Ok((channel, message)) = receiver.try_recv() else {
            break;
        };
        bytes += channel.len() + message.len();
        messages.push((channel, message));
    }
    (messages, bytes)
}

/// A lot was not sent, and the node is gone: what queued up behind it is
/// dropped with it, and is not waited for any more.
fn give_up(waiting: &AtomicUsize, receiver: &mut mpsc::UnboundedReceiver<(Bytes, Bytes)>) {
    let mut stale = 0;
    while let Ok((channel, message)) = receiver.try_recv() {
        stale += channel.len() + message.len();
    }
    waiting.fetch_sub(stale, Ordering::Relaxed);
}

fn confirmation(word: &'static str, name: Option<Bytes>, count: i64) -> Frame {
    Frame::Push(vec![
        Frame::bulk_string(word),
        name.map_or(Frame::Null, Frame::BulkString),
        Frame::Integer(count),
    ])
}

fn message_frame(channel: &Bytes, message: &Bytes, shard: bool) -> Frame {
    Frame::Push(vec![
        Frame::bulk_string(if shard { "smessage" } else { "message" }),
        Frame::bulk_string(channel.clone()),
        Frame::bulk_string(message.clone()),
    ])
}

static REGISTRIES: OnceLock<Mutex<HashMap<u64, Arc<PubSub>>>> = OnceLock::new();

/// The registry of the node `node` is. A process runs one node; the tests
/// that run several in one process must not let them see each other's
/// subscribers, or a message handed from one to the other would be delivered
/// twice. `0` is for a connection that is on no node.
pub(crate) fn registry(node: u64) -> Arc<PubSub> {
    let mut registries = REGISTRIES
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Arc::clone(
        registries
            .entry(node)
            .or_insert_with(|| Arc::new(PubSub::new())),
    )
}

/// What is wrong with a pub/sub command's shape, the way Redis says it.
/// `None` when there is nothing, and for any other command.
pub(crate) fn check(request: &Request) -> Option<Frame> {
    let Request::Command(arguments) = request;
    let command = arguments.first()?.as_ref();
    let arity = |name: &str| {
        Some(Frame::error(format!(
            "ERR wrong number of arguments for '{name}' command"
        )))
    };
    if ["SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE"]
        .iter()
        .any(|name| command.eq_ignore_ascii_case(name.as_bytes()))
        && arguments.len() < 2
    {
        return arity(&String::from_utf8_lossy(command).to_ascii_lowercase());
    }
    if command.eq_ignore_ascii_case(b"PUBLISH") && arguments.len() != 3 {
        return arity("publish");
    }
    if command.eq_ignore_ascii_case(b"SMESSAGE") && arguments.len() != 3 {
        return arity("smessage");
    }
    if command.eq_ignore_ascii_case(b"PUBSUB") && arguments.len() < 2 {
        return arity("pubsub");
    }
    None
}

/// The answer to PUBSUB.
fn pubsub_command(registry: &PubSub, arguments: &[Bytes]) -> Frame {
    let subcommand = &arguments[0];
    let rest = &arguments[1..];
    let as_typed = String::from_utf8_lossy(subcommand);
    let syntax_error = || {
        Frame::error(format!(
            "ERR unknown subcommand or wrong number of arguments for '{as_typed}'. Try PUBSUB HELP."
        ))
    };
    for (word, shard) in [("CHANNELS", false), ("SHARDCHANNELS", true)] {
        if subcommand.eq_ignore_ascii_case(word.as_bytes()) {
            if rest.len() > 1 {
                return syntax_error();
            }
            return Frame::Array(
                registry
                    .channels(rest.first().map(|pattern| pattern.as_ref()), shard)
                    .into_iter()
                    .map(Frame::BulkString)
                    .collect(),
            );
        }
    }
    for (word, shard) in [("NUMSUB", false), ("SHARDNUMSUB", true)] {
        if subcommand.eq_ignore_ascii_case(word.as_bytes()) {
            return Frame::Array(
                registry
                    .numsub(rest, shard)
                    .into_iter()
                    .flat_map(|(channel, count)| {
                        [Frame::BulkString(channel), Frame::Integer(count)]
                    })
                    .collect(),
            );
        }
    }
    if subcommand.eq_ignore_ascii_case(b"NUMPAT") {
        if !rest.is_empty() {
            return Frame::error("ERR wrong number of arguments for 'pubsub|numpat' command");
        }
        return Frame::Integer(registry.numpat());
    }
    Frame::error(format!(
        "ERR unknown subcommand '{as_typed}'. Try PUBSUB HELP."
    ))
}

/// What a pub/sub command came to for the connection that ran it.
#[derive(Debug, PartialEq)]
pub(crate) enum Outcome {
    /// One reply, in the ordinary place.
    Reply(Frame),
    /// Confirmations: pushes for the connection to write next, or one array
    /// of them in the command's place inside an EXEC.
    Confirmations(Vec<Frame>),
}

/// Run a pub/sub command for `subscriber`'s connection, without the hand-off
/// to the other nodes. `None` for any other command. The second part is a
/// message the other nodes are to get too, if one was published.
pub(crate) fn run(
    registry: &PubSub,
    subscriber: &Arc<Subscriber>,
    request: &Request,
) -> Option<(Outcome, Option<(Bytes, Bytes)>)> {
    let Request::Command(arguments) = request;
    let command = arguments.first()?.as_ref();
    if !is_command(command) {
        return None;
    }
    if let Some(error) = check(request) {
        return Some((Outcome::Reply(error), None));
    }
    let names: Vec<Bytes> = arguments[1..].to_vec();
    if is_subscription_command(command) {
        let kind = Kind::of(command);
        let frames = if kind.takes(command) {
            registry.subscribe(subscriber, &names, kind)
        } else {
            registry.unsubscribe(
                subscriber,
                (!names.is_empty()).then_some(names.as_slice()),
                kind,
            )
        };
        return Some((Outcome::Confirmations(frames), None));
    }
    if command.eq_ignore_ascii_case(b"PUBLISH") || command.eq_ignore_ascii_case(b"SMESSAGE") {
        // A shard channel reaches the subscribers on this node and no
        // others, which is what sharding it is for.
        let shard = command.eq_ignore_ascii_case(b"SMESSAGE");
        let delivered = registry.publish(&names[0], &names[1], shard);
        let handed_on = (!shard).then(|| (names[0].clone(), names[1].clone()));
        return Some((Outcome::Reply(Frame::Integer(delivered)), handed_on));
    }
    Some((Outcome::Reply(pubsub_command(registry, &names)), None))
}

/// Run a pub/sub command for `subscriber`'s connection, handing what was
/// published on to the other nodes. `None` for any other command.
pub(crate) async fn execute(
    raft: &RaftHandle,
    registry: &PubSub,
    subscriber: &Arc<Subscriber>,
    request: &Request,
    peer_connector: Option<PeerConnector>,
) -> Option<Outcome> {
    let (outcome, published) = run(registry, subscriber, request)?;
    if let Some((channel, message)) = published {
        registry
            .hand_to_peers(raft, &channel, &message, peer_connector)
            .await;
    }
    Some(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command(parts: &[&[u8]]) -> Request {
        Request::Command(
            parts
                .iter()
                .map(|part| Bytes::copy_from_slice(part))
                .collect(),
        )
    }

    fn outcome(registry: &PubSub, subscriber: &Arc<Subscriber>, parts: &[&[u8]]) -> Outcome {
        run(registry, subscriber, &command(parts))
            .expect("a pub/sub command")
            .0
    }

    fn bulk(value: &[u8]) -> Frame {
        Frame::BulkString(Bytes::copy_from_slice(value))
    }

    fn integer(value: i64) -> Frame {
        Frame::Integer(value)
    }

    #[test]
    fn subscribe_confirms_each_channel_with_the_running_total() {
        let registry = PubSub::new();
        let subscriber = Subscriber::new();
        assert!(!subscriber.is_subscribed());
        assert_eq!(
            outcome(&registry, &subscriber, &[b"SUBSCRIBE", b"news", b"sport"]),
            Outcome::Confirmations(vec![
                Frame::Push(vec![bulk(b"subscribe"), bulk(b"news"), integer(1)]),
                Frame::Push(vec![bulk(b"subscribe"), bulk(b"sport"), integer(2)]),
            ])
        );
        // Subscribing again is confirmed again and counted once.
        assert_eq!(
            outcome(&registry, &subscriber, &[b"SUBSCRIBE", b"news"]),
            Outcome::Confirmations(vec![Frame::Push(vec![
                bulk(b"subscribe"),
                bulk(b"news"),
                integer(2)
            ])])
        );
        assert_eq!(
            outcome(
                &registry,
                &subscriber,
                &[b"PSUBSCRIBE", b"news", b"hobby.*"]
            ),
            Outcome::Confirmations(vec![
                Frame::Push(vec![bulk(b"psubscribe"), bulk(b"news"), integer(3)]),
                Frame::Push(vec![bulk(b"psubscribe"), bulk(b"hobby.*"), integer(4)]),
            ])
        );
        assert_eq!(
            outcome(&registry, &subscriber, &[b"SSUBSCRIBE", b"shard"]),
            Outcome::Confirmations(vec![Frame::Push(vec![
                bulk(b"ssubscribe"),
                bulk(b"shard"),
                integer(1)
            ])]),
            "a shard channel counts on its own"
        );
        assert_eq!(subscriber.counts(), (2, 2, 1));
    }

    #[test]
    fn a_publish_reaches_every_subscriber_once_per_subscription() {
        let registry = PubSub::new();
        let by_channel = Subscriber::new();
        let by_pattern = Subscriber::new();
        let both = Subscriber::new();
        for subscriber in [&by_channel, &both] {
            registry.subscribe(subscriber, &[Bytes::from_static(b"news")], Kind::Channel);
        }
        for subscriber in [&by_pattern, &both] {
            registry.subscribe(subscriber, &[Bytes::from_static(b"n*")], Kind::Pattern);
        }
        let delivered = registry.publish(
            &Bytes::from_static(b"news"),
            &Bytes::from_static(b"hello"),
            false,
        );
        assert_eq!(delivered, 4);
        assert_eq!(
            by_channel.take_pending(),
            vec![Frame::Push(vec![
                bulk(b"message"),
                bulk(b"news"),
                bulk(b"hello")
            ])]
        );
        assert_eq!(
            by_pattern.take_pending(),
            vec![Frame::Push(vec![
                bulk(b"pmessage"),
                bulk(b"n*"),
                bulk(b"news"),
                bulk(b"hello")
            ])]
        );
        assert_eq!(both.take_pending().len(), 2);
        // A channel only the pattern subscribers are told of.
        assert_eq!(
            registry.publish(
                &Bytes::from_static(b"note"),
                &Bytes::from_static(b"x"),
                false
            ),
            2
        );
        assert_eq!(
            registry.publish(
                &Bytes::from_static(b"other"),
                &Bytes::from_static(b"x"),
                false
            ),
            0
        );
        // What came after the first delivery is still waiting.
        assert_eq!(by_pattern.take_pending().len(), 1);
        assert!(!by_pattern.has_pending());
    }

    #[test]
    fn unsubscribing_names_what_was_dropped() {
        let registry = PubSub::new();
        let subscriber = Subscriber::new();
        outcome(&registry, &subscriber, &[b"SUBSCRIBE", b"a", b"b"]);
        outcome(&registry, &subscriber, &[b"PSUBSCRIBE", b"p"]);
        // Unsubscribing from every channel names each as it goes, counted
        // with the pattern still held.
        assert_eq!(
            outcome(&registry, &subscriber, &[b"UNSUBSCRIBE"]),
            Outcome::Confirmations(vec![
                Frame::Push(vec![bulk(b"unsubscribe"), bulk(b"a"), integer(2)]),
                Frame::Push(vec![bulk(b"unsubscribe"), bulk(b"b"), integer(1)]),
            ])
        );
        assert!(subscriber.is_subscribed(), "the pattern is left");
        assert_eq!(
            outcome(&registry, &subscriber, &[b"PUNSUBSCRIBE"]),
            Outcome::Confirmations(vec![Frame::Push(vec![
                bulk(b"punsubscribe"),
                bulk(b"p"),
                integer(0)
            ])])
        );
        assert!(!subscriber.is_subscribed());
        // Nothing left is answered with a nil name.
        assert_eq!(
            outcome(&registry, &subscriber, &[b"UNSUBSCRIBE"]),
            Outcome::Confirmations(vec![Frame::Push(vec![
                bulk(b"unsubscribe"),
                Frame::Null,
                integer(0)
            ])])
        );
        outcome(&registry, &subscriber, &[b"SUBSCRIBE", b"a", b"b"]);
        assert_eq!(
            outcome(&registry, &subscriber, &[b"UNSUBSCRIBE", b"nothere", b"a"]),
            Outcome::Confirmations(vec![
                Frame::Push(vec![bulk(b"unsubscribe"), bulk(b"nothere"), integer(2)]),
                Frame::Push(vec![bulk(b"unsubscribe"), bulk(b"a"), integer(1)]),
            ]),
            "a name it never had is confirmed at the count it had"
        );
        assert!(subscriber.is_subscribed(), "b is left");
        assert_eq!(
            outcome(&registry, &subscriber, &[b"UNSUBSCRIBE"]),
            Outcome::Confirmations(vec![Frame::Push(vec![
                bulk(b"unsubscribe"),
                bulk(b"b"),
                integer(0)
            ])])
        );
        assert!(!subscriber.is_subscribed());
        assert_eq!(
            registry.publish(
                &Bytes::from_static(b"a"),
                &Bytes::from_static(b"late"),
                false
            ),
            0,
            "a channel without a subscriber is forgotten"
        );
    }

    #[test]
    fn pubsub_reports_the_subscriptions_of_this_node() {
        let registry = PubSub::new();
        let one = Subscriber::new();
        let two = Subscriber::new();
        outcome(&registry, &one, &[b"SUBSCRIBE", b"news"]);
        outcome(&registry, &two, &[b"subscribe", b"news", b"quiet"]);
        outcome(&registry, &one, &[b"PSUBSCRIBE", b"n*"]);
        outcome(&registry, &one, &[b"SSUBSCRIBE", b"shard"]);
        assert_eq!(
            outcome(&registry, &one, &[b"PUBSUB", b"CHANNELS"]),
            Outcome::Reply(Frame::Array(vec![bulk(b"news"), bulk(b"quiet")])),
            "alphabetical"
        );
        assert_eq!(
            outcome(&registry, &one, &[b"PUBSUB", "CHANNELS".as_bytes(), b"q*"]),
            Outcome::Reply(Frame::Array(vec![bulk(b"quiet")]))
        );
        assert_eq!(
            outcome(
                &registry,
                &one,
                &[b"PUBSUB", b"NUMSUB", b"news", b"nothing"]
            ),
            Outcome::Reply(Frame::Array(vec![
                bulk(b"news"),
                integer(2),
                bulk(b"nothing"),
                integer(0)
            ]))
        );
        assert_eq!(
            outcome(&registry, &one, &[b"PUBSUB", b"NUMSUB"]),
            Outcome::Reply(Frame::Array(Vec::new()))
        );
        assert_eq!(
            outcome(&registry, &one, &[b"PUBSUB", b"NUMPAT"]),
            Outcome::Reply(integer(1))
        );
        assert_eq!(
            outcome(&registry, &one, &[b"PUBSUB", b"SHARDCHANNELS"]),
            Outcome::Reply(Frame::Array(vec![bulk(b"shard")]))
        );
        assert_eq!(
            outcome(&registry, &one, &[b"PUBSUB", b"SHARDNUMSUB", b"shard"]),
            Outcome::Reply(Frame::Array(vec![bulk(b"shard"), integer(1)]))
        );
        // A pattern does not match a shard channel.
        assert_eq!(
            registry.publish(
                &Bytes::from_static(b"shard"),
                &Bytes::from_static(b"m"),
                true
            ),
            1
        );
        assert_eq!(
            one.take_pending(),
            vec![Frame::Push(vec![
                bulk(b"smessage"),
                bulk(b"shard"),
                bulk(b"m")
            ])]
        );
        registry.remove(&one);
        // The other connection's subscriptions are still there.
        assert_eq!(
            registry.channels(None, false),
            vec![Bytes::from_static(b"news"), Bytes::from_static(b"quiet")]
        );
        assert_eq!(registry.numpat(), 0);
        assert_eq!(one.counts(), (0, 0, 0));
    }

    #[test]
    fn shapes_are_reported_the_way_redis_does() {
        let registry = PubSub::new();
        let subscriber = Subscriber::new();
        for parts in [
            vec![b"PUBLISH".as_slice()],
            vec![b"PUBLISH", b"a"],
            vec![b"PUBLISH", b"a", b"b", b"c"],
        ] {
            assert_eq!(
                outcome(&registry, &subscriber, &parts),
                Outcome::Reply(Frame::error(
                    "ERR wrong number of arguments for 'publish' command"
                ))
            );
        }
        assert_eq!(
            outcome(&registry, &subscriber, &[b"SUBSCRIBE"]),
            Outcome::Reply(Frame::error(
                "ERR wrong number of arguments for 'subscribe' command"
            ))
        );
        assert_eq!(
            outcome(&registry, &subscriber, &[b"psubscribe"]),
            Outcome::Reply(Frame::error(
                "ERR wrong number of arguments for 'psubscribe' command"
            ))
        );
        assert_eq!(
            outcome(&registry, &subscriber, &[b"SMESSAGE", b"a"]),
            Outcome::Reply(Frame::error(
                "ERR wrong number of arguments for 'smessage' command"
            ))
        );
        assert_eq!(
            outcome(&registry, &subscriber, &[b"PUBSUB"]),
            Outcome::Reply(Frame::error(
                "ERR wrong number of arguments for 'pubsub' command"
            ))
        );
        assert_eq!(
            outcome(&registry, &subscriber, &[b"PUBSUB", b"BOGUS"]),
            Outcome::Reply(Frame::error(
                "ERR unknown subcommand 'BOGUS'. Try PUBSUB HELP."
            ))
        );
        assert_eq!(
            outcome(&registry, &subscriber, &[b"PUBSUB", b"NUMPAT", b"x"]),
            Outcome::Reply(Frame::error(
                "ERR wrong number of arguments for 'pubsub|numpat' command"
            ))
        );
        assert_eq!(
            outcome(
                &registry,
                &subscriber,
                &[b"PUBSUB", b"CHANNELS", b"a", b"b"]
            ),
            Outcome::Reply(Frame::error(
                "ERR unknown subcommand or wrong number of arguments for 'CHANNELS'. Try PUBSUB HELP."
            ))
        );
        assert!(
            run(&registry, &subscriber, &command(&[b"GET", b"k"])).is_none(),
            "not pub/sub's business"
        );
    }

    #[test]
    fn a_lot_carries_what_is_queued_behind_its_first_message_in_order() {
        let (sender, mut receiver) = mpsc::unbounded_channel::<(Bytes, Bytes)>();
        let big = || Bytes::from_static(&[0_u8; 600 * 1024]);
        for (channel, message) in [
            (b"a".to_vec(), b"first".to_vec()),
            (b"a".to_vec(), big().to_vec()),
            (b"a".to_vec(), big().to_vec()),
            (b"a".to_vec(), b"last".to_vec()),
        ] {
            sender
                .send((Bytes::from(channel), Bytes::from(message)))
                .unwrap();
        }
        drop(sender);
        // A lot goes on past the size only as far as the message that took
        // it there: nothing is cut in half or left out of turn.
        let first = receiver.try_recv().unwrap();
        let (messages, bytes) = lot(&mut receiver, first);
        assert_eq!(messages.len(), 3);
        assert_eq!(bytes, 3 + 5 + 2 * 600 * 1024, "channels counted too");
        assert_eq!(messages[0].1, b"first".to_vec());
        let first = receiver.try_recv().unwrap();
        let (messages, _) = lot(&mut receiver, first);
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].1, b"last".to_vec());
        assert!(receiver.try_recv().is_err(), "nothing is left over");
    }

    #[test]
    fn what_is_queued_for_a_node_is_bounded() {
        let (sender, mut receiver) = mpsc::unbounded_channel::<(Bytes, Bytes)>();
        let hand_off = HandOff {
            sender,
            waiting: Arc::new(AtomicUsize::new(0)),
        };
        let channel = Bytes::from_static(b"news");
        let too_big = Bytes::from(vec![0_u8; PEER_LIMIT]);
        assert!(
            !hand_off.offer(&channel, &too_big),
            "a message past the limit is not kept for the node"
        );
        assert_eq!(hand_off.waiting.load(Ordering::Relaxed), 0);
        assert!(hand_off.offer(&channel, &Bytes::from_static(b"kept")));
        assert_eq!(hand_off.waiting.load(Ordering::Relaxed), 4 + 4);
        // A node that was found gone: what queued up behind the lot in hand
        // is dropped with it, and nothing is left counted.
        give_up(&hand_off.waiting, &mut receiver);
        assert_eq!(hand_off.waiting.load(Ordering::Relaxed), 0);
        drop(receiver);
        assert!(
            !hand_off.offer(&channel, &Bytes::from_static(b"gone")),
            "nothing is queued for a task that has ended"
        );
        assert_eq!(hand_off.waiting.load(Ordering::Relaxed), 0);
        assert!(hand_off.sender.is_closed());
    }

    #[tokio::test]
    async fn a_subscriber_is_woken_by_what_it_is_waiting_for() {
        let registry = PubSub::new();
        let subscriber = Subscriber::new();
        registry.subscribe(&subscriber, &[Bytes::from_static(b"news")], Kind::Channel);
        assert!(!subscriber.has_pending());
        let waiting = tokio::spawn({
            let subscriber = subscriber.clone();
            async move { subscriber.waiting().await }
        });
        while registry.channels(None, false).is_empty() {
            tokio::task::yield_now().await;
        }
        registry.publish(
            &Bytes::from_static(b"news"),
            &Bytes::from_static(b"here"),
            false,
        );
        tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
            .await
            .expect("the delivery wakes the connection")
            .expect("the waiting task should join");
        assert_eq!(subscriber.take_pending().len(), 1);
    }
}
