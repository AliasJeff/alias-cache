//! Lua scripting. A script runs on the leader, on a blocking thread,
//! against a view of the state: every command it calls sees the keys as
//! they are in the live state plus what the script did before it, and the
//! live state itself is not touched while it runs. What the script's
//! commands did then goes into the log as one transaction of concrete
//! operations, so replicas replay what the script saw and never the
//! script, and a command with a random answer comes out the same on every
//! node.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use mlua::{ChunkMode, HookTriggers, Lua, Value as LuaValue, Variadic, VmState};
use serde::{Deserialize, Serialize};

use crate::info::StatsContext;
use crate::protocol::{Frame, Request, Resp2MapEncoding, format_double, integer};
use crate::raft::{
    ClientRequestOutcome, RaftHandle, ScriptCommit, ScriptView, commit_view, current_time_millis,
    linearizable_barrier,
};
use crate::state_machine::{ClientRequestId, RequestKeys, command_arity, request_keys};

/// A script may not allocate more than this in the interpreter.
const MAX_MEMORY_KB: usize = 64 * 1024;
/// How long one script may run, in milliseconds.
const EXECUTION_TIMEOUT_MS: u64 = 5_000;
/// Instructions between interrupt checks.
const INSTRUCTION_CHECK_EVERY: u32 = 1_000;
/// Scripts remembered by name, as in Redis: when the cache is full it is
/// emptied rather than trimmed one script at a time.
const SCRIPT_CACHE_CAPACITY: usize = 500;
/// Compiled scripts kept on one interpreter.
const COMPILED_CACHE_CAPACITY: usize = 100;
/// Times a run is repeated when the keys it read changed under it.
const COMMIT_ATTEMPTS: usize = 8;
/// How deeply a script's reply may nest before it is turned down.
const MAX_REPLY_DEPTH: usize = 128;
const SCRIPT_TIMEOUT: &str = "ERR Script execution timed out";
const NOSCRIPT: &str = "NOSCRIPT No matching script. Please use EVAL.";
const KILLED: &str = "Script killed by user with SCRIPT KILL...";
/// What the interpreter is told when the host stops a script.
const INTERRUPTED: &str = "script interrupted by host";
const WRONG_ARGS: &str = "Wrong number of args calling Redis command From Lua script";

/// Globals a script does not get.
const SANDBOXED: &[&str] = &[
    "io",
    "os",
    "package",
    "require",
    "dofile",
    "loadfile",
    "load",
    "loadstring",
    "debug",
    "coroutine",
];

/// Commands the server answers by itself, which no script may call. A
/// script gets `This Redis command is not allowed from scripts` for them,
/// where a name nobody knows is `Unknown Redis command`.
const NOT_FROM_SCRIPTS: &[&[u8]] = &[
    b"EVAL",
    b"EVALSHA",
    b"SCRIPT",
    b"MULTI",
    b"EXEC",
    b"DISCARD",
    b"WATCH",
    b"UNWATCH",
    b"AUTH",
    b"HELLO",
    b"RESET",
    b"QUIT",
    b"CLIENT",
    b"CONFIG",
    b"SHUTDOWN",
    b"SAVE",
    b"BGSAVE",
    b"LASTSAVE",
    b"COMMAND",
    b"DEBUG",
    b"MONITOR",
    b"SYNC",
    b"PSYNC",
    b"REPLCONF",
    b"LATENCY",
    b"SLOWLOG",
    b"MEMORY",
    b"LOLWUT",
    b"WAIT",
    b"MIGRATE",
    b"DUMP",
    b"RESTORE",
    b"FAILOVER",
    b"READONLY",
    b"READWRITE",
    b"SWAPDB",
    b"SUBSCRIBE",
    b"UNSUBSCRIBE",
    b"PSUBSCRIBE",
    b"PUNSUBSCRIBE",
    b"PUBLISH",
    b"PUBSUB",
    b"SSUBSCRIBE",
    b"SUNSUBSCRIBE",
    b"SPUBLISH",
    b"BLPOP",
    b"BRPOP",
    b"BLMOVE",
    b"BLMPOP",
    b"BZPOPMIN",
    b"BZPOPMAX",
    b"XREADGROUP",
    b"XGROUP",
    b"XACK",
    b"XPENDING",
    b"XCLAIM",
    b"XAUTOCLAIM",
    b"XINFO",
    b"BITFIELD",
    b"BITFIELD_RO",
    b"OBJECT",
    b"FUNCTION",
    b"ACL",
];

/// One step of what a node asks the leader to run for a client: a command,
/// a script, or a SCRIPT subcommand on the leader's script cache.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ScriptStep {
    Command(Request),
    /// EVAL or EVALSHA. `source` is `None` when the node that got the
    /// command could not find the script behind `sha` in its own cache.
    Eval {
        sha: String,
        source: Option<Bytes>,
        keys: Vec<Bytes>,
        args: Vec<Bytes>,
    },
    /// A SCRIPT command: everything after the name.
    Cache(Vec<Bytes>),
    /// A step that could not even be read: this is its reply, and nothing runs.
    Failed(Frame),
}

/// What to run, and what to answer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScriptPlan {
    pub request_id: ClientRequestId,
    pub steps: Vec<ScriptStep>,
    /// An EXEC answers one array, a lone script answers what it returned.
    pub multi: bool,
    /// The RESP version of the client the reply goes to.
    pub proto: u8,
    /// What the client WATCHed, seen where the client is connected.
    pub watch_expectations: Vec<(Bytes, Option<u64>)>,
}

impl ScriptPlan {
    fn script_count(&self) -> usize {
        self.steps
            .iter()
            .filter(|step| matches!(step, ScriptStep::Eval { .. }))
            .count()
    }
}

/// How long a follower waits for the leader to answer a script: every
/// script its whole budget, on top of the round trip.
pub fn script_rpc_timeout(plan: &ScriptPlan) -> Duration {
    Duration::from_millis(EXECUTION_TIMEOUT_MS)
        .saturating_mul(plan.script_count().clamp(1, 32) as u32)
        .saturating_add(Duration::from_secs(2))
}

/// What became of a plan.
#[derive(Debug, PartialEq)]
pub enum ScriptOutcome {
    Applied(Frame),
    Redirect(String),
}

/// EVAL and EVALSHA read their arguments the same way.
pub fn parse_eval(arguments: &[Bytes]) -> Result<(Bytes, Vec<Bytes>, Vec<Bytes>), Frame> {
    let name = arguments.first().map_or("eval", |name| {
        if name.eq_ignore_ascii_case(b"EVALSHA") {
            "evalsha"
        } else {
            "eval"
        }
    });
    if arguments.len() < 3 {
        return Err(Frame::error(format!(
            "ERR wrong number of arguments for '{name}' command"
        )));
    }
    let key_count = integer(&arguments[2])
        .ok_or_else(|| Frame::error("ERR value is not an integer or out of range"))?;
    if key_count < 0 {
        return Err(Frame::error("ERR Number of keys can't be negative"));
    }
    let (key_count, rest) = (key_count as usize, arguments.len() - 3);
    if key_count > rest {
        return Err(Frame::error(
            "ERR Number of keys can't be greater than number of args",
        ));
    }
    Ok((
        arguments[1].clone(),
        arguments[3..3 + key_count].to_vec(),
        arguments[3 + key_count..].to_vec(),
    ))
}

/// The name a script goes by: the SHA1 of its source, in hex.
pub fn script_name(source: &[u8]) -> String {
    sha1_hex(source)
}

/// The source behind a script's name, if this node remembers it.
pub fn cached_script(sha: &str) -> Option<Bytes> {
    cached(sha.as_bytes()).map(|source| Bytes::copy_from_slice(&source))
}

/// One EVAL or EVALSHA as the leader is asked to run it.
pub fn eval_step(arguments: &[Bytes]) -> Result<(String, ScriptStep), Frame> {
    if arguments[0].eq_ignore_ascii_case(b"EVALSHA") {
        if arguments.len() < 3 {
            return Err(Frame::error(
                "ERR wrong number of arguments for 'evalsha' command",
            ));
        }
        let sha = String::from_utf8_lossy(&arguments[1]).into_owned();
        // Redis looks a script up by name before it reads another argument,
        // and a name this node does not know is NOSCRIPT whatever follows.
        let Some(source) = cached_script(&sha) else {
            return Ok((
                sha,
                ScriptStep::Failed(Frame::error(
                    "NOSCRIPT No matching script. Please use EVAL.",
                )),
            ));
        };
        let (_, keys, args) = parse_eval(arguments)?;
        return Ok((
            sha.clone(),
            ScriptStep::Eval {
                sha,
                // The source travels with the name, so a follower can hand
                // the leader what its own client loaded.
                source: Some(source),
                keys,
                args,
            },
        ));
    }
    let (source, keys, args) = parse_eval(arguments)?;
    let sha = script_name(&source);
    Ok((
        sha.clone(),
        ScriptStep::Eval {
            sha,
            source: Some(source),
            keys,
            args,
        },
    ))
}

fn cache() -> &'static Mutex<HashMap<String, Arc<[u8]>>> {
    static CACHE: OnceLock<Mutex<HashMap<String, Arc<[u8]>>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn cached(sha: &[u8]) -> Option<Arc<[u8]>> {
    cache()
        .lock()
        .unwrap()
        .get(std::str::from_utf8(sha).ok()?)
        .cloned()
}

/// Remember a script under its name, the way EVAL and SCRIPT LOAD do.
fn remember(sha: &str, source: &[u8]) {
    let mut cache = cache().lock().unwrap();
    if cache.contains_key(sha) {
        return;
    }
    if cache.len() >= SCRIPT_CACHE_CAPACITY {
        cache.clear();
    }
    cache.insert(sha.to_string(), Arc::from(source));
}

/// A script running right now, on some interpreter.
struct Running {
    interrupt: Arc<AtomicBool>,
    wrote: Arc<AtomicBool>,
}

fn running_list() -> &'static Mutex<Vec<Arc<Running>>> {
    static RUNNING: OnceLock<Mutex<Vec<Arc<Running>>>> = OnceLock::new();
    RUNNING.get_or_init(|| Mutex::new(Vec::new()))
}

/// On the list for exactly as long as the script runs.
struct Leave(Arc<Running>);

impl Leave {
    fn enter(running: Arc<Running>) -> Self {
        running_list().lock().unwrap().push(Arc::clone(&running));
        Self(running)
    }
}

impl Drop for Leave {
    fn drop(&mut self) {
        running_list()
            .lock()
            .unwrap()
            .retain(|other| !Arc::ptr_eq(other, &self.0));
    }
}

fn kill_running(mine: Option<&Arc<Running>>) -> Frame {
    let running = running_list().lock().unwrap();
    // The oldest first: it is the one that has held the server longest.
    // The run asking is left out: SCRIPT KILL inside a MULTI is one of its
    // own steps.
    let oldest = running
        .iter()
        .find(|other| !mine.is_some_and(|mine| Arc::ptr_eq(mine, other)));
    match oldest {
        None => Frame::error("NOTBUSY No scripts in execution right now."),
        Some(script) if script.wrote.load(Ordering::SeqCst) => Frame::error(
            "NOTBUSY Sorry, the script already executed write commands against the dataset. \
             You can either wait the script termination or kill the server in a hard way \
             using the SHUTDOWN NOSAVE command.",
        ),
        Some(script) => {
            script.interrupt.store(true, Ordering::SeqCst);
            Frame::simple_string("OK")
        }
    }
}

/// Run a plan on this node, or name the node that can.
pub async fn run(
    raft: &RaftHandle,
    stats: Option<&StatsContext>,
    plan: ScriptPlan,
) -> Result<ScriptOutcome, String> {
    let info = frozen_info(raft, stats, &plan.steps).await;
    let budget = Duration::from_millis(EXECUTION_TIMEOUT_MS)
        .saturating_mul(plan.script_count().max(1) as u32)
        .min(Duration::from_secs(60));
    for _ in 0..COMMIT_ATTEMPTS {
        if let Err(ClientRequestOutcome::Redirect(address)) = linearizable_barrier(raft).await? {
            return Ok(ScriptOutcome::Redirect(address));
        }
        let write_time = current_time_millis();
        let view = ScriptView::open(raft, write_time).await?;
        let job = ScriptJob {
            view,
            proto: plan.proto,
            now: write_time,
            info: info.clone(),
            resp: Cell::new(2),
            wrote: Arc::default(),
            mine: None,
        };
        let (mut job, outcome) = run_on_thread(job, plan.steps.clone(), budget).await?;
        // What ran before a script failed is kept, as in Redis: a script
        // is not rolled back, only what never ran is left out.
        if !job.view.operations().is_empty() {
            match commit_view(raft, &mut job.view, plan.watch_expectations.clone()).await? {
                ScriptCommit::Applied => {}
                ScriptCommit::Aborted => {
                    if !plan.watch_expectations.is_empty() {
                        return Ok(ScriptOutcome::Applied(Frame::NullArray));
                    }
                    continue;
                }
                ScriptCommit::NotLeader => continue,
            }
        }
        return Ok(ScriptOutcome::Applied(match outcome {
            Ok(mut replies) => {
                if plan.multi {
                    Frame::Array(replies)
                } else {
                    replies.pop().unwrap_or(Frame::Null)
                }
            }
            Err((failure, sha)) => failure.frame(&sha),
        }));
    }
    Err("ERR script could not commit: a key it read kept changing".to_string())
}

/// The INFO text a script is told, taken once before anything runs: the
/// clock in it is the script's own.
async fn frozen_info(
    raft: &RaftHandle,
    stats: Option<&StatsContext>,
    steps: &[ScriptStep],
) -> Option<Bytes> {
    let wants_info = steps.iter().any(|step| match step {
        ScriptStep::Eval { source, .. } => source.as_ref().is_some_and(|source| {
            source
                .windows(4)
                .any(|window| window.eq_ignore_ascii_case(b"INFO"))
        }),
        ScriptStep::Command(request) => request.command_name().eq_ignore_ascii_case(b"INFO"),
        ScriptStep::Cache(_) | ScriptStep::Failed(_) => false,
    });
    if !wants_info {
        return None;
    }
    let stats = stats?;
    let frame = crate::info::execute(
        raft,
        stats,
        &Request::Command(vec![Bytes::from_static(b"INFO")]),
    )
    .await?;
    match frame {
        Frame::BulkString(data) | Frame::VerbatimString { data, .. } => Some(data),
        _ => None,
    }
}

async fn run_on_thread(
    mut job: ScriptJob,
    steps: Vec<ScriptStep>,
    budget: Duration,
) -> Result<(ScriptJob, Result<Vec<Frame>, (ScriptFailure, String)>), String> {
    let cancelled = Arc::new(AtomicBool::new(false));
    let registered: Arc<Mutex<Option<Arc<Running>>>> = Arc::new(Mutex::new(None));
    let task_cancelled = Arc::clone(&cancelled);
    let task_registered = Arc::clone(&registered);
    let task = tokio::task::spawn_blocking(move || {
        THREAD_ENGINE.with(|engine| {
            let engine = engine.as_ref().map_err(|error| error.clone())?;
            let running = Arc::new(Running {
                interrupt: engine.interrupt_handle(),
                wrote: Arc::clone(&job.wrote),
            });
            *task_registered.lock().unwrap() = Some(Arc::clone(&running));
            // A script whose caller already gave up never starts.
            if task_cancelled.load(Ordering::SeqCst) {
                return Err(SCRIPT_TIMEOUT.to_string());
            }
            // The interpreter is made ready before the script is on the
            // list: a SCRIPT KILL that lands in between must not be cleared.
            engine.reset();
            job.mine = Some(Arc::clone(&running));
            let _leave = Leave::enter(running);
            let outcome = engine.run(&mut job, &steps);
            Ok((job, outcome))
        })
    });
    match tokio::time::timeout(budget, task).await {
        Err(_elapsed) => {
            cancelled.store(true, Ordering::SeqCst);
            if let Some(running) = registered.lock().unwrap().as_ref() {
                running.interrupt.store(true, Ordering::SeqCst);
            }
            Err(SCRIPT_TIMEOUT.to_string())
        }
        Ok(joined) => joined.map_err(|error| format!("ERR script task failed: {error}"))?,
    }
}

/// A SCRIPT command answered by this node's own cache.
pub async fn script_command(arguments: Vec<Bytes>) -> Frame {
    let outcome = tokio::task::spawn_blocking(move || {
        THREAD_ENGINE.with(|engine| match engine.as_ref() {
            Ok(engine) => Ok(engine.script_command(&arguments, None)),
            Err(error) => Err(error.clone()),
        })
    })
    .await;
    match outcome {
        Ok(Ok(frame)) => frame,
        Ok(Err(error)) => Frame::error(error),
        Err(error) => Frame::error(format!("ERR script task failed: {error}")),
    }
}

/// What one run of the interpreter works on.
struct ScriptJob {
    view: ScriptView,
    proto: u8,
    /// The clock every command runs under, taken before anything started.
    now: u64,
    info: Option<Bytes>,
    /// The RESP version `redis.call` answers the script in.
    resp: Cell<u8>,
    wrote: Arc<AtomicBool>,
    /// This run's own entry among the running scripts.
    mine: Option<Arc<Running>>,
}

/// Why a script stopped without returning.
enum ScriptFailure {
    /// The source would not load.
    Compile(String),
    /// Where it stopped in its source, and what the interpreter said.
    Runtime { line: usize, message: String },
    /// Stopped from outside, at this line.
    Killed { line: usize },
}

impl ScriptFailure {
    fn frame(&self, sha: &str) -> Frame {
        match self {
            Self::Compile(message) => Frame::error(format!(
                "ERR Error compiling script (new function): {message}"
            )),
            Self::Runtime { line, message } => Frame::error(format!(
                "ERR Error running script (call to f_{sha}): @user_script:{line}: {message}"
            )),
            Self::Killed { line } => Frame::error(format!(
                "ERR Error running script (call to f_{sha}): @user_script:{line}: {KILLED}"
            )),
        }
    }

    /// A stopped interpreter cannot go on to the next step of a MULTI.
    fn stops_the_run(&self) -> bool {
        matches!(self, Self::Killed { .. })
    }
}

struct ScriptEngine {
    lua: Lua,
    interrupt: Arc<AtomicBool>,
    /// Where a stopped script was in its source.
    stopped_line: Arc<Mutex<Option<usize>>>,
    /// Compiled scripts by name: one that runs often is not parsed each time.
    compiled: RefCell<HashMap<String, mlua::Function>>,
    /// The tables every script shares, each with what it held before any
    /// script ran. The globals come first.
    shared: Vec<(mlua::Table, Vec<(LuaValue, LuaValue)>)>,
}

thread_local! {
    /// One interpreter per blocking thread: a fresh VM costs milliseconds,
    /// so EVAL reuses the one living on the thread tokio hands it.
    static THREAD_ENGINE: Result<ScriptEngine, String> =
        ScriptEngine::new().map_err(|error| error.to_string());
}

/// `xpcall` the way this host runs it: the body goes through `pcall`, and
/// the handler is an ordinary call made once the body has failed.
///
/// Lua 5.1's own hands an error raised inside the handler back to the same
/// handler, and does it with the instruction hook switched off. A loop in a
/// handler could then be stopped by neither the time limit nor SCRIPT KILL.
/// What it answers is what Lua's answers.
fn guarded_xpcall(
    lua: &Lua,
    pcall: &mlua::Function,
    interrupted: &AtomicBool,
    args: Variadic<LuaValue>,
) -> mlua::Result<Variadic<LuaValue>> {
    let mut args = args.into_iter();
    let mut next = |argument: usize| match args.next() {
        Some(argument_value) => Ok(argument_value),
        None => Err(mlua::Error::external(format!(
            "user_script:{}: bad argument #{argument} to 'xpcall' (value expected)",
            caller_line(lua)
        ))),
    };
    let function = next(1)?;
    let handler = next(2)?;
    // Lua 5.1 hands the body nothing of what follows the handler.
    let mut outcome: Vec<LuaValue> = pcall
        .call::<Variadic<LuaValue>>(function)?
        .into_iter()
        .collect();
    if outcome.first() == Some(&LuaValue::Boolean(false)) {
        // Stopped in the body. That is not the handler's to hear about.
        if interrupted.load(Ordering::SeqCst) {
            return Err(mlua::Error::external(INTERRUPTED));
        }
        let message = outcome.get(1).cloned().unwrap_or(LuaValue::Nil);
        let handled = match lua.unpack::<mlua::Function>(handler) {
            Ok(handler) => match handler.call::<LuaValue>(message) {
                Ok(handled) => handled,
                // A handler that failed on its own is what Lua calls an
                // error in error handling. One that was stopped was not.
                Err(_) if interrupted.load(Ordering::SeqCst) => {
                    return Err(mlua::Error::external(INTERRUPTED));
                }
                Err(_) => LuaValue::String(lua.create_string("error in error handling")?),
            },
            Err(_) => LuaValue::String(lua.create_string("error in error handling")?),
        };
        outcome.truncate(1);
        outcome.push(handled);
    }
    Ok(Variadic::from(outcome))
}

impl ScriptEngine {
    fn new() -> mlua::Result<Self> {
        let lua = Lua::new();
        lua.set_memory_limit(MAX_MEMORY_KB * 1024)?;
        // Sandbox: no I/O, no module loading, and nothing that runs without
        // the instruction hook. `debug` could take the hook off outright, and
        // a coroutine never inherits it: a loop inside one kept a core for
        // the life of the process, past the timeout and past SCRIPT KILL.
        let globals = lua.globals();
        for name in SANDBOXED {
            globals.raw_set(*name, LuaValue::Nil)?;
        }
        let interrupt = Arc::new(AtomicBool::new(false));
        let stopped_line = Arc::new(Mutex::new(None));
        let (flag, stopped) = (Arc::clone(&interrupt), Arc::clone(&stopped_line));
        lua.set_hook(
            HookTriggers::new().every_nth_instruction(INSTRUCTION_CHECK_EVERY),
            move |_lua, debug| {
                if flag.load(Ordering::SeqCst) {
                    *stopped.lock().unwrap() = debug.current_line();
                    return Err(mlua::Error::external(INTERRUPTED));
                }
                Ok(VmState::Continue)
            },
        )?;
        // In the globals themselves, so that a script which reaches them
        // past its own copy gets this one as well.
        let pcall: mlua::Function = globals.raw_get("pcall")?;
        let watched = Arc::clone(&interrupt);
        let xpcall = lua.create_function(move |lua, args: Variadic<LuaValue>| {
            guarded_xpcall(lua, &pcall, &watched, args)
        })?;
        globals.raw_set("xpcall", xpcall)?;
        let mut shared = Vec::with_capacity(5);
        for table in [
            globals.clone(),
            globals.raw_get::<mlua::Table>("string")?,
            globals.raw_get::<mlua::Table>("table")?,
            globals.raw_get::<mlua::Table>("math")?,
            lua.load("return getmetatable('')").eval::<mlua::Table>()?,
        ] {
            let mut pristine = Vec::new();
            table.for_each::<LuaValue, LuaValue>(|key, value| {
                pristine.push((key, value));
                Ok(())
            })?;
            shared.push((table, pristine));
        }
        Ok(Self {
            lua,
            interrupt,
            stopped_line,
            compiled: RefCell::new(HashMap::new()),
            shared,
        })
    }

    /// Put back what every script shares once one of them is done. A script
    /// writes the libraries through its own copy of the globals, and the
    /// globals themselves through `getfenv(0)`, and `setfenv(0, ...)` swaps
    /// the whole table for one of its own: none of it is the next script's.
    fn tidy(&self) -> mlua::Result<()> {
        for (live, pristine) in &self.shared {
            let mut stray = Vec::new();
            for pair in live.pairs::<LuaValue, LuaValue>() {
                let (key, _) = pair?;
                if !pristine.iter().any(|(kept, _)| kept == &key) {
                    stray.push(key);
                }
            }
            for key in stray {
                live.raw_set(key, LuaValue::Nil)?;
            }
            for (key, value) in pristine {
                live.raw_set(key.clone(), value.clone())?;
            }
        }
        let (globals, _) = &self.shared[0];
        self.lua.set_globals(globals.clone())
    }

    fn interrupt_handle(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.interrupt)
    }

    /// Clear whatever stopped the last script on this interpreter.
    fn reset(&self) {
        self.interrupt.store(false, Ordering::SeqCst);
        *self.stopped_line.lock().unwrap() = None;
    }

    /// Run the steps in order, each on what the ones before it did.
    fn run(
        &self,
        job: &mut ScriptJob,
        steps: &[ScriptStep],
    ) -> Result<Vec<Frame>, (ScriptFailure, String)> {
        let mut replies = Vec::with_capacity(steps.len());
        for step in steps {
            match step {
                ScriptStep::Command(request) => {
                    replies.push(match run_on_view(&mut job.view, request) {
                        Ok(frame) => frame,
                        Err(error) => error,
                    });
                }
                ScriptStep::Eval {
                    sha,
                    source,
                    keys,
                    args,
                } => match self.script(job, sha, source, keys, args) {
                    Ok(frame) => replies.push(frame),
                    Err(failure) if failure.stops_the_run() => return Err((failure, sha.clone())),
                    // A script that fails answers with its error in its
                    // place, and what comes after it in the MULTI runs.
                    Err(failure) => replies.push(failure.frame(sha)),
                },
                ScriptStep::Cache(arguments) => {
                    replies.push(self.script_command(arguments, job.mine.as_ref()))
                }
                ScriptStep::Failed(frame) => replies.push(frame.clone()),
            }
        }
        Ok(replies)
    }

    fn script(
        &self,
        job: &mut ScriptJob,
        sha: &str,
        source: &Option<Bytes>,
        keys: &[Bytes],
        args: &[Bytes],
    ) -> Result<Frame, ScriptFailure> {
        // EVALSHA as a follower forwarded it may come as a name alone: the
        // source is looked up here, where the script has to run.
        let found = match source {
            Some(_) => None,
            None => match cached(sha.as_bytes()) {
                Some(found) => Some(found),
                None => return Ok(Frame::error(NOSCRIPT)),
            },
        };
        let source = source.as_deref().or(found.as_deref()).unwrap_or_default();
        let function = self.compile(source).map_err(ScriptFailure::Compile)?;
        remember(sha, source);

        // Shared by the functions the script can call, and outliving them:
        // the scope only lets them borrow what was here before it opened.
        let job = RefCell::new(&mut *job);
        let outcome = self.lua.scope(|scope| {
            let lua = &self.lua;
            // A fresh set of globals for every run: what one script leaves
            // behind, the next one never sees. Reading one that is not there
            // and writing any of them are errors, as in Redis.
            let globals = lua.globals();
            let env = lua.create_table()?;
            for pair in globals.pairs::<LuaValue, LuaValue>() {
                let (key, value) = pair?;
                env.raw_set(key, value)?;
            }
            let metatable = lua.create_table()?;
            metatable.raw_set(
                "__index",
                scope.create_function_mut(|lua, (_table, name): (LuaValue, LuaValue)| -> mlua::Result<LuaValue> {
                    Err(mlua::Error::external(format!(
                        "user_script:{}: Script attempted to access nonexistent global variable '{}'",
                        caller_line(lua),
                        lua_name(&name)
                    )))
                })?,
            )?;
            metatable.raw_set(
                "__newindex",
                scope.create_function_mut(|lua, (_table, _name, _value): (LuaValue, LuaValue, LuaValue)| -> mlua::Result<()> {
                    Err(mlua::Error::external(format!(
                        "user_script:{}: Attempt to modify a readonly table",
                        caller_line(lua)
                    )))
                })?,
            )?;
            // `getmetatable` hands this back instead of the table, and
            // `setmetatable` refuses to take it off.
            metatable.raw_set("__metatable", "The metatable of the globals is protected")?;
            env.set_metatable(Some(metatable))?;
            env.raw_set("_G", env.clone())?;

            let keys_table = lua.create_table_with_capacity(keys.len(), 0)?;
            for (index, key) in keys.iter().enumerate() {
                keys_table.raw_seti(index + 1, lua.create_string(key.as_ref())?)?;
            }
            env.raw_set("KEYS", keys_table)?;
            let argv_table = lua.create_table_with_capacity(args.len(), 0)?;
            for (index, argument) in args.iter().enumerate() {
                argv_table.raw_seti(index + 1, lua.create_string(argument.as_ref())?)?;
            }
            env.raw_set("ARGV", argv_table)?;

            let redis = lua.create_table()?;
            redis.raw_set(
                "call",
                scope.create_function_mut(|lua, args: Variadic<LuaValue>| {
                    call(lua, &job, args, true)
                })?,
            )?;
            redis.raw_set(
                "pcall",
                scope.create_function_mut(|lua, args: Variadic<LuaValue>| {
                    call(lua, &job, args, false)
                })?,
            )?;
            redis.raw_set(
                "setresp",
                scope.create_function_mut(|_lua, args: Variadic<LuaValue>| {
                    let args = args.to_vec();
                    let version = match args.as_slice() {
                        [] => {
                            return Err(mlua::Error::external(
                                "redis.setresp() requires one argument.",
                            ));
                        }
                        [version] => match version {
                            LuaValue::Integer(2) => Some(2),
                            LuaValue::Integer(3) => Some(3),
                            LuaValue::Number(version) if *version == 2.0 => Some(2),
                            LuaValue::Number(version) if *version == 3.0 => Some(3),
                            _ => None,
                        },
                        _ => None,
                    };
                    match version {
                        Some(version) => {
                            job.borrow_mut().resp.set(version);
                            Ok(LuaValue::Nil)
                        }
                        None => Err(mlua::Error::external("RESP version must be 2 or 3.")),
                    }
                })?,
            )?;
            redis.raw_set(
                "error_reply",
                scope.create_function(|lua, args: Variadic<LuaValue>| {
                    let args = args.to_vec();
                    let [LuaValue::String(message)] = args.as_slice() else {
                        return failed(lua, b"wrong number or type of arguments", false, true);
                    };
                    tagged(
                        lua,
                        "err",
                        LuaValue::String(lua.create_string(coded(&message.as_bytes()))?),
                    )
                })?,
            )?;
            redis.raw_set(
                "status_reply",
                scope.create_function(|lua, args: Variadic<LuaValue>| {
                    let args = args.to_vec();
                    let [LuaValue::String(message)] = args.as_slice() else {
                        return failed(lua, b"wrong number or type of arguments", false, true);
                    };
                    tagged(lua, "ok", LuaValue::String(message.clone()))
                })?,
            )?;
            redis.raw_set(
                "sha1hex",
                scope.create_function(|lua, args: Variadic<LuaValue>| {
                    let args = args.to_vec();
                    let [value] = args.as_slice() else {
                        return Err(mlua::Error::external("wrong number of arguments"));
                    };
                    let text = lua
                        .coerce_string(value.clone())
                        .unwrap_or_default()
                        .map(|text| text.as_bytes().to_vec())
                        .unwrap_or_default();
                    Ok(LuaValue::String(lua.create_string(sha1_hex(&text))?))
                })?,
            )?;
            redis.raw_set(
                "log",
                scope.create_function(|lua, args: Variadic<LuaValue>| {
                    let args = args.to_vec();
                    if args.len() < 2 {
                        return Err(mlua::Error::external(
                            "redis.log() requires two arguments or more.",
                        ));
                    }
                    let level = args.first().expect("checked above");
                    let level = match level {
                        LuaValue::Integer(level) => *level,
                        LuaValue::Number(level) => *level as i64,
                        _ => {
                            return Err(mlua::Error::external(
                                "First argument must be a number (log level).",
                            ));
                        }
                    };
                    if !(0..=3).contains(&level) {
                        return Err(mlua::Error::external("Invalid debug level."));
                    }
                    let mut parts = Vec::new();
                    for value in &args[1..] {
                        if let Some(text) = lua.coerce_string(value.clone()).unwrap_or_default() {
                            parts.push(String::from_utf8_lossy(&text.as_bytes()).into_owned());
                        }
                    }
                    let line = parts.join(" ");
                    match level {
                        0 | 1 => tracing::debug!("{line}"),
                        2 => tracing::info!("{line}"),
                        _ => tracing::warn!("{line}"),
                    }
                    Ok(LuaValue::Nil)
                })?,
            )?;
            redis.raw_set(
                "replicate_commands",
                scope.create_function(|_lua, (): ()| Ok(LuaValue::Integer(1)))?,
            )?;
            redis.raw_set("breakpoint", scope.create_function(|_lua, (): ()| Ok(LuaValue::Nil))?)?;
            redis.raw_set("debug", scope.create_function(|_lua, (): ()| Ok(LuaValue::Nil))?)?;
            for (name, level) in [("LOG_DEBUG", 0), ("LOG_VERBOSE", 1), ("LOG_NOTICE", 2), ("LOG_WARNING", 3)] {
                redis.raw_set(name, level)?;
            }
            redis.raw_set("REDIS_VERSION", env!("CARGO_PKG_VERSION"))?;
            env.raw_set("redis", redis)?;

            function.set_environment(env)?;
            function.call::<LuaValue>(())
        });
        // Returned or stopped, the shared tables are as they were before
        // this script ran.
        self.tidy().map_err(|error| self.failure(error))?;
        let value = match outcome {
            Ok(value) => value,
            Err(error) => return Err(self.failure(error)),
        };
        lua_to_frame(value, job.borrow().proto, 0)
            .map_err(|message| ScriptFailure::Runtime { line: 1, message })
    }

    /// What the interpreter said, the way a client reads it.
    fn failure(&self, error: mlua::Error) -> ScriptFailure {
        // Stopped from outside, by the time limit or by SCRIPT KILL. The
        // stop may come back wrapped in a function of the host's, its
        // `xpcall` for one: it is a stop all the same.
        if let (Some(line), true) = (
            *self.stopped_line.lock().unwrap(),
            external_text(&error).is_some_and(|text| text.contains(INTERRUPTED)),
        ) {
            return ScriptFailure::Killed { line };
        }
        match error {
            mlua::Error::SyntaxError { message, .. } => ScriptFailure::Compile(message),
            mlua::Error::CallbackError { traceback, cause } => ScriptFailure::Runtime {
                line: script_line(&traceback).unwrap_or(1),
                message: external_text(&cause).unwrap_or_else(|| cause.to_string()),
            },
            mlua::Error::RuntimeError(message) => ScriptFailure::Runtime {
                line: script_line(&message).unwrap_or(1),
                message: first_line(&message),
            },
            error => match *self.stopped_line.lock().unwrap() {
                Some(line) => ScriptFailure::Killed { line },
                None => ScriptFailure::Runtime {
                    line: 1,
                    message: error.to_string(),
                },
            },
        }
    }

    /// A compiled function for the source, by the script's name.
    fn compile(&self, source: &[u8]) -> Result<mlua::Function, String> {
        let sha = sha1_hex(source);
        if let Some(function) = self.compiled.borrow().get(&sha) {
            return Ok(function.clone());
        }
        let function = self
            .lua
            .load(source)
            .set_name("=user_script")
            .set_mode(ChunkMode::Text)
            .into_function()
            .map_err(|error| match error {
                mlua::Error::SyntaxError { message, .. } => message,
                other => other.to_string(),
            })?;
        let mut compiled = self.compiled.borrow_mut();
        if compiled.len() >= COMPILED_CACHE_CAPACITY {
            compiled.clear();
        }
        compiled.insert(sha, function.clone());
        Ok(function)
    }

    /// A SCRIPT command. `arguments` is everything after the name.
    fn script_command(&self, arguments: &[Bytes], mine: Option<&Arc<Running>>) -> Frame {
        let Some(subcommand) = arguments.first() else {
            return Frame::error("ERR wrong number of arguments for 'script' command");
        };
        let arity = |name: &str| {
            Frame::error(format!(
                "ERR wrong number of arguments for 'script|{name}' command"
            ))
        };
        let text = std::str::from_utf8(subcommand).unwrap_or_default();
        let as_typed = String::from_utf8_lossy(subcommand).into_owned();
        match text.to_ascii_uppercase().as_str() {
            "LOAD" => {
                if arguments.len() != 2 {
                    return arity("load");
                }
                match self.compile(&arguments[1]) {
                    Err(message) => Frame::error(format!(
                        "ERR Error compiling script (new function): {message}"
                    )),
                    Ok(_) => {
                        let sha = sha1_hex(&arguments[1]);
                        remember(&sha, &arguments[1]);
                        Frame::bulk_string(sha)
                    }
                }
            }
            "EXISTS" => {
                if arguments.len() < 2 {
                    return arity("exists");
                }
                Frame::Array(
                    arguments[1..]
                        .iter()
                        .map(|sha| Frame::Integer(i64::from(cached(sha).is_some())))
                        .collect(),
                )
            }
            "FLUSH" => {
                if arguments.len() > 2 {
                    return arity("flush");
                }
                if arguments.len() == 2
                    && !arguments[1].eq_ignore_ascii_case(b"ASYNC")
                    && !arguments[1].eq_ignore_ascii_case(b"SYNC")
                {
                    return Frame::error("ERR SCRIPT FLUSH only support SYNC|ASYNC option");
                }
                cache().lock().unwrap().clear();
                Frame::simple_string("OK")
            }
            "KILL" => {
                if arguments.len() != 1 {
                    return arity("kill");
                }
                kill_running(mine)
            }
            "DEBUG" => {
                if arguments.len() != 2 {
                    return arity("debug");
                }
                if ["YES", "SYNC", "NO"]
                    .iter()
                    .any(|mode| arguments[1].eq_ignore_ascii_case(mode.as_bytes()))
                {
                    Frame::simple_string("OK")
                } else {
                    Frame::error("ERR Use SCRIPT DEBUG YES/SYNC/NO")
                }
            }
            _ => Frame::error(format!(
                "ERR Unknown subcommand or wrong number of arguments for '{as_typed}'. \
                 Try SCRIPT HELP."
            )),
        }
    }
}

/// The line of the script that called into the host.
fn caller_line(lua: &Lua) -> usize {
    lua.inspect_stack(1, |frame| frame.current_line())
        .flatten()
        .unwrap_or(1)
}

fn lua_name(name: &LuaValue) -> String {
    match name {
        LuaValue::String(name) => String::from_utf8_lossy(&name.as_bytes()).into_owned(),
        other => format!("{other:?}"),
    }
}

/// `redis.call` and `redis.pcall`: the same command, told apart by what
/// happens when it fails.
fn call(
    lua: &Lua,
    job: &RefCell<&mut ScriptJob>,
    args: Variadic<LuaValue>,
    raise: bool,
) -> mlua::Result<LuaValue> {
    let outcome = {
        let mut job = job.borrow_mut();
        run_command(&mut job, &args).map(|frame| (frame, job.resp.get()))
    };
    match outcome {
        // What the command itself said goes to the script as it was: the
        // position is only added to what went wrong around the command.
        Ok((Frame::Error(message), _)) | Ok((Frame::BulkError(message), _)) => {
            failed(lua, &message, raise, false)
        }
        Ok((frame, resp)) => frame_to_lua(lua, &frame, resp),
        Err(message) => failed(lua, message.as_bytes(), raise, true),
    }
}

/// A command a script called, run on the view. `Err` is what the script
/// is told went wrong, before any position is added to it.
fn run_command(job: &mut ScriptJob, args: &[LuaValue]) -> Result<Frame, String> {
    let Some(first) = args.first() else {
        return Err("Please specify at least one argument for redis.call()".to_string());
    };
    let _ = first;
    let mut command = Vec::with_capacity(args.len());
    for value in args {
        command.push(
            argument(value).ok_or("Lua redis() command arguments must be strings or integers")?,
        );
    }
    let name = command[0].clone();
    // The node answers these by itself, so none of them can be in the log.
    if name.eq_ignore_ascii_case(b"TIME") {
        if command.len() != 1 {
            return Err(WRONG_ARGS.to_string());
        }
        // The clock the whole run goes by, not the wall: a script that
        // asks twice is told the same thing.
        let seconds = job.now / 1_000;
        let microseconds = (job.now % 1_000) * 1_000;
        return Ok(Frame::Array(vec![
            Frame::bulk_string(seconds.to_string()),
            Frame::bulk_string(microseconds.to_string()),
        ]));
    }
    if name.eq_ignore_ascii_case(b"SELECT") {
        // One database: whatever was asked for, the answer is that it happened.
        return if command.len() == 2 {
            Ok(Frame::simple_string("OK"))
        } else {
            Err(WRONG_ARGS.to_string())
        };
    }
    if name.eq_ignore_ascii_case(b"INFO") {
        let Some(info) = &job.info else {
            return Err("This Redis command is not allowed from scripts".to_string());
        };
        return if command.len() > 2 {
            Ok(Frame::error("ERR syntax error"))
        } else {
            Ok(Frame::BulkString(info.clone()))
        };
    }
    let Some((min_args, max_args)) = command_arity(&name) else {
        let known = NOT_FROM_SCRIPTS
            .iter()
            .any(|server| name.eq_ignore_ascii_case(server));
        return Err(if known {
            "This Redis command is not allowed from scripts"
        } else {
            "Unknown Redis command called from Lua script"
        }
        .to_string());
    };
    if command.len() < min_args || command.len() > max_args {
        return Err(WRONG_ARGS.to_string());
    }
    // Blocking from inside a script would hold up everything behind it.
    if name.eq_ignore_ascii_case(b"XREAD")
        && command[1..]
            .iter()
            .any(|argument| argument.eq_ignore_ascii_case(b"BLOCK"))
    {
        return Ok(Frame::error(
            "ERR XREAD command is not allowed with BLOCK option from scripts",
        ));
    }
    let reply = run_on_view(&mut job.view, &Request::Command(command));
    if job.view.wrote() {
        // From here on the script is past what SCRIPT KILL may undo.
        job.wrote.store(true, Ordering::SeqCst);
    }
    // What the command answered is its reply, an error included.
    match reply {
        Ok(frame) => Ok(frame),
        Err(error @ Frame::Error(_)) => Ok(error),
        Err(other) => Err(other.to_string()),
    }
}

/// One argument of a command a script called.
fn argument(value: &LuaValue) -> Option<Bytes> {
    match value {
        LuaValue::String(text) => Some(Bytes::copy_from_slice(&text.as_bytes())),
        LuaValue::Integer(number) => Some(Bytes::from(number.to_string())),
        // A whole number up to 2^53 prints as one; anything else is printed
        // in full, the way a score is.
        LuaValue::Number(number)
            if number.fract() == 0.0
                && (-9_007_199_254_740_992.0..9_007_199_254_740_992.0).contains(number) =>
        {
            Some(Bytes::from((*number as i64).to_string()))
        }
        LuaValue::Number(number) => Some(Bytes::from(format_double(*number))),
        _ => None,
    }
}

/// What a failing call tells the script: the error, and where the script
/// made the call when it was the call that was wrong and not the command. `redis.call` raises it, `redis.pcall` hands back
/// a table with it under `err`.
fn failed(lua: &Lua, message: &[u8], raise: bool, located: bool) -> mlua::Result<LuaValue> {
    let message = String::from_utf8_lossy(message).into_owned();
    let text = if located {
        format!("@user_script: {}: {}", caller_line(lua), message)
    } else {
        message
    };
    if raise {
        return Err(mlua::Error::external(text));
    }
    tagged(lua, "err", LuaValue::String(lua.create_string(text)?))
}

/// The message a host function raised, under whatever the interpreter
/// wrapped it in.
fn external_text(error: &mlua::Error) -> Option<String> {
    match error {
        mlua::Error::ExternalError(cause) => Some(cause.to_string()),
        mlua::Error::CallbackError { cause, .. } => external_text(cause),
        _ => None,
    }
}

fn first_line(text: &str) -> String {
    text.lines().next().unwrap_or_default().to_string()
}

/// The first line of the script named in a traceback or an error text.
fn script_line(text: &str) -> Option<usize> {
    let (_, rest) = text.split_once("user_script:")?;
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().ok()
}

/// `redis.error_reply` takes its message with an error code or without
/// one: a first word in capitals is the code, anything else gets `ERR`.
fn coded(message: &[u8]) -> Bytes {
    let text = String::from_utf8_lossy(message).into_owned();
    let coded = text.contains(' ')
        && text.split(' ').next().is_some_and(|word| {
            !word.is_empty() && word.bytes().all(|byte| byte.is_ascii_uppercase())
        });
    Bytes::from(if coded { text } else { format!("ERR {text}") })
}

fn values_sequence(lua: &Lua, items: Vec<LuaValue>) -> mlua::Result<LuaValue> {
    let table = lua.create_table_with_capacity(items.len(), 0)?;
    for (index, item) in items.into_iter().enumerate() {
        table.raw_seti(index + 1, item)?;
    }
    Ok(LuaValue::Table(table))
}

/// A one-field table, the shape Redis hands a status or an error to a
/// script in.
fn tagged(lua: &Lua, field: &str, value: LuaValue) -> mlua::Result<LuaValue> {
    let table = lua.create_table()?;
    table.raw_set(field, value)?;
    Ok(LuaValue::Table(table))
}

fn sequence(lua: &Lua, items: &[Frame], resp: u8) -> mlua::Result<LuaValue> {
    let table = lua.create_table_with_capacity(items.len(), 0)?;
    for (index, item) in items.iter().enumerate() {
        table.raw_seti(index + 1, frame_to_lua(lua, item, resp)?)?;
    }
    Ok(LuaValue::Table(table))
}

/// Run a command on a view the way anything queued with a script does:
/// the keys it names come over first, so they are watched for the commit.
fn run_on_view(view: &mut ScriptView, request: &Request) -> std::result::Result<Frame, Frame> {
    let Request::Command(arguments) = request;
    match request_keys(arguments) {
        Some(RequestKeys::Named(keys)) => view.load_blocking(&keys),
        _ => view.load_everything_blocking(),
    }
    view.execute(request)
}

/// A reply the way a script reads it. Under RESP2 a status is a table with
/// `ok`, no value is `false`, and the RESP3 shapes come flattened; under
/// RESP3, which a script asks for with `redis.setresp(3)`, they keep their
/// shape and no value is `nil`.
fn frame_to_lua(lua: &Lua, frame: &Frame, resp: u8) -> mlua::Result<LuaValue> {
    let text = |bytes: &[u8]| -> mlua::Result<LuaValue> {
        Ok(LuaValue::String(lua.create_string(bytes)?))
    };
    Ok(match frame {
        Frame::SimpleString(value) => tagged(lua, "ok", text(value)?)?,
        Frame::Error(value) | Frame::BulkError(value) => tagged(lua, "err", text(value)?)?,
        Frame::Integer(value) => LuaValue::Integer(*value),
        Frame::Boolean(value) if resp == 3 => LuaValue::Boolean(*value),
        Frame::Boolean(value) => LuaValue::Integer(i64::from(*value)),
        Frame::BulkString(value) => text(value)?,
        Frame::Null | Frame::NullArray if resp == 3 => LuaValue::Nil,
        Frame::Null | Frame::NullArray => LuaValue::Boolean(false),
        Frame::Array(items) | Frame::Replies(items) => sequence(lua, items, resp)?,
        Frame::Map(pairs) if resp == 3 => {
            let inner = lua.create_table_with_capacity(0, pairs.len())?;
            for (key, value) in pairs {
                inner.raw_set(
                    frame_to_lua(lua, key, resp)?,
                    frame_to_lua(lua, value, resp)?,
                )?;
            }
            tagged(lua, "map", LuaValue::Table(inner))?
        }
        Frame::Map(pairs) => {
            let flat: Vec<Frame> = pairs
                .iter()
                .flat_map(|(key, value)| [key.clone(), value.clone()])
                .collect();
            sequence(lua, &flat, resp)?
        }
        Frame::MapWithResp2 {
            pairs,
            resp2: read_as,
        } => {
            let mut converted = Vec::with_capacity(pairs.len());
            for (key, value) in pairs {
                converted.push((
                    frame_to_lua(lua, key, resp)?,
                    frame_to_lua(lua, value, resp)?,
                ));
            }
            if resp == 3 {
                let inner = lua.create_table_with_capacity(0, converted.len())?;
                for (key, value) in converted {
                    inner.raw_set(key, value)?;
                }
                tagged(lua, "map", LuaValue::Table(inner))?
            } else {
                // What the wire would have handed a RESP2 client: one
                // `[name, entries]` pair per stream, or the values alone.
                let mut items = Vec::with_capacity(converted.len());
                for (key, value) in converted {
                    match read_as {
                        Resp2MapEncoding::Pairs => {
                            let pair = lua.create_table_with_capacity(2, 0)?;
                            pair.raw_seti(1, key)?;
                            pair.raw_seti(2, value)?;
                            items.push(LuaValue::Table(pair));
                        }
                        Resp2MapEncoding::Values => items.push(value),
                    }
                }
                values_sequence(lua, items)?
            }
        }
        Frame::Set(items) if resp == 3 => {
            let inner = lua.create_table_with_capacity(items.len(), 0)?;
            for item in items {
                inner.raw_set(frame_to_lua(lua, item, resp)?, true)?;
            }
            tagged(lua, "set", LuaValue::Table(inner))?
        }
        Frame::Set(items) => sequence(lua, items, resp)?,
        Frame::Double(value) if resp == 3 => tagged(lua, "double", LuaValue::Number(*value))?,
        Frame::Double(value) => text(format_double(*value).as_bytes())?,
        Frame::BigNumber(value) if resp == 3 => tagged(lua, "big_number", text(value)?)?,
        Frame::BigNumber(value) => text(value)?,
        Frame::VerbatimString { format, data } if resp == 3 => {
            let inner = lua.create_table()?;
            inner.raw_set("string", text(data)?)?;
            inner.raw_set("format", text(format)?)?;
            tagged(lua, "verbatim_string", LuaValue::Table(inner))?
        }
        Frame::VerbatimString { data, .. } => text(data)?,
        Frame::Attribute { value, .. } => frame_to_lua(lua, value, resp)?,
        Frame::Push(items) => sequence(lua, items, resp)?,
    })
}

/// What a script returned, as the client's protocol spells it.
fn lua_to_frame(value: LuaValue, proto: u8, depth: usize) -> Result<Frame, String> {
    if depth > MAX_REPLY_DEPTH {
        return Err("redis lua reply nesting is too deep".to_string());
    }
    Ok(match value {
        LuaValue::Nil => Frame::Null,
        LuaValue::Boolean(value) if proto == 3 => Frame::Boolean(value),
        LuaValue::Boolean(true) => Frame::Integer(1),
        LuaValue::Boolean(false) => Frame::Null,
        LuaValue::Integer(number) => Frame::Integer(number),
        // Lua has one number type and it is a double: the reply is its whole
        // part, and past the ends of an integer it is the nearer end.
        LuaValue::Number(number) => Frame::Integer(number as i64),
        LuaValue::String(text) => Frame::BulkString(Bytes::copy_from_slice(&text.as_bytes())),
        LuaValue::Table(table) => table_to_frame(table, proto, depth)?,
        other => {
            return Err(format!(
                "Unexpected Lua reply type {}",
                match other {
                    LuaValue::Function(_) => 6,
                    LuaValue::Thread(_) => 8,
                    LuaValue::UserData(_) | LuaValue::LightUserData(_) => 7,
                    _ => 0,
                }
            ));
        }
    })
}

fn table_to_frame(table: mlua::Table, proto: u8, depth: usize) -> Result<Frame, String> {
    let field = |name: &str| -> Result<LuaValue, String> {
        table.raw_get(name).map_err(|error| error.to_string())
    };
    let bytes = |text: &mlua::String| Bytes::copy_from_slice(&text.as_bytes());
    if let LuaValue::String(text) = field("err")? {
        return Ok(Frame::Error(bytes(&text)));
    }
    if let LuaValue::String(text) = field("ok")? {
        return Ok(Frame::SimpleString(bytes(&text)));
    }
    // The RESP3 shapes, for a client that can read them.
    match field("double")? {
        LuaValue::Number(number) => return Ok(Frame::Double(number)),
        LuaValue::Integer(number) => return Ok(Frame::Double(number as f64)),
        _ => {}
    }
    if let LuaValue::String(text) = field("big_number")? {
        return Ok(Frame::BigNumber(bytes(&text)));
    }
    if let LuaValue::Table(inner) = field("verbatim_string")? {
        let string = inner.raw_get("string").map_err(|error| error.to_string())?;
        let format = inner.raw_get("format").map_err(|error| error.to_string())?;
        if let (LuaValue::String(data), LuaValue::String(format)) = (string, format) {
            return Ok(Frame::VerbatimString {
                format: bytes(&format),
                data: bytes(&data),
            });
        }
    }
    if let LuaValue::Table(inner) = field("map")? {
        let mut pairs = Vec::new();
        for entry in inner.pairs::<LuaValue, LuaValue>() {
            let (key, value) = entry.map_err(|error| error.to_string())?;
            pairs.push((
                lua_to_frame(key, proto, depth + 1)?,
                lua_to_frame(value, proto, depth + 1)?,
            ));
        }
        return Ok(Frame::Map(pairs));
    }
    if let LuaValue::Table(inner) = field("set")? {
        let mut members = Vec::new();
        for entry in inner.pairs::<LuaValue, LuaValue>() {
            let (key, _) = entry.map_err(|error| error.to_string())?;
            members.push(lua_to_frame(key, proto, depth + 1)?);
        }
        return Ok(Frame::Set(members));
    }
    // A plain table is what sits at 1, 2, 3... up to the first gap.
    let mut items = Vec::new();
    let mut index = 1;
    loop {
        let item: LuaValue = table.raw_get(index).map_err(|error| error.to_string())?;
        if item.is_nil() {
            return Ok(Frame::Array(items));
        }
        items.push(lua_to_frame(item, proto, depth + 1)?);
        index += 1;
    }
}

/// The script cache and the list of running scripts belong to the whole
/// process, so tests that run scripts, or read either, take turns.
#[cfg(test)]
pub(crate) async fn take_turns() -> tokio::sync::MutexGuard<'static, ()> {
    static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    TURN.lock().await
}

/// The SHA1 of a script's source, in hex: the name it goes by.
fn sha1_hex(input: &[u8]) -> String {
    let mut hash: [u32; 5] = [
        0x6745_2301,
        0xEFCD_AB89,
        0x98BA_DCFE,
        0x1032_5476,
        0xC3D2_E1F0,
    ];
    let bits = (input.len() as u64).wrapping_mul(8);
    let mut data = input.to_vec();
    data.push(0x80);
    while data.len() % 64 != 56 {
        data.push(0);
    }
    data.extend_from_slice(&bits.to_be_bytes());
    for block in data.chunks_exact(64) {
        let mut words = [0_u32; 80];
        for (index, word) in block.chunks_exact(4).enumerate() {
            words[index] = u32::from_be_bytes(word.try_into().expect("four bytes"));
        }
        for index in 16..80 {
            words[index] =
                (words[index - 3] ^ words[index - 8] ^ words[index - 14] ^ words[index - 16])
                    .rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (hash[0], hash[1], hash[2], hash[3], hash[4]);
        for (index, &word) in words.iter().enumerate() {
            let (mix, constant) = match index {
                0..=19 => ((b & c) | (!b & d), 0x5A82_7999),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                _ => (b ^ c ^ d, 0xCA62_C1D6),
            };
            let next = a
                .rotate_left(5)
                .wrapping_add(mix)
                .wrapping_add(e)
                .wrapping_add(constant)
                .wrapping_add(word);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = next;
        }
        for (slot, value) in hash.iter_mut().zip([a, b, c, d, e]) {
            *slot = slot.wrapping_add(value);
        }
    }
    hash.iter().map(|value| format!("{value:08x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::RespVersion;

    fn words(parts: &[&str]) -> Vec<Bytes> {
        parts
            .iter()
            .map(|part| Bytes::from((*part).as_bytes().to_vec()))
            .collect()
    }

    fn command(parts: &[&str]) -> Request {
        Request::Command(words(parts))
    }

    async fn node(name: &str) -> (RaftHandle, std::path::PathBuf) {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "alias-script-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let raft = crate::raft::open_single_node(7, &dir, "127.0.0.1:1", None, 10_000)
            .await
            .unwrap();
        (raft, dir)
    }

    async fn answer(raft: &RaftHandle, parts: &[&str]) -> Frame {
        match crate::raft::execute_client_request(raft, command(parts))
            .await
            .unwrap()
        {
            ClientRequestOutcome::Applied(frame) => frame,
            ClientRequestOutcome::Redirect(address) => panic!("sent to {address}"),
        }
    }

    /// One script, run the way the server runs it for a client.
    async fn eval(
        raft: &RaftHandle,
        source: &str,
        keys: &[&str],
        args: &[&str],
        proto: u8,
    ) -> Frame {
        let count = keys.len().to_string();
        let mut parts = vec!["EVAL", source, count.as_str()];
        parts.extend_from_slice(keys);
        parts.extend_from_slice(args);
        let (_, step) = eval_step(&words(&parts)).unwrap();
        let plan = ScriptPlan {
            request_id: 1,
            steps: vec![step],
            multi: false,
            proto,
            watch_expectations: Vec::new(),
        };
        match run(raft, None, plan).await.unwrap() {
            ScriptOutcome::Applied(frame) => frame,
            ScriptOutcome::Redirect(address) => panic!("sent to {address}"),
        }
    }

    async fn script(name: &str, source: &str) -> Frame {
        let (raft, dir) = node(name).await;
        let frame = eval(&raft, source, &[], &[], 2).await;
        raft.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
        frame
    }

    fn array(parts: &[Frame]) -> Frame {
        Frame::Array(parts.to_vec())
    }

    #[test]
    fn a_script_is_named_by_the_sha1_of_its_source() {
        assert_eq!(sha1_hex(b"abc"), "a9993e364706816aba3e25717850c26c9cd0d89d");
        assert_eq!(sha1_hex(b""), "da39a3ee5e6b4b0d3255bfef95601890afd80709");
        assert_eq!(
            script_name(b"return 11"),
            "a3d7ac8b61b5b5f31433c8dcd2dd07312612f9a1"
        );
        // Padding to one block, to two, and to the edge of one.
        assert_eq!(script_name(&[b'x'; 55]), script_name(&[b'x'; 55]));
        assert_eq!(script_name(&[b'a'; 56]).len(), 40);
        // The values Redis gives.
        assert_eq!(
            script_name(b"return \"\xff\""),
            "a79a7ce2535773ad42464318e1933c041f18e32f"
        );
        assert_eq!(
            script_name(b"return 42"),
            "1fa00e76656cc152ad327c13fe365858fd7be306"
        );
    }

    #[test]
    fn eval_arguments_are_read_like_redis_reads_them() {
        let (source, keys, args) = (
            Bytes::from_static(b"return 1"),
            vec![Bytes::from_static(b"k")],
            vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")],
        );
        assert_eq!(
            parse_eval(&words(&["EVAL", "return 1", "1", "k", "a", "b"])).unwrap(),
            (source, keys, args)
        );
        let bad: &[(&[&str], &str)] = &[
            (
                &["EVAL", "return 1"],
                "ERR wrong number of arguments for 'eval' command",
            ),
            (
                &["EVALSHA", "abc"],
                "ERR wrong number of arguments for 'evalsha' command",
            ),
            (
                &["EVAL", "return 1", "x"],
                "ERR value is not an integer or out of range",
            ),
            (
                &["EVAL", "return 1", ""],
                "ERR value is not an integer or out of range",
            ),
            (
                &["EVAL", "return 1", "+1"],
                "ERR value is not an integer or out of range",
            ),
            (
                &["EVAL", "return 1", "01"],
                "ERR value is not an integer or out of range",
            ),
            (
                &["EVAL", "return 1", "1.0"],
                "ERR value is not an integer or out of range",
            ),
            (
                &["EVAL", "return 1", "-1"],
                "ERR Number of keys can't be negative",
            ),
            (
                &["EVAL", "return 1", "5", "a", "b"],
                "ERR Number of keys can't be greater than number of args",
            ),
        ];
        for (parts, expected) in bad {
            assert_eq!(
                parse_eval(&words(parts)).unwrap_err(),
                Frame::error(*expected),
                "{parts:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_script_reads_and_writes_on_one_view_and_the_log_gets_what_it_did() {
        let _turn = take_turns().await;
        let (raft, dir) = node("view").await;
        assert_eq!(
            answer(&raft, &["SET", "counter", "40"]).await,
            Frame::simple_string("OK")
        );
        let frame = eval(
            &raft,
            "redis.call('INCR', KEYS[1]) \
             local now = redis.call('GET', KEYS[1]) \
             redis.call('SET', KEYS[2], 'x') \
             redis.call('DEL', KEYS[1]) \
             return {now, redis.call('GET', KEYS[2]), tostring(redis.call('GET', KEYS[1]))}",
            &["counter", "made"],
            &[],
            2,
        )
        .await;
        assert_eq!(
            frame,
            array(&[
                Frame::bulk_string("41"),
                Frame::bulk_string("x"),
                Frame::bulk_string("false"),
            ])
        );
        assert_eq!(
            answer(&raft, &["MGET", "counter", "made"]).await,
            array(&[Frame::Null, Frame::bulk_string("x")])
        );

        // A command with a random answer comes out on the replicas the way
        // it came out for the script.
        eval(
            &raft,
            "redis.call('SADD', 's', 'a', 'b', 'c') return redis.call('SPOP', 's')",
            &[],
            &[],
            2,
        )
        .await;
        let members = answer(&raft, &["SMEMBERS", "s"]).await;
        let (Frame::Set(members) | Frame::Array(members)) = members else {
            panic!("{members:?}")
        };
        assert_eq!(members.len(), 2, "the member the script was told is gone");

        // Every set named is read, and a look at everything does not undo
        // what the script did before it.
        answer(&raft, &["SADD", "one", "x", "y"]).await;
        answer(&raft, &["SADD", "two", "y", "z"]).await;
        assert_eq!(
            eval(
                &raft,
                "redis.call('SET', 'fresh', '1') \
                 local size = redis.call('DBSIZE') \
                 return {size, redis.call('GET', 'fresh'), redis.call('SINTER', 'one', 'two')[1]}",
                &[],
                &[],
                2
            )
            .await,
            array(&[
                Frame::Integer(5),
                Frame::bulk_string("1"),
                Frame::bulk_string("y"),
            ])
        );
        raft.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn the_log_keeps_the_clock_the_script_ran_on() {
        let _turn = take_turns().await;
        let (raft, dir) = node("clock").await;
        let frame = eval(
            &raft,
            "redis.call('SET', KEYS[1], 'v', 'EX', 100) \
             local ttl = redis.call('TTL', KEYS[1]) \
             local id = redis.call('XADD', KEYS[2], '*', 'f', 'v') \
             return {ttl, id, #redis.call('XRANGE', KEYS[2], '-', '+'), #redis.call('TIME')}",
            &["k", "st"],
            &[],
            2,
        )
        .await;
        let Frame::Array(parts) = &frame else {
            panic!("{frame:?}")
        };
        assert_eq!(parts[0], Frame::Integer(100));
        let Frame::BulkString(id) = &parts[1] else {
            panic!("{frame:?}")
        };
        let id = String::from_utf8(id.to_vec()).unwrap();
        assert!(
            id.split_once('-')
                .is_some_and(|(ms, seq)| seq == "0" && ms.parse::<u64>().is_ok())
        );
        assert_eq!(parts[2], Frame::Integer(1));
        assert_eq!(parts[3], Frame::Integer(2));
        assert_eq!(answer(&raft, &["XLEN", "st"]).await, Frame::Integer(1));
        raft.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_view_that_was_overtaken_commits_nothing() {
        let _turn = take_turns().await;
        let (raft, dir) = node("race").await;
        answer(&raft, &["SET", "k", "v"]).await;
        let mut view = ScriptView::open(&raft, current_time_millis())
            .await
            .unwrap();
        view.load(&[Bytes::from_static(b"k")]).await;
        view.execute(&command(&["GET", "k"])).unwrap();
        view.execute(&command(&["SET", "k", "from the script"]))
            .unwrap();
        assert!(view.wrote());
        // Someone else wrote the key after the view took it.
        answer(&raft, &["SET", "k", "theirs"]).await;
        assert_eq!(
            commit_view(&raft, &mut view, Vec::new()).await.unwrap(),
            ScriptCommit::Aborted
        );
        assert_eq!(
            answer(&raft, &["GET", "k"]).await,
            Frame::bulk_string("theirs")
        );

        // Nobody in the way: it lands, and the operations left the view.
        let mut view = ScriptView::open(&raft, current_time_millis())
            .await
            .unwrap();
        view.load(&[Bytes::from_static(b"mine")]).await;
        view.execute(&command(&["SET", "mine", "1"])).unwrap();
        assert_eq!(view.operations().len(), 1);
        assert_eq!(
            commit_view(&raft, &mut view, Vec::new()).await.unwrap(),
            ScriptCommit::Applied
        );
        assert!(view.operations().is_empty());
        assert_eq!(
            answer(&raft, &["GET", "mine"]).await,
            Frame::bulk_string("1")
        );
        raft.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_script_that_raced_a_writer_is_run_again() {
        let _turn = take_turns().await;
        let (raft, dir) = node("again").await;
        // The first read of the key happens on a view that is overtaken
        // before the commit: the script is run a second time, on a fresh
        // view, and what the client gets is from that run.
        answer(&raft, &["SET", "k", "1"]).await;
        let frame = eval(&raft, "return redis.call('GET', KEYS[1])", &["k"], &[], 2).await;
        assert_eq!(frame, Frame::bulk_string("1"));
        assert_eq!(answer(&raft, &["GET", "k"]).await, Frame::bulk_string("1"));
        raft.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn replies_follow_the_clients_protocol() {
        let _turn = take_turns().await;
        let (raft, dir) = node("replies").await;
        for (source, proto, expected) in [
            (
                "return {true, false, 3.7, -0.0, 2^63, -2^63, 1/0, 0/0, 'x', {1, nil, 3}, {1, k = 'v'}}",
                2,
                array(&[
                    Frame::Integer(1),
                    Frame::Null,
                    Frame::Integer(3),
                    Frame::Integer(0),
                    Frame::Integer(i64::MAX),
                    Frame::Integer(i64::MIN),
                    // Lua 5.1 folds `1/0` after `-2^63` in one literal into
                    // negative infinity, and Redis answers the same.
                    Frame::Integer(i64::MIN),
                    Frame::Integer(0),
                    Frame::bulk_string("x"),
                    array(&[Frame::Integer(1)]),
                    array(&[Frame::Integer(1)]),
                ]),
            ),
            (
                "return {true, false, {err = 'WRONGTYPE nope'}, {ok = 'fine'}, {double = 3.5}, {map = {a = 1}}, {set = {1, 2, 2, 3}}}",
                3,
                array(&[
                    Frame::Boolean(true),
                    Frame::Boolean(false),
                    Frame::error("WRONGTYPE nope"),
                    Frame::simple_string("fine"),
                    Frame::Double(3.5),
                    Frame::Map(vec![(Frame::bulk_string("a"), Frame::Integer(1))]),
                    // A set is keyed, so the members are what sat at 1..4.
                    Frame::Set(vec![
                        Frame::Integer(1),
                        Frame::Integer(2),
                        Frame::Integer(3),
                        Frame::Integer(4),
                    ]),
                ]),
            ),
            (
                "return redis.error_reply('bad thing')",
                2,
                Frame::error("ERR bad thing"),
            ),
            (
                "return redis.error_reply('ERR bad thing')",
                2,
                Frame::error("ERR bad thing"),
            ),
            (
                "return redis.error_reply('WRONGTYPE bad thing')",
                2,
                Frame::error("WRONGTYPE bad thing"),
            ),
            ("return redis.error_reply('')", 2, Frame::error("ERR ")),
            ("return {err = 'nope'}", 2, Frame::error("nope")),
            ("return {ok = 5, 1}", 2, array(&[Frame::Integer(1)])),
            (
                "return redis.status_reply('fine')",
                2,
                Frame::simple_string("fine"),
            ),
            (
                "return {big_number = '123456789012345678901234567890'}",
                3,
                Frame::BigNumber(Bytes::from_static(b"123456789012345678901234567890")),
            ),
            ("return 'a'", 3, Frame::bulk_string("a")),
            ("return", 2, Frame::Null),
            ("return nil", 3, Frame::Null),
            ("return 7 / 2", 2, Frame::Integer(3)),
        ] {
            assert_eq!(
                eval(&raft, source, &[], &[], proto).await,
                expected,
                "{source}"
            );
        }
        // Keys, arguments and the source are bytes, not text.
        let step = ScriptStep::Eval {
            sha: script_name(b"return {KEYS[1], ARGV[1], source()}"),
            source: Some(Bytes::from_static(b"return {KEYS[1], ARGV[1]}")),
            keys: vec![Bytes::from_static(b"\xff\xfe")],
            args: vec![Bytes::from_static(b"\x00\x80")],
        };
        let frame = match run(
            &raft,
            None,
            ScriptPlan {
                request_id: 7,
                steps: vec![step],
                multi: false,
                proto: 2,
                watch_expectations: Vec::new(),
            },
        )
        .await
        .unwrap()
        {
            ScriptOutcome::Applied(frame) => frame,
            ScriptOutcome::Redirect(address) => panic!("sent to {address}"),
        };
        assert_eq!(
            frame,
            array(&[
                Frame::bulk_string(Bytes::from_static(b"\xff\xfe")),
                Frame::bulk_string(Bytes::from_static(b"\x00\x80")),
            ])
        );
        // RESP3 shapes for a RESP2 client come out the way the wire
        // downgrades them: a map is a flat array, a set an array, a double
        // a string, a boolean an integer or nothing.
        let mut resp2 = bytes::BytesMut::new();
        Frame::Map(vec![(Frame::bulk_string("a"), Frame::Integer(1))])
            .encode_for(RespVersion::Resp2, &mut resp2)
            .unwrap();
        assert_eq!(resp2, b"*2\r\n$1\r\na\r\n:1\r\n".as_slice());
        assert_eq!(
            eval(&raft, "return redis.sha1hex(ARGV[1])", &[], &["abc"], 2).await,
            Frame::bulk_string("a9993e364706816aba3e25717850c26c9cd0d89d")
        );
        assert_eq!(
            eval(
                &raft,
                "return redis.LOG_WARNING .. redis.replicate_commands()",
                &[],
                &[],
                2
            )
            .await,
            Frame::bulk_string("31")
        );
        raft.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn what_a_script_reads_from_a_reply() {
        let _turn = take_turns().await;
        let (raft, dir) = node("reads").await;
        for (source, proto, expected) in [
            (
                "redis.call('SET', 'k', 'v') \
                 local missing = redis.call('GET', 'nope') \
                 local set = redis.call('SET', 'k', 'w') \
                 return {tostring(missing), redis.call('GET', 'k'), set.ok, tostring(redis.call('TTL', 'k'))}",
                2,
                array(&[
                    Frame::bulk_string("false"),
                    Frame::bulk_string("w"),
                    Frame::bulk_string("OK"),
                    Frame::bulk_string("-1"),
                ]),
            ),
            (
                "redis.setresp(3) \
                 redis.call('SADD', 's', 'a') \
                 return {tostring(redis.call('GET', 'nope')), tostring(redis.call('SISMEMBER', 's', 'a')), tostring(redis.call('SISMEMBER', 's', 'b'))}",
                3,
                array(&[
                    Frame::bulk_string("nil"),
                    Frame::bulk_string("1"),
                    Frame::bulk_string("0"),
                ]),
            ),
            (
                "redis.call('SADD', 's', 'a', 'b') \
                 local members = redis.call('SMEMBERS', 's') \
                 return {#members, members[1], members[2], redis.call('SINTER', 's', 's')[1]}",
                2,
                array(&[
                    Frame::Integer(2),
                    Frame::bulk_string("a"),
                    Frame::bulk_string("b"),
                    Frame::bulk_string("a"),
                ]),
            ),
        ] {
            answer(&raft, &["DEL", "k", "s"]).await;
            assert_eq!(
                eval(&raft, source, &[], &[], proto).await,
                expected,
                "{source}"
            );
        }
        // Lua numbers as arguments: whole ones up to 2^53 as integers,
        // anything else the way a double prints.
        eval(&raft, "redis.call('SET', 'n', 123) redis.call('SET', 'f', 0.1) redis.call('SET', 'big', 1e20) redis.call('SET', 'half', 7 / 2)", &[], &[], 2).await;
        assert_eq!(
            answer(&raft, &["MGET", "n", "f", "big", "half"]).await,
            array(&[
                Frame::bulk_string("123"),
                Frame::bulk_string("0.10000000000000001"),
                Frame::bulk_string("1e+20"),
                Frame::bulk_string("3.5"),
            ])
        );
        assert_eq!(
            eval(
                &raft,
                "local t = redis.call('TIME') return #t == 2 and type(t[1]) == 'string'",
                &[],
                &[],
                2
            )
            .await,
            Frame::Integer(1)
        );
        assert_eq!(
            eval(&raft, "return redis.call('SELECT', '1')", &[], &[], 2).await,
            Frame::simple_string("OK")
        );
        raft.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn failures_read_like_redis_failures() {
        let _turn = take_turns().await;
        // A source, the line a client is told it stopped on, and what
        // follows `@user_script:<line>: `.
        let cases: &[(&str, usize, &str)] = &[
            ("error('boom')", 1, "user_script:1: boom"),
            ("\n\nerror('x')", 3, "user_script:3: x"),
            (
                "return nosuchglobal",
                1,
                "user_script:1: Script attempted to access nonexistent global variable 'nosuchglobal'",
            ),
            (
                "x = 1",
                1,
                "user_script:1: Attempt to modify a readonly table",
            ),
            (
                "return redis.call('NOSUCH', 'a')",
                1,
                "@user_script: 1: Unknown Redis command called from Lua script",
            ),
            (
                "return redis.call('CONFIG', 'GET', 'maxmemory')",
                1,
                "@user_script: 1: This Redis command is not allowed from scripts",
            ),
            (
                "return redis.call('SET', 'k')",
                1,
                "@user_script: 1: Wrong number of args calling Redis command From Lua script",
            ),
            (
                "return redis.call('SET', 'k', true)",
                1,
                "@user_script: 1: Lua redis() command arguments must be strings or integers",
            ),
            (
                "return redis.call()",
                1,
                "@user_script: 1: Please specify at least one argument for redis.call()",
            ),
            (
                "local function f()\n  return redis.call('NOSUCH', 'a')\nend\nreturn f()",
                2,
                "@user_script: 2: Unknown Redis command called from Lua script",
            ),
            ("return redis.setresp(1)", 1, "RESP version must be 2 or 3."),
            (
                "return redis.setresp()",
                1,
                "redis.setresp() requires one argument.",
            ),
            ("return redis.sha1hex()", 1, "wrong number of arguments"),
            (
                "return redis.log('x')",
                1,
                "redis.log() requires two arguments or more.",
            ),
            ("return redis.log(9, 'x')", 1, "Invalid debug level."),
            (
                "return redis.call('TIME', 'x')",
                1,
                "@user_script: 1: Wrong number of args calling Redis command From Lua script",
            ),
            (
                "local function f()\n  local t = nil\n  return t.x\nend\nreturn f()",
                3,
                "user_script:3: attempt to index local 't' (a nil value)",
            ),
        ];
        for (source, line, message) in cases {
            let sha = script_name(source.as_bytes());
            assert_eq!(
                script("errors", source).await,
                Frame::error(format!(
                    "ERR Error running script (call to f_{sha}): @user_script:{line}: {message}"
                )),
                "{source}"
            );
        }
        // An error from the command itself carries no position, and the
        // reply helpers hand back their complaint instead of raising it.
        for (source, expected) in [
            (
                "return redis.call('RENAME', 'nope', 'nope2')",
                "@user_script:1: ERR no such key",
            ),
            (
                "return redis.call('XREAD', 'BLOCK', '0', 'STREAMS', 'st', '$')",
                "@user_script:1: ERR XREAD command is not allowed with BLOCK option from scripts",
            ),
        ] {
            let sha = script_name(source.as_bytes());
            assert_eq!(
                script("command-errors", source).await,
                Frame::error(format!(
                    "ERR Error running script (call to f_{sha}): {expected}"
                )),
                "{source}"
            );
        }
        // The reply helpers with nothing to say hand their complaint back
        // as the reply.
        for source in [
            "return redis.error_reply(5)",
            "return redis.status_reply(5)",
            "return redis.error_reply()",
        ] {
            assert_eq!(
                script("reply-helpers", source).await,
                Frame::error("@user_script: 1: wrong number or type of arguments"),
                "{source}"
            );
        }
        assert_eq!(
            script(
                "pcall-command",
                "local r = redis.pcall('RENAME', 'nope', 'nope2') return {r.err, type(r)}"
            )
            .await,
            array(&[
                Frame::bulk_string("ERR no such key"),
                Frame::bulk_string("table"),
            ])
        );
        // A source that will not load is another error altogether.
        for (source, message) in [
            ("return 1 +", "unexpected symbol near '<eof>'"),
            ("return 10 // 3", "unexpected symbol near '/'"),
        ] {
            assert_eq!(
                script("compile", source).await,
                Frame::error(format!(
                    "ERR Error compiling script (new function): user_script:1: {message}"
                )),
                "{source}"
            );
        }
        // A script catches what it wants to: pcall hands the error back,
        // and nothing of the failed call is kept.
        assert_eq!(
            script("pcall", "local r = redis.pcall('INCR', 'k', 'x') return {r.err, type(r), redis.call('GET', 'k')}").await,
            array(&[
                Frame::bulk_string(
                    "@user_script: 1: Wrong number of args calling Redis command From Lua script",
                ),
                Frame::bulk_string("table"),
                Frame::Null,
            ])
        );
        // Bytecode is not a script.
        let bytecode = Lua::new()
            .load("return 123")
            .into_function()
            .unwrap()
            .dump(false);
        assert_eq!(
            eval_bytes(&bytecode).await,
            Frame::error(
                "ERR Error compiling script (new function): attempt to load a binary chunk (mode is 't')"
            )
        );
    }

    #[tokio::test]
    async fn script_commands_answer_like_redis() {
        let _turn = take_turns().await;
        cache().lock().unwrap().clear();
        async fn script(parts: &[&str]) -> Frame {
            script_command(words(parts)).await
        }
        assert_eq!(
            script(&["LOAD", "return 11"]).await,
            Frame::bulk_string("a3d7ac8b61b5b5f31433c8dcd2dd07312612f9a1")
        );
        assert_eq!(
            script(&["exists", "a3d7ac8b61b5b5f31433c8dcd2dd07312612f9a1", "nope"]).await,
            array(&[Frame::Integer(1), Frame::Integer(0)])
        );
        assert_eq!(
            script(&["EXISTS"]).await,
            Frame::error("ERR wrong number of arguments for 'script|exists' command")
        );
        assert_eq!(
            script(&["KILL"]).await,
            Frame::error("NOTBUSY No scripts in execution right now.")
        );
        assert_eq!(
            script(&["DEBUG", "bogus"]).await,
            Frame::error("ERR Use SCRIPT DEBUG YES/SYNC/NO")
        );
        assert_eq!(script(&["DEBUG", "NO"]).await, Frame::simple_string("OK"));
        assert_eq!(
            script(&["FLUSH", "BOGUS"]).await,
            Frame::error("ERR SCRIPT FLUSH only support SYNC|ASYNC option")
        );
        assert_eq!(
            script(&["FLUSH", "ASYNC"]).await,
            Frame::simple_string("OK")
        );
        assert_eq!(
            script(&["EXISTS", "a3d7ac8b61b5b5f31433c8dcd2dd07312612f9a1"]).await,
            array(&[Frame::Integer(0)])
        );
        for (parts, name) in [
            (vec![], "script"),
            (vec!["LOAD"], "script|load"),
            (vec!["LOAD", "return 1", "x"], "script|load"),
            (vec!["EXISTS"], "script|exists"),
            (vec!["FLUSH", "SYNC", "X"], "script|flush"),
            (vec!["KILL", "x"], "script|kill"),
            (vec!["DEBUG"], "script|debug"),
        ] {
            assert_eq!(
                script(&parts).await,
                Frame::error(format!(
                    "ERR wrong number of arguments for '{name}' command"
                )),
                "{parts:?}"
            );
        }
        assert_eq!(
            script(&["bogus"]).await,
            Frame::error(
                "ERR Unknown subcommand or wrong number of arguments for 'bogus'. Try SCRIPT HELP."
            )
        );
        assert_eq!(
            script(&[""]).await,
            Frame::error(
                "ERR Unknown subcommand or wrong number of arguments for ''. Try SCRIPT HELP."
            )
        );
        assert_eq!(
            script(&["LOAD", "return 1 +"]).await,
            Frame::error(
                "ERR Error compiling script (new function): user_script:1: unexpected symbol near '<eof>'"
            )
        );
        // EVALSHA finds what was loaded, here or on the node that runs it.
        let (raft, dir) = node("names").await;
        let sha = script_name(b"return 42");
        script(&["LOAD", "return 42"]).await;
        let by_name = ScriptStep::Eval {
            sha: sha.clone(),
            source: None,
            keys: Vec::new(),
            args: Vec::new(),
        };
        let frame = run(
            &raft,
            None,
            ScriptPlan {
                request_id: 1,
                steps: vec![by_name.clone()],
                multi: false,
                proto: 2,
                watch_expectations: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!(frame, ScriptOutcome::Applied(Frame::Integer(42)));
        cache().lock().unwrap().clear();
        let frame = run(
            &raft,
            None,
            ScriptPlan {
                request_id: 2,
                steps: vec![by_name],
                multi: false,
                proto: 2,
                watch_expectations: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!(
            frame,
            ScriptOutcome::Applied(Frame::error(
                "NOSCRIPT No matching script. Please use EVAL."
            ))
        );
        // A queue runs in order: a script sees the command before it, a
        // command sees the script before it, and SCRIPT runs in place.
        let queue = vec![
            ScriptStep::Command(command(&["SET", "k", "1"])),
            ScriptStep::Eval {
                sha: script_name(b"return redis.call('INCR', KEYS[1])"),
                source: Some(Bytes::from_static(b"return redis.call('INCR', KEYS[1])")),
                keys: words(&["k"]),
                args: Vec::new(),
            },
            ScriptStep::Command(command(&["INCR", "k"])),
            ScriptStep::Cache(words(&["LOAD", "return 'loaded'"])),
            ScriptStep::Eval {
                sha: script_name(b"return 'loaded'"),
                source: None,
                keys: Vec::new(),
                args: Vec::new(),
            },
            ScriptStep::Failed(Frame::error("ERR read at EXEC")),
            ScriptStep::Eval {
                sha: script_name(b"redis.call('SET', 'after', 'yes')\nerror('after a failure')"),
                source: Some(Bytes::from_static(
                    b"redis.call('SET', 'after', 'yes')\nerror('after a failure')",
                )),
                keys: Vec::new(),
                args: Vec::new(),
            },
        ];
        let sha = script_name(b"redis.call('SET', 'after', 'yes')\nerror('after a failure')");
        let frame = run(
            &raft,
            None,
            ScriptPlan {
                request_id: 3,
                steps: queue,
                multi: true,
                proto: 2,
                watch_expectations: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!(
            frame,
            ScriptOutcome::Applied(array(&[
                Frame::simple_string("OK"),
                Frame::Integer(2),
                Frame::Integer(3),
                Frame::bulk_string(script_name(b"return 'loaded'")),
                Frame::bulk_string("loaded"),
                Frame::error("ERR read at EXEC"),
                Frame::error(format!(
                    "ERR Error running script (call to f_{sha}): @user_script:2: user_script:2: after a failure"
                )),
            ]))
        );
        assert_eq!(answer(&raft, &["GET", "k"]).await, Frame::bulk_string("3"));
        // A script that failed halfway keeps what ran before it failed.
        assert_eq!(
            answer(&raft, &["GET", "after"]).await,
            Frame::bulk_string("yes")
        );
        raft.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_running_script_is_killed_until_it_writes() {
        let _turn = take_turns().await;
        let (raft, dir) = node("kill").await;
        let source = "while true do end";
        let plan = ScriptPlan {
            request_id: 1,
            steps: vec![ScriptStep::Eval {
                sha: script_name(source.as_bytes()),
                source: Some(Bytes::from_static(source.as_bytes())),
                keys: Vec::new(),
                args: Vec::new(),
            }],
            multi: false,
            proto: 2,
            watch_expectations: Vec::new(),
        };
        let other = raft.clone();
        let task = tokio::spawn(async move { run(&other, None, plan).await });
        let started = std::time::Instant::now();
        while running_list().lock().unwrap().is_empty() {
            assert!(started.elapsed() < std::time::Duration::from_secs(5));
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(kill_running(None), Frame::simple_string("OK"));
        let frame = match task.await.unwrap().unwrap() {
            ScriptOutcome::Applied(frame) => frame,
            ScriptOutcome::Redirect(address) => panic!("sent to {address}"),
        };
        assert_eq!(
            frame,
            Frame::error(format!(
                "ERR Error running script (call to f_{}): @user_script:1: Script killed by user with SCRIPT KILL...",
                script_name(source.as_bytes())
            ))
        );
        assert!(running_list().lock().unwrap().is_empty());

        // One that has already written is not the client's to stop.
        let source = "redis.call('SET', 'k', 'v') while true do end";
        let plan = ScriptPlan {
            request_id: 2,
            steps: vec![ScriptStep::Eval {
                sha: script_name(source.as_bytes()),
                source: Some(Bytes::from_static(source.as_bytes())),
                keys: words(&["k"]),
                args: Vec::new(),
            }],
            multi: false,
            proto: 2,
            watch_expectations: Vec::new(),
        };
        let other = raft.clone();
        let task = tokio::spawn(async move { run(&other, None, plan).await });
        let started = std::time::Instant::now();
        loop {
            let wrote = running_list()
                .lock()
                .unwrap()
                .first()
                .is_some_and(|running| running.wrote.load(Ordering::SeqCst));
            if wrote {
                break;
            }
            assert!(started.elapsed() < std::time::Duration::from_secs(5));
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(
            kill_running(None),
            Frame::error(
                "NOTBUSY Sorry, the script already executed write commands against the dataset. \
                 You can either wait the script termination or kill the server in a hard way \
                 using the SHUTDOWN NOSAVE command."
            )
        );
        // Left alone it would turn until its time ran out: stop it the way
        // the timeout would.
        for running in running_list().lock().unwrap().iter() {
            running.interrupt.store(true, Ordering::SeqCst);
        }
        let frame = match task.await.unwrap().unwrap() {
            ScriptOutcome::Applied(frame) => frame,
            ScriptOutcome::Redirect(address) => panic!("sent to {address}"),
        };
        assert!(frame.to_string().contains("Script killed by user"));
        assert!(running_list().lock().unwrap().is_empty());
        raft.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn the_sandbox_hides_what_runs_without_the_instruction_hook() {
        let _turn = take_turns().await;
        let (raft, dir) = node("sandbox").await;
        // Written out, and not read off `SANDBOXED`: taking a name off that
        // list has to fail here, and `coroutine` once came back on it.
        for name in [
            "io",
            "os",
            "package",
            "require",
            "dofile",
            "loadfile",
            "load",
            "loadstring",
            "debug",
            "coroutine",
        ] {
            let source = format!("return {name}");
            assert_eq!(
                eval(&raft, &source, &[], &[], 2).await,
                Frame::error(format!(
                    "ERR Error running script (call to f_{}): @user_script:1: user_script:1: \
                     Script attempted to access nonexistent global variable '{name}'",
                    script_name(source.as_bytes())
                )),
                "{source}"
            );
        }
        raft.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_loop_inside_a_coroutine_cannot_outrun_the_time_limit() {
        let _turn = take_turns().await;
        let (raft, dir) = node("coroutine").await;
        // A coroutine runs without the instruction hook, so a loop inside one
        // used to keep a core for the life of the process: past the timeout,
        // and past SCRIPT KILL.
        let source = "local spin = coroutine.wrap(function() while true do end end) spin()";
        let plan = ScriptPlan {
            request_id: 1,
            steps: vec![ScriptStep::Eval {
                sha: script_name(source.as_bytes()),
                source: Some(Bytes::from_static(source.as_bytes())),
                keys: Vec::new(),
                args: Vec::new(),
            }],
            multi: false,
            proto: 2,
            watch_expectations: Vec::new(),
        };
        let started = std::time::Instant::now();
        let outcome = run(&raft, None, plan).await;
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "the script ran for {:?} and answered {outcome:?}",
            started.elapsed()
        );
        assert_eq!(
            outcome,
            Ok(ScriptOutcome::Applied(Frame::error(format!(
                "ERR Error running script (call to f_{}): @user_script:1: user_script:1: \
                 Script attempted to access nonexistent global variable 'coroutine'",
                script_name(source.as_bytes())
            ))))
        );
        assert!(running_list().lock().unwrap().is_empty());
        raft.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn xpcall_answers_the_way_luas_own_does() {
        let _turn = take_turns().await;
        let (raft, dir) = node("xpcall").await;
        // The host runs `xpcall` itself, so that a loop in the handler can be
        // stopped. What Lua 5.1's own answered on this interpreter before,
        // one line per case.
        let handler = "function(m) return type(m) .. ':' .. tostring(m) end";
        let cases: &[(&str, &str)] = &[
            (
                "return select(2, xpcall(function() error('x') end, HANDLER))",
                "string:user_script:1: x",
            ),
            (
                "return select(2, xpcall(function() error('x', 0) end, HANDLER))",
                "string:x",
            ),
            (
                "return select(2, xpcall(function() error({code = 1}) end, \
                 function(m) return type(m) .. ':' .. tostring(m.code) end))",
                "table:1",
            ),
            (
                "local ok, a, b = xpcall(function() return nil end, function(m) return 'h' end) \
                 return tostring(ok) .. '|' .. tostring(a) .. '|' .. tostring(b)",
                "true|nil|nil",
            ),
            // Lua 5.1 hands the body nothing of what follows the handler.
            (
                "local ok, a, b = xpcall(function(p, q) return p, q end, function(m) return 'h' end, 7, nil) \
                 return tostring(ok) .. '|' .. tostring(a) .. '|' .. tostring(b)",
                "true|nil|nil",
            ),
            (
                "return select(2, xpcall(function() local t = nil return t.x end, HANDLER))",
                "string:user_script:1: attempt to index local 't' (a nil value)",
            ),
            (
                "local ok, e = xpcall(function() error() end, HANDLER) return tostring(ok) .. '|' .. e",
                "false|nil:nil",
            ),
            (
                "local ok, e = xpcall(function() error('deep') end, function(m) error('handler failed') end) \
                 return tostring(ok) .. '|' .. tostring(e)",
                "false|error in error handling",
            ),
            (
                "local ok, a, b = xpcall(function() error('x') end, function(m) return 'a', 'b' end) \
                 return tostring(ok) .. '|' .. tostring(a) .. '|' .. tostring(b)",
                "false|a|nil",
            ),
            (
                "local ok, a, b, c = xpcall(function() return 1, 2, 3 end, function(m) end) \
                 return tostring(ok) .. '|' .. tostring(a) .. tostring(b) .. tostring(c)",
                "true|123",
            ),
            (
                "local ok, e = xpcall(nil, HANDLER) return tostring(ok) .. '|' .. e",
                "false|string:attempt to call a nil value",
            ),
            (
                "local ok, e = xpcall(5, HANDLER) return tostring(ok) .. '|' .. e",
                "false|string:attempt to call a number value",
            ),
            (
                "local ok, e = xpcall(function() error('x') end, nil) return tostring(ok) .. '|' .. tostring(e)",
                "false|error in error handling",
            ),
            (
                "local ok, e = xpcall(function() error('x') end, string.rep) return tostring(ok) .. '|' .. tostring(e)",
                "false|error in error handling",
            ),
            (
                "local ok, a = xpcall(function() return 1 end, nil) return tostring(ok) .. '|' .. tostring(a)",
                "true|1",
            ),
            (
                "local ok, t = xpcall(function() error(redis.error_reply('oops')) end, \
                 function(m) return type(m) .. ':' .. tostring(m.err) end) return tostring(ok) .. '|' .. t",
                "false|table:ERR oops",
            ),
            (
                "local ok, e = xpcall(function() error('x') end, \
                 function(m) return select(2, pcall(function() error('inner') end)) end) return tostring(ok) .. '|' .. e",
                "false|user_script:1: inner",
            ),
            (
                "local ok, e = xpcall(function() return select(2, \
                 xpcall(function() error('inner') end, function(m) return 'got ' .. m end)) end, \
                 function(m) return 'outer ' .. m end) return tostring(ok) .. '|' .. e",
                "true|got user_script:1: inner",
            ),
            (
                "return select('#', xpcall(function() return 1, 2, 3 end, function(m) end)) .. ' ' .. \
                 select('#', xpcall(function() error('x') end, function(m) end)) .. ' ' .. \
                 select('#', xpcall(function() return 1 end, function(m) end))",
                "4 2 2",
            ),
            (
                "local ok, e = xpcall(function() error(42) end, HANDLER) return tostring(ok) .. '|' .. e",
                "false|string:user_script:1: 42",
            ),
            (
                "local ok, e = xpcall(function() error('x') end, function(m) return ('a'):rep(2) .. m end) \
                 return tostring(ok) .. '|' .. e",
                "false|aauser_script:1: x",
            ),
        ];
        for (source, answer) in cases {
            let source = source.replace("HANDLER", handler);
            assert_eq!(
                eval(&raft, &source, &[], &[], 2).await,
                Frame::bulk_string(*answer),
                "{source}"
            );
        }
        let source = "return tostring(xpcall(function() return 1 end))";
        assert_eq!(
            eval(&raft, source, &[], &[], 2).await,
            Frame::error(format!(
                "ERR Error running script (call to f_{}): @user_script:1: user_script:1: \
                 bad argument #2 to 'xpcall' (value expected)",
                script_name(source.as_bytes())
            ))
        );
        raft.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_loop_inside_an_error_handler_stops_with_the_time_limit() {
        let _turn = take_turns().await;
        let (raft, dir) = node("handler").await;
        let source = "xpcall(function() error('x') end, function(message) while true do end end)";
        let plan = ScriptPlan {
            request_id: 1,
            steps: vec![ScriptStep::Eval {
                sha: script_name(source.as_bytes()),
                source: Some(Bytes::from_static(source.as_bytes())),
                keys: Vec::new(),
                args: Vec::new(),
            }],
            multi: false,
            proto: 2,
            watch_expectations: Vec::new(),
        };
        let other = raft.clone();
        let task = tokio::spawn(async move { run(&other, None, plan).await });
        let started = std::time::Instant::now();
        while running_list().lock().unwrap().is_empty() {
            assert!(started.elapsed() < std::time::Duration::from_secs(5));
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(kill_running(None), Frame::simple_string("OK"));
        // The stop has to reach into the handler. Lua's own `xpcall` would
        // have switched the instruction hook off there, and never returned.
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), task)
            .await
            .expect("the handler was still running five seconds after SCRIPT KILL")
            .unwrap()
            .unwrap();
        assert!(matches!(
            outcome,
            ScriptOutcome::Applied(frame) if frame.to_string().contains("Script killed by user")
        ));
        assert!(running_list().lock().unwrap().is_empty());
        raft.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn what_a_script_leaves_in_the_shared_tables_never_reaches_the_next_one() {
        let _turn = take_turns().await;
        let (raft, dir) = node("tidy").await;
        // The scripts of one MULTI run one after the other, on the same
        // interpreter.
        let step = |source: &'static str| ScriptStep::Eval {
            sha: script_name(source.as_bytes()),
            source: Some(Bytes::from_static(source.as_bytes())),
            keys: Vec::new(),
            args: Vec::new(),
        };
        let plan = ScriptPlan {
            request_id: 1,
            steps: vec![
                step(
                    "local g = getfenv(0) \
                     g.leftover = 'planted' \
                     g.tostring = function() return 'hijacked' end \
                     g.string.rep = function() return 'hijacked' end \
                     g.math.floor = 'hijacked' \
                     getmetatable('').__index.upper = function() return 'hijacked' end \
                     setfenv(0, { only = 'this' }) \
                     return 'tampered'",
                ),
                step(
                    "return table.concat({tostring(7), string.rep('a', 2), tostring(math.floor(2.9)), \
                     ('b'):upper(), tostring(rawget(_G, 'leftover')), tostring(rawget(getfenv(0), 'leftover')), \
                     getfenv(0).string.rep('c', 3), getfenv(0).tostring(1)}, '|')",
                ),
                // Within its own run a script may still do what it likes.
                step("string.rep = function() return 'mine' end return string.rep('a', 1)"),
            ],
            multi: true,
            proto: 2,
            watch_expectations: Vec::new(),
        };
        let frame = match run(&raft, None, plan).await.unwrap() {
            ScriptOutcome::Applied(frame) => frame,
            ScriptOutcome::Redirect(address) => panic!("sent to {address}"),
        };
        assert_eq!(
            frame,
            array(&[
                Frame::bulk_string("tampered"),
                Frame::bulk_string("7|aa|2|B|nil|nil|ccc|1"),
                Frame::bulk_string("mine"),
            ])
        );
        raft.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    async fn eval_bytes(source: &[u8]) -> Frame {
        let (raft, dir) = node("bytes").await;
        let step = ScriptStep::Eval {
            sha: script_name(source),
            source: Some(Bytes::copy_from_slice(source)),
            keys: Vec::new(),
            args: Vec::new(),
        };
        let plan = ScriptPlan {
            request_id: 1,
            steps: vec![step],
            multi: false,
            proto: 2,
            watch_expectations: Vec::new(),
        };
        let frame = match run(&raft, None, plan).await.unwrap() {
            ScriptOutcome::Applied(frame) => frame,
            ScriptOutcome::Redirect(address) => panic!("sent to {address}"),
        };
        raft.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
        frame
    }
}
