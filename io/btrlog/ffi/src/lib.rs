#![allow(non_camel_case_types)]

use std::{
    cell::RefCell,
    collections::VecDeque,
    ffi::{CStr, c_char, c_int, c_void},
    future::Future,
    net::SocketAddr,
    panic::AssertUnwindSafe,
    pin::Pin,
    rc::Rc,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc,
    },
    task::Poll,
    thread::JoinHandle,
    time::{Duration, Instant},
};

use v2::{
    client::{
        ClusterClientView, ClusterUtils, JournalClientState, WalRequestQueue, client_exec, client_rt,
        client_worker::{ClientWorker, GlobalClientState},
        quorum::{JournalDriverConfig, RetrySpec, RetryStatus, bind_retrying_client},
    },
    config::{ClientConfig, ClientThreadConfig, IOConfig},
    node::{cluster::ClusterInfo, health::ClusterHealth},
    runtime::{ExecutorConfig, ThreadRuntime},
    types::message::{JournalRequest, JournalResponse, NodeState},
};

pub const BTRLOG_OK: c_int = 0;
pub const BTRLOG_TIMEOUT: c_int = 1;
pub const BTRLOG_EINVAL: c_int = -1;
pub const BTRLOG_EFAILED: c_int = -2;
pub const BTRLOG_ECLOSED: c_int = -3;

pub const CHUNK_HEADER_SIZE: usize = 24;
pub const CHUNK_MAGIC: u32 = 0x4C52_5442;
const MAX_CHUNK_SIZE: u32 = 60_000;

#[repr(C)]
pub struct btrlog_config {
    pub server_ips: *const *const c_char,
    pub server_count: usize,
    pub self_ip: *const c_char,
    pub server_port: u16,
    pub stripes: u32,
    pub chunk_size: u32,
    pub per_message_timeout_ms: u32,
    pub per_message_retries: u32,
    pub threads: u32,
}

static LAST_ERROR: Mutex<String> = Mutex::new(String::new());

fn set_error(msg: impl Into<String>) {
    let msg = msg.into();
    eprintln!("[btrlog] {msg}");
    if let Ok(mut e) = LAST_ERROR.lock() {
        *e = msg;
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn btrlog_last_error(buf: *mut c_char, len: usize) -> usize {
    let msg = LAST_ERROR.lock().map(|e| e.clone()).unwrap_or_default();
    if !buf.is_null() && len > 0 {
        let n = msg.len().min(len - 1);
        unsafe {
            std::ptr::copy_nonoverlapping(msg.as_ptr(), buf as *mut u8, n);
            *buf.add(n) = 0;
        }
    }
    msg.len()
}

////////////////////////////////////////////////////////////////////////////////
//  Handles

/// The caller's buffer; it must stay valid until its write is durable
struct RawBuf {
    ptr: *const u8,
    len: usize,
}

// SAFETY: the C API requires the buffer to stay valid and unchanged until the
// write is durable, and only the client thread reads it
unsafe impl Send for RawBuf {}

impl RawBuf {
    fn as_slice(&self) -> &[u8] {
        if self.len == 0 { &[] } else { unsafe { std::slice::from_raw_parts(self.ptr, self.len) } }
    }
}

/// commands to one client thread
enum Cmd {
    /// create a new stream with `journals` journals; reply with its id on that thread
    OpenStream { journals: usize, durable: Arc<AtomicU64>, reply: mpsc::Sender<Result<usize, String>> },
    Append { stream: usize, seq: u64, data: RawBuf },
    Close,
}

type CmdSender = Arc<Mutex<Option<mpsc::Sender<Cmd>>>>;

/// state shared by the client and all its streams
struct Shared {
    failed: AtomicBool,
    m: Mutex<()>,
    cv: Condvar,
}

impl Shared {
    fn notify(&self) {
        let _g = self.m.lock();
        self.cv.notify_all();
    }
}

/// one independent log: its own journals, sequence numbers and durability watermark
pub struct btrlog_stream {
    id: usize,
    /// every write of this stream with seq < durable is durable
    durable: Arc<AtomicU64>,
    /// next seq of this stream; held while sending so seq order == channel order
    next_seq: Mutex<u64>,
    /// channel of the client thread that owns this stream
    tx: CmdSender,
    shared: Arc<Shared>,
}

pub struct btrlog_client {
    /// one channel per client thread
    workers: Vec<CmdSender>,
    /// round-robin cursor for placing new streams
    next_worker: AtomicUsize,
    shared: Arc<Shared>,
    /// joins the cluster, runs the client threads, then leaves the cluster
    thread: Mutex<Option<JoinHandle<()>>>,
    shutdown_servers: Arc<AtomicBool>,
    /// stream used by the client-level btrlog_append / btrlog_wait / ...
    default_stream: Box<btrlog_stream>,
}

#[derive(Clone)]
struct Settings {
    servers: Option<Vec<String>>,
    self_ip: Option<String>,
    server_port: u16,
    stripes: usize,
    chunk_size: usize,
    timeout_ms: u64,
    retries: usize,
    threads: usize,
}

fn cstr(p: *const c_char) -> Result<String, String> {
    if p.is_null() {
        return Err("null string".into());
    }
    unsafe { CStr::from_ptr(p) }.to_str().map(|s| s.to_owned()).map_err(|e| e.to_string())
}

fn parse_config(cfg: *const btrlog_config) -> Result<Settings, String> {
    let mut s = Settings {
        servers: None,
        self_ip: None,
        server_port: 3000,
        stripes: 8,
        chunk_size: MAX_CHUNK_SIZE as usize,
        timeout_ms: 30,
        retries: 10,
        threads: 4,
    };
    if cfg.is_null() {
        return Ok(s);
    }
    let c = unsafe { &*cfg };
    if !c.server_ips.is_null() {
        if c.server_count == 0 {
            return Err("server_count must be > 0".into());
        }
        let mut v = Vec::with_capacity(c.server_count);
        for i in 0..c.server_count {
            v.push(cstr(unsafe { *c.server_ips.add(i) })?);
        }
        s.servers = Some(v);
        s.self_ip = Some(cstr(c.self_ip).map_err(|_| "self_ip is required when server_ips is set")?);
    }
    if c.server_port != 0 {
        s.server_port = c.server_port;
    }
    if c.stripes != 0 {
        s.stripes = c.stripes as usize;
    }
    if c.chunk_size != 0 {
        if c.chunk_size as usize <= CHUNK_HEADER_SIZE || c.chunk_size > MAX_CHUNK_SIZE {
            return Err(format!("chunk_size must be in ({CHUNK_HEADER_SIZE}, {MAX_CHUNK_SIZE}]"));
        }
        s.chunk_size = c.chunk_size as usize;
    }
    if c.per_message_timeout_ms != 0 {
        s.timeout_ms = c.per_message_timeout_ms as u64;
    }
    if c.per_message_retries != 0 {
        s.retries = c.per_message_retries as usize;
    }
    if c.threads != 0 {
        s.threads = c.threads as usize;
    }
    Ok(s)
}

////////////////////////////////////////////////////////////////////////////////
//  Client API

#[unsafe(no_mangle)]
pub unsafe extern "C" fn btrlog_open(cfg: *const btrlog_config) -> *mut btrlog_client {
    match std::panic::catch_unwind(|| open_inner(cfg)) {
        Ok(Ok(c)) => Box::into_raw(Box::new(c)),
        Ok(Err(e)) => {
            set_error(e);
            std::ptr::null_mut()
        }
        Err(_) => {
            set_error("panic during btrlog_open");
            std::ptr::null_mut()
        }
    }
}

fn open_inner(cfg: *const btrlog_config) -> Result<btrlog_client, String> {
    let s = parse_config(cfg)?;
    if let (Some(servers), Some(self_ip)) = (&s.servers, &s.self_ip) {
        let n = servers.len();
        unsafe {
            std::env::set_var("JOURNAL_CLUSTER_SIZE", (n + 1).to_string());
            std::env::set_var("JOURNAL_NODE_ID", n.to_string());
            for (i, ip) in servers.iter().enumerate() {
                std::env::set_var(format!("JOURNAL_NODE_IP_{i}"), ip);
            }
            std::env::set_var(format!("JOURNAL_NODE_IP_{n}"), self_ip);
        }
    }
    let shared = Arc::new(Shared { failed: AtomicBool::new(false), m: Mutex::new(()), cv: Condvar::new() });
    let default_durable = Arc::new(AtomicU64::new(0));
    let shutdown_servers = Arc::new(AtomicBool::new(false));
    let threads = s.threads;
    let mut workers: Vec<CmdSender> = Vec::with_capacity(threads);
    let mut receivers = Vec::with_capacity(threads);
    for _ in 0..threads {
        let (tx, rx) = mpsc::channel::<Cmd>();
        workers.push(Arc::new(Mutex::new(Some(tx))));
        receivers.push(Some(rx));
    }
    let (init_tx, init_rx) = mpsc::channel::<Result<(), String>>();
    let thread = {
        let (shared, durable, shutdown) = (shared.clone(), default_durable.clone(), shutdown_servers.clone());
        std::thread::Builder::new()
            .name("btrlog".into())
            .spawn(move || log_thread(s, receivers, init_tx, shared, durable, shutdown))
            .map_err(|e| e.to_string())?
    };
    // every client thread reports once it is ready
    let deadline = Instant::now() + Duration::from_secs(60);
    for _ in 0..threads {
        let err = match init_rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(Ok(())) => continue,
            Ok(Err(e)) => e,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                stop_workers(&workers);
                return Err("timeout while connecting to the BtrLog cluster".into());
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => "BtrLog client thread exited during startup".into(),
        };
        stop_workers(&workers);
        let _ = thread.join();
        return Err(err);
    }
    let default_stream = Box::new(btrlog_stream {
        id: 0,
        durable: default_durable,
        next_seq: Mutex::new(0),
        tx: workers[0].clone(),
        shared: shared.clone(),
    });
    Ok(btrlog_client {
        workers,
        next_worker: AtomicUsize::new(0),
        shared,
        thread: Mutex::new(Some(thread)),
        shutdown_servers,
        default_stream,
    })
}

/// Asks every client thread to finish its queued writes and exit
fn stop_workers(workers: &[CmdSender]) {
    for w in workers {
        if let Ok(mut g) = w.lock() {
            if let Some(tx) = g.take() {
                let _ = tx.send(Cmd::Close);
            }
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn btrlog_close(c: *mut btrlog_client, shutdown_servers: c_int) {
    if c.is_null() {
        return;
    }
    let c = unsafe { Box::from_raw(c) };
    c.shutdown_servers.store(shutdown_servers != 0, Ordering::Release);
    stop_workers(&c.workers);
    if let Ok(mut g) = c.thread.lock() {
        if let Some(t) = g.take() {
            let _ = t.join();
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn btrlog_failed(c: *const btrlog_client) -> c_int {
    if c.is_null() {
        return 1;
    }
    unsafe { &*c }.shared.failed.load(Ordering::Acquire) as c_int
}

// client-level calls operate on the default stream (id 0)
#[unsafe(no_mangle)]
pub unsafe extern "C" fn btrlog_append(c: *mut btrlog_client, data: *const c_void, len: usize, seq_out: *mut u64) -> c_int {
    if c.is_null() {
        return BTRLOG_EINVAL;
    }
    stream_append(&unsafe { &*c }.default_stream, data, len, seq_out)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn btrlog_durable_upto(c: *const btrlog_client) -> u64 {
    if c.is_null() {
        return 0;
    }
    unsafe { &*c }.default_stream.durable.load(Ordering::Acquire)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn btrlog_is_durable(c: *const btrlog_client, seq: u64) -> c_int {
    if c.is_null() {
        return BTRLOG_EINVAL;
    }
    stream_status(&unsafe { &*c }.default_stream, seq)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn btrlog_wait(c: *const btrlog_client, seq: u64, timeout_us: u64) -> c_int {
    if c.is_null() {
        return BTRLOG_EINVAL;
    }
    stream_wait(&unsafe { &*c }.default_stream, seq, timeout_us)
}

////////////////////////////////////////////////////////////////////////////////
//  Stream API

/// Opens an independent stream with `journals` journals (0 = config.stripes).
/// Blocks until its journals are created. NULL on error.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn btrlog_stream_open(c: *mut btrlog_client, journals: u32) -> *mut btrlog_stream {
    if c.is_null() {
        set_error("null client");
        return std::ptr::null_mut();
    }
    let c = unsafe { &*c };
    let durable = Arc::new(AtomicU64::new(0));
    let (reply_tx, reply_rx) = mpsc::channel();
    let worker = &c.workers[c.next_worker.fetch_add(1, Ordering::Relaxed) % c.workers.len()];
    {
        let Ok(g) = worker.lock() else { return std::ptr::null_mut() };
        let Some(tx) = g.as_ref() else {
            set_error("client is closed");
            return std::ptr::null_mut();
        };
        let cmd = Cmd::OpenStream { journals: journals as usize, durable: durable.clone(), reply: reply_tx };
        if tx.send(cmd).is_err() {
            set_error("client thread is gone");
            return std::ptr::null_mut();
        }
    }
    match reply_rx.recv_timeout(Duration::from_secs(60)) {
        Ok(Ok(id)) => Box::into_raw(Box::new(btrlog_stream {
            id,
            durable,
            next_seq: Mutex::new(0),
            tx: worker.clone(),
            shared: c.shared.clone(),
        })),
        Ok(Err(e)) => {
            set_error(e);
            std::ptr::null_mut()
        }
        Err(_) => {
            set_error("timeout or failure while opening stream");
            std::ptr::null_mut()
        }
    }
}

/// Frees the handle. Writes already queued still complete. Its journals stay on the servers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn btrlog_stream_close(s: *mut btrlog_stream) {
    if !s.is_null() {
        drop(unsafe { Box::from_raw(s) });
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn btrlog_stream_append(s: *mut btrlog_stream, data: *const c_void, len: usize, seq_out: *mut u64) -> c_int {
    if s.is_null() {
        return BTRLOG_EINVAL;
    }
    stream_append(unsafe { &*s }, data, len, seq_out)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn btrlog_stream_durable_upto(s: *const btrlog_stream) -> u64 {
    if s.is_null() {
        return 0;
    }
    unsafe { &*s }.durable.load(Ordering::Acquire)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn btrlog_stream_is_durable(s: *const btrlog_stream, seq: u64) -> c_int {
    if s.is_null() {
        return BTRLOG_EINVAL;
    }
    stream_status(unsafe { &*s }, seq)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn btrlog_stream_wait(s: *const btrlog_stream, seq: u64, timeout_us: u64) -> c_int {
    if s.is_null() {
        return BTRLOG_EINVAL;
    }
    stream_wait(unsafe { &*s }, seq, timeout_us)
}

fn stream_append(s: &btrlog_stream, data: *const c_void, len: usize, seq_out: *mut u64) -> c_int {
    if data.is_null() && len > 0 {
        return BTRLOG_EINVAL;
    }
    if s.shared.failed.load(Ordering::Acquire) {
        return BTRLOG_EFAILED;
    }
    let buf = RawBuf { ptr: data as *const u8, len };
    // lock order: stream seq, then channel
    let Ok(mut next) = s.next_seq.lock() else { return BTRLOG_EFAILED };
    let Ok(g) = s.tx.lock() else { return BTRLOG_EFAILED };
    let Some(tx) = g.as_ref() else { return BTRLOG_ECLOSED };
    let seq = *next;
    if tx.send(Cmd::Append { stream: s.id, seq, data: buf }).is_err() {
        return BTRLOG_EFAILED;
    }
    *next += 1;
    if !seq_out.is_null() {
        unsafe { *seq_out = seq };
    }
    BTRLOG_OK
}

fn stream_status(s: &btrlog_stream, seq: u64) -> c_int {
    if seq < s.durable.load(Ordering::Acquire) {
        1
    } else if s.shared.failed.load(Ordering::Acquire) {
        BTRLOG_EFAILED
    } else {
        0
    }
}

fn stream_wait(s: &btrlog_stream, seq: u64, timeout_us: u64) -> c_int {
    let deadline = (timeout_us > 0).then(|| Instant::now() + Duration::from_micros(timeout_us));
    for _ in 0..2000 {
        match stream_status(s, seq) {
            0 => std::hint::spin_loop(),
            r => return if r > 0 { BTRLOG_OK } else { r },
        }
    }
    let Ok(mut g) = s.shared.m.lock() else { return BTRLOG_EFAILED };
    loop {
        match stream_status(s, seq) {
            0 => {}
            r => return if r > 0 { BTRLOG_OK } else { r },
        }
        match deadline {
            None => g = s.shared.cv.wait(g).unwrap(),
            Some(d) => {
                let now = Instant::now();
                if now >= d {
                    return BTRLOG_TIMEOUT;
                }
                g = s.shared.cv.wait_timeout(g, d - now).unwrap().0;
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
//  BtrLog thread

/// shared by all client threads
struct Global {
    client: &'static ClientConfig,
    io: &'static IOConfig,
    cluster: ClusterClientView,
    health: HealthRef,
    s: Settings,
}

#[derive(Clone, Copy)]
struct HealthRef(&'static ClusterHealth);

// SAFETY: ClusterHealth is not Sync (it uses Cells for heartbeat state). The main
// btrlog thread owns it and runs its heartbeats; the client threads only reach it
// through ClientWorker::new, which calls ip(), a read of the immutable ClusterInfo.
unsafe impl Send for HealthRef {}
unsafe impl Sync for HealthRef {}

impl GlobalClientState for &'static Global {
    fn io_config(&self) -> &'static IOConfig {
        self.io
    }
    fn client_config(&self) -> &'static ClientConfig {
        self.client
    }
    fn driver_config(&self) -> JournalDriverConfig {
        JournalDriverConfig {
            io_depth: (self.io.io_depth / 4) as u16,
            open_reads: (self.cluster.node_count() * 2) as u16,
            track_percentiles: false,
            request_sample_rate: 0,
        }
    }
    fn cluster_view(&self) -> &ClusterClientView {
        &self.cluster
    }
    fn cluster_info(&self) -> &ClusterInfo {
        self.health.0.cluster_info()
    }
    fn cluster_health(&self) -> &ClusterHealth {
        self.health.0
    }
    fn cluster_state_retry_spec(&self) -> RetrySpec {
        RetrySpec {
            cluster_size: self.cluster.node_count(),
            required_majority: self.cluster.node_count(),
            retries: self.client.create_journal_message_retries,
            backoff: self.client.retry_backoff_factor,
            maj_timeout: Duration::from_millis(self.client.cluster_state_timeout_ms),
            max_timeout: Duration::from_millis(1000),
            track_stats: false,
        }
    }
    fn journal_creation_retry_spec(&self) -> RetrySpec {
        RetrySpec {
            cluster_size: self.cluster.node_count(),
            required_majority: self.cluster.node_count(),
            retries: self.client.create_journal_message_retries,
            backoff: self.client.retry_backoff_factor,
            maj_timeout: Duration::from_millis(self.client.create_journal_timeout_ms),
            max_timeout: Duration::from_millis(100),
            track_stats: false,
        }
    }
    fn journal_append_retry_spec(&self) -> RetrySpec {
        RetrySpec {
            cluster_size: self.cluster.node_count(),
            required_majority: self.cluster.majority(),
            retries: self.s.retries,
            backoff: self.client.retry_backoff_factor,
            maj_timeout: Duration::from_millis(self.s.timeout_ms),
            max_timeout: Duration::from_millis(self.s.timeout_ms.max(20)),
            track_stats: false,
        }
    }
}

struct Chunk {
    seq: u64,
    data: Vec<u8>,
}

struct PendingWrite {
    seq: u64,
    remaining: usize,
}

type ChunkFuture = Pin<Box<dyn Future<Output = u64>>>;

/// one BtrLog journal
struct Stripe {
    state: Rc<RefCell<JournalClientState>>,
    wal_queue: Rc<WalRequestQueue>,
    queue: VecDeque<Chunk>,
    inflight: Option<ChunkFuture>,
}

/// background-thread state of one stream
struct StreamState {
    stripes: Vec<Stripe>,
    pending: VecDeque<PendingWrite>,
    rr: usize,
    durable: Arc<AtomicU64>,
}

impl StreamState {
    fn is_idle(&self) -> bool {
        self.pending.is_empty()
    }
}

async fn create_stream(
    worker: &ClientWorker<&'static Global>,
    journals: usize,
    durable: Arc<AtomicU64>,
) -> StreamState {
    let mut stripes = Vec::with_capacity(journals);
    for _ in 0..journals {
        let state = worker.create_journal(uuid::Uuid::new_v4()).await;
        stripes.push(Stripe {
            state: Rc::new(RefCell::new(state)),
            wal_queue: Rc::new(WalRequestQueue::new()),
            queue: VecDeque::new(),
            inflight: None,
        });
    }
    StreamState { stripes, pending: VecDeque::new(), rr: 0, durable }
}

async fn yield_once() {
    let mut yielded = false;
    std::future::poll_fn(|_| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            Poll::Pending
        }
    })
    .await
}

fn split_into_chunks(seq: u64, data: &[u8], chunk_size: usize) -> Vec<Chunk> {
    let payload = chunk_size - CHUNK_HEADER_SIZE;
    let count = data.len().div_ceil(payload).max(1);
    (0..count)
        .map(|i| {
            let part = &data[(i * payload).min(data.len())..((i + 1) * payload).min(data.len())];
            let mut buf = Vec::with_capacity(CHUNK_HEADER_SIZE + part.len());
            buf.extend_from_slice(&CHUNK_MAGIC.to_le_bytes());
            buf.extend_from_slice(&1u16.to_le_bytes());
            buf.extend_from_slice(&0u16.to_le_bytes());
            buf.extend_from_slice(&seq.to_le_bytes());
            buf.extend_from_slice(&(i as u32).to_le_bytes());
            buf.extend_from_slice(&(count as u32).to_le_bytes());
            buf.extend_from_slice(part);
            Chunk { seq, data: buf }
        })
        .collect()
}

type Receivers = Arc<Mutex<Vec<Option<mpsc::Receiver<Cmd>>>>>;

/// Main btrlog thread: joins the cluster, runs the client threads until they
/// are closed, then leaves the cluster
fn log_thread(
    s: Settings,
    receivers: Vec<Option<mpsc::Receiver<Cmd>>>,
    init_tx: mpsc::Sender<Result<(), String>>,
    shared: Arc<Shared>,
    default_durable: Arc<AtomicU64>,
    shutdown_servers: Arc<AtomicBool>,
) {
    let mut client_cfg = ClientConfig::from_env();
    client_cfg.server_port = s.server_port;
    let client_cfg: &'static ClientConfig = Box::leak(Box::new(client_cfg));
    let io_cfg: &'static IOConfig = Box::leak(Box::new(IOConfig::from_env()));
    let exec_cfg = ExecutorConfig::from(ClientThreadConfig { client: client_cfg, io: io_cfg, tid: 0 });
    let receivers: Receivers = Arc::new(Mutex::new(receivers));

    let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let (init_tx, shared, receivers) = (init_tx.clone(), shared.clone(), receivers.clone());
        client_rt().with_executor(exec_cfg, move || async move {
            run_client(s, client_cfg, io_cfg, receivers, init_tx, shared, default_durable, shutdown_servers).await;
        })
    }));

    if let Err(e) = result {
        let msg = e
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
            .unwrap_or_else(|| "unknown panic".into());
        set_error(format!("BtrLog client thread failed: {msg}"));
        shared.failed.store(true, Ordering::Release);
        shared.notify();
        let _ = init_tx.send(Err(format!("BtrLog client thread failed: {msg}")));
        // drop the channels of client threads that never started, so calls on
        // them fail at once
        if let Ok(mut r) = receivers.lock() {
            r.clear();
        }
    }
}

async fn run_client(
    s: Settings,
    client_cfg: &'static ClientConfig,
    io_cfg: &'static IOConfig,
    receivers: Receivers,
    init_tx: mpsc::Sender<Result<(), String>>,
    shared: Arc<Shared>,
    default_durable: Arc<AtomicU64>,
    shutdown_servers: Arc<AtomicBool>,
) {
    let health = match ClusterHealth::join_cluster_as_client().await {
        Ok(h) => h,
        Err(e) => {
            let _ = init_tx.send(Err(format!("could not join BtrLog cluster: {e}")));
            return;
        }
    };
    let cluster: ClusterClientView = health.other_logger_ips().map(|ip| SocketAddr::from((ip, s.server_port))).collect();
    health.set_state(NodeState::Ready);
    health.await_all_ready().await;
    let global: &'static Global =
        Box::leak(Box::new(Global { client: client_cfg, io: io_cfg, cluster, health: HealthRef(health), s: s.clone() }));

    // like v2_bench: one executor per client thread, each with its own socket.
    // This thread is client thread 0 (it also runs the heartbeats), so there
    // are s.threads threads in all; stream 0 of thread 0 is the default
    // stream used by btrlog_append().
    let take_rx = move |tid: usize| receivers.lock().ok().and_then(|mut r| r.get_mut(tid).and_then(Option::take));
    let thread0 = client_thread(global, take_rx(0), Some(default_durable), init_tx.clone(), shared.clone());
    if s.threads > 1 {
        let gen_cfg = move |tid| ExecutorConfig::from(ClientThreadConfig { client: client_cfg, io: io_cfg, tid });
        let thread_fn = move |i: usize| client_thread(global, take_rx(i + 1), None, init_tx.clone(), shared.clone());
        let rt = client_rt();
        let others = v2::runtime::threads::spawn_n_scoped_executors(&rt, gen_cfg, s.threads - 1, thread_fn);
        join2(thread0, others).await;
    } else {
        thread0.await;
    }

    if shutdown_servers.load(Ordering::Acquire) {
        if let Ok(client) = bind_retrying_client((health.ip(), 0), global.driver_config()) {
            let _ = client
                .retrying_quorum_send_recv(
                    JournalRequest::Shutdown,
                    &global.cluster_state_retry_spec(),
                    global.cluster.clone(),
                    |msg, _| match msg.request {
                        JournalResponse::ShutdownSucessful => RetryStatus::Ok,
                        JournalResponse::ShutdownCancelled => RetryStatus::Retry,
                        _ => RetryStatus::Abort("unexpected reply to shutdown".into()),
                    },
                )
                .await;
        }
    }
    health.set_state(NodeState::Stopping);
    let _ = health.await_cluster_stopped(Some(Duration::from_millis(200))).await;
}

/// Runs both futures to completion on this thread
async fn join2<A: Future, B: Future>(a: A, b: B) {
    let (mut a, mut b) = (std::pin::pin!(a), std::pin::pin!(b));
    let (mut a_done, mut b_done) = (false, false);
    std::future::poll_fn(|cx| {
        a_done = a_done || a.as_mut().poll(cx).is_ready();
        b_done = b_done || b.as_mut().poll(cx).is_ready();
        if a_done && b_done { Poll::Ready(()) } else { Poll::Pending }
    })
    .await
}

/// Marks the client failed if a client thread panics
struct FailOnPanic(Arc<Shared>);

impl Drop for FailOnPanic {
    fn drop(&mut self) {
        if std::thread::panicking() {
            set_error("BtrLog client thread panicked");
            self.0.failed.store(true, Ordering::Release);
            self.0.notify();
        }
    }
}

/// One client thread: drives the streams placed on it
async fn client_thread(
    global: &'static Global,
    rx: Option<mpsc::Receiver<Cmd>>,
    default_durable: Option<Arc<AtomicU64>>,
    init_tx: mpsc::Sender<Result<(), String>>,
    shared: Arc<Shared>,
) {
    let _fail = FailOnPanic(shared.clone());
    let Some(rx) = rx else {
        let _ = init_tx.send(Err("BtrLog client thread has no channel".into()));
        return;
    };
    let s = &global.s;
    let worker = match ClientWorker::new(global, client_exec()) {
        Ok(w) => Rc::new(w),
        Err(e) => {
            let _ = init_tx.send(Err(format!("could not bind client socket: {e}")));
            return;
        }
    };
    let mut streams: Vec<StreamState> = Vec::new();
    if let Some(durable) = default_durable {
        streams.push(create_stream(&worker, s.stripes, durable).await);
    }
    let _ = init_tx.send(Ok(()));
    drop(init_tx);

    let mut closing = false;
    loop {
        // 1. take commands (block briefly when nothing is in flight)
        let idle = !closing && streams.iter().all(StreamState::is_idle);
        let mut first = if idle {
            match rx.recv_timeout(Duration::from_micros(200)) {
                Ok(c) => Some(c),
                Err(mpsc::RecvTimeoutError::Timeout) => None,
                Err(mpsc::RecvTimeoutError::Disconnected) => Some(Cmd::Close),
            }
        } else {
            None
        };
        while !closing {
            let cmd = match first.take() {
                Some(c) => c,
                None => match rx.try_recv() {
                    Ok(c) => c,
                    Err(mpsc::TryRecvError::Empty) => break,
                    Err(mpsc::TryRecvError::Disconnected) => Cmd::Close,
                },
            };
            match cmd {
                Cmd::OpenStream { journals, durable, reply } => {
                    let n = if journals == 0 { s.stripes } else { journals };
                    streams.push(create_stream(&worker, n, durable).await);
                    let _ = reply.send(Ok(streams.len() - 1));
                }
                Cmd::Append { stream, seq, data } => {
                    let st = &mut streams[stream];
                    let chunks = split_into_chunks(seq, data.as_slice(), s.chunk_size);
                    st.pending.push_back(PendingWrite { seq, remaining: chunks.len() });
                    let n = st.stripes.len();
                    for c in chunks {
                        st.stripes[st.rr % n].queue.push_back(c);
                        st.rr += 1;
                    }
                }
                Cmd::Close => closing = true,
            }
        }

        // 2. drive one in-flight entry per journal, for every stream
        std::future::poll_fn(|cx| {
            for stream in streams.iter_mut() {
                let pending = &mut stream.pending;
                for st in stream.stripes.iter_mut() {
                    loop {
                        if st.inflight.is_none() {
                            let Some(chunk) = st.queue.pop_front() else { break };
                            let (w, state, q) = (worker.clone(), st.state.clone(), st.wal_queue.clone());
                            st.inflight = Some(Box::pin(async move {
                                let mut state = state.borrow_mut();
                                w.add_entry_to_journal(&mut state, &q, &chunk.data).await;
                                chunk.seq
                            }));
                        }
                        match st.inflight.as_mut().unwrap().as_mut().poll(cx) {
                            Poll::Ready(seq) => {
                                st.inflight = None;
                                let front = pending.front().map(|w| w.seq).unwrap_or(0);
                                pending[(seq - front) as usize].remaining -= 1;
                            }
                            Poll::Pending => break,
                        }
                    }
                }
            }
            Poll::Ready(())
        })
        .await;

        // 3. advance each stream's watermark in its own seq order
        let mut any = false;
        for stream in streams.iter_mut() {
            let mut advanced = None;
            while let Some(w) = stream.pending.front() {
                if w.remaining != 0 {
                    break;
                }
                advanced = Some(w.seq);
                stream.pending.pop_front();
            }
            if let Some(seq) = advanced {
                stream.durable.store(seq + 1, Ordering::Release);
                any = true;
            }
        }
        if any {
            shared.notify();
        }

        if closing && streams.iter().all(StreamState::is_idle) {
            break;
        }
        yield_once().await;
    }
}
