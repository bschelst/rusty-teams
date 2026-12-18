//! A local stand-in for the browser on the gateway. The app expects a normal devtools
//! endpoint: GET /json/list and a websocket per page. The gateway gives one pipe for
//! the whole browser. So every page websocket here becomes a flat session on that pipe
//! (Target.attachToTarget with flatten), ids are made unique on the way up and put back
//! on the way down.
//!
//! Only 127.0.0.1, a exact Host header and no Origin header: a web page in a local
//! browser can not reach it (no DNS rebinding, no cross-site websocket). A local
//! process can, the same as with a local browser on its debug port.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;
use futures_util::{SinkExt as _, StreamExt as _};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};

use crate::client::{GatewayError, Pipe};
use crate::ua::{Agent, Plan};

/// one devtools message at most, a big screenshot still fits
const MAX_MESSAGE: usize = 128 << 20;
const MAX_HEAD: usize = 16 * 1024;
const HEAD_TIMEOUT: Duration = Duration::from_secs(10);
const CALL_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_TARGET_ID: usize = 64;
/// new link after the sign in button: tries and the wait before each
const SIGN_IN_TRIES: u32 = 4;
const SIGN_IN_GAP: Duration = Duration::from_secs(2);
/// a teams document the teams service worker does not serve, to remove the worker from
const WORKER_FREE_URL: &str = "https://teams.cloud.microsoft/robots.txt";
const WORKER_FREE_WAIT: Duration = Duration::from_secs(10);
const WORKER_FREE_POLL: Duration = Duration::from_millis(500);
/// the longest a heal holds back navigations of the app, also when it hangs
const HEAL_HOLD: Duration = Duration::from_secs(20);

/// Opens a new signed-in pipe to the gateway.
pub type Connector =
    Arc<dyn Fn() -> BoxFuture<'static, Result<Box<dyn Pipe>, GatewayError>> + Send + Sync>;

/// The local endpoint. Dropping it stops the listener; open pipes end with it.
pub struct Shim {
    port: u16,
    hub: Arc<Hub>,
    task: JoinHandle<()>,
}

impl Shim {
    /// Call inside a tokio runtime (`Handle::enter`), the listener runs on it.
    pub fn start(connect: Connector) -> io::Result<Shim> {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0))?;
        listener.set_nonblocking(true)?;
        let listener = TcpListener::from_std(listener)?;
        let port = listener.local_addr()?.port();
        let hub = Arc::new(Hub {
            connect,
            port,
            link: tokio::sync::Mutex::new(None),
        });
        let accepting = hub.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((conn, _)) = listener.accept().await else {
                    continue;
                };
                let hub = accepting.clone();
                tokio::spawn(async move {
                    if let Err(error) = handle(hub, conn).await {
                        log::debug!("gateway shim: {error}");
                    }
                });
            }
        });
        Ok(Shim { port, hub, task })
    }

    /// Teams again in every gateway page that is on teams, without teams' service worker.
    /// A worker that runs without the override can keep serving the unsupported-browser
    /// page on the normal url, or no page at all. The number of pages it did.
    /// A page on the microsoft sign-in is never touched, the user may be signing in there.
    pub fn heal(&self) -> impl Future<Output = Result<usize, String>> + Send + 'static {
        let hub = self.hub.clone();
        async move { heal(hub.link().await?).await }
    }

    /// The heal plus teams' dead sign-in removed, so teams goes to the microsoft sign-in.
    /// Only for the sign in button, when the heal alone left teams on /v2/.
    pub fn heal_signed_out(&self) -> impl Future<Output = Result<usize, String>> + Send + 'static {
        let hub = self.hub.clone();
        async move { heal_pages(hub.link().await?, true).await }
    }

    /// The sign in button when the phone page is on the microsoft sign-in. The link is
    /// opened again: the gateway shows its "Microsoft wants a sign-in" notification only
    /// on a new hello, and loads teams again in a fresh sign-in. A link that lives on
    /// after the daily timeout gave no sign on the phone at all.
    pub fn sign_in_again(&self) -> impl Future<Output = Result<(), String>> + Send + 'static {
        let hub = self.hub.clone();
        async move {
            crate::client::want_sign_in_window(true);
            let old = hub.link.lock().await.take();
            if let Some(old) = old {
                old.close();
            }
            let mut last = String::new();
            for _ in 0..SIGN_IN_TRIES {
                // the gateway keeps the place busy till it saw the old pipe go
                tokio::time::sleep(SIGN_IN_GAP).await;
                match hub.link().await {
                    Ok(_) => return Ok(()),
                    Err(error) => last = error,
                }
            }
            Err(last)
        }
    }

    /// True when the gateway browser has a page on the microsoft sign-in, and no page on
    /// teams. None when the gateway is not reached.
    pub fn on_sign_in(&self) -> impl Future<Output = Option<bool>> + Send + 'static {
        let hub = self.hub.clone();
        async move {
            let link = hub.link().await.ok()?;
            let state = link.state.lock().expect("gateway state");
            Some(teams_pages(&state.targets).is_empty() && sign_in_page(&state.targets))
        }
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    /// For `session::CdpTransport::new`.
    pub fn endpoint(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }
}

impl Drop for Shim {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Hub {
    connect: Connector,
    port: u16,
    // a tokio mutex: one connect at the time, the others wait for it
    link: tokio::sync::Mutex<Option<Arc<Link>>>,
}

impl Hub {
    /// The live pipe, connected when there is none (first use, or the gateway dropped).
    async fn link(&self) -> Result<Arc<Link>, String> {
        let mut slot = self.link.lock().await;
        if let Some(link) = slot.as_ref().filter(|l| !l.closed.load(Ordering::Acquire)) {
            return Ok(link.clone());
        }
        let pipe = (self.connect)().await.map_err(|e| e.to_string())?;
        let link = Link::start(pipe);
        link.call("Target.setDiscoverTargets", json!({ "discover": true }))
            .await?;
        let version = link.call("Browser.getVersion", json!({})).await?;
        let agent = version
            .pointer("/result/userAgent")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let plan = Plan::for_browser(agent);
        // a android WebView (the phone gateway) has no Storage domain
        let webview = agent.contains("Android");
        if plan.is_some() {
            log::info!("gateway browser is mobile, the session shows chrome on a android tablet");
        }
        let found = link.call("Target.getTargets", json!({})).await?;
        let mut jobs = Vec::new();
        {
            let mut state = link.state.lock().expect("gateway state");
            state.plan = plan.map(Arc::new);
            state.webview = webview;
            let infos = found
                .pointer("/result/targetInfos")
                .and_then(Value::as_array);
            for info in infos.into_iter().flatten() {
                state.remember(info);
            }
            // the empty page first: open_start sets it up, so no steer job for it
            if let Some(blank) = state.take_blank_page() {
                tokio::spawn(open_start(link.clone(), blank));
            }
            for info in infos.into_iter().flatten() {
                jobs.extend(state.steer_job(info));
                // after a restart the phone page can be on the error page already
                if let Some(target) = maybe_error_page(info) {
                    tokio::spawn(check_error_page(link.clone(), target));
                }
            }
        }
        for job in jobs {
            tokio::spawn(steer(link.clone(), job));
        }
        if webview {
            tokio::spawn(watch_stuck(link.clone()));
        }
        *slot = Some(link.clone());
        Ok(link)
    }
}

enum Waiter {
    /// a page websocket, with the id it used
    Client {
        tx: mpsc::UnboundedSender<String>,
        id: Value,
    },
    Internal(oneshot::Sender<Value>),
}

#[derive(Default)]
struct LinkState {
    next_id: u64,
    pending: HashMap<u64, Waiter>,
    sessions: HashMap<String, mpsc::UnboundedSender<String>>,
    targets: BTreeMap<String, Value>,
    /// set on a mobile gateway browser only
    plan: Option<Arc<Plan>>,
    webview: bool,
    steered: HashMap<String, Steer>,
    /// teams was opened in a empty page once on this link
    opened_start: bool,
    /// how often a page was sent back to teams after the unsupported-browser page
    rescues: HashMap<String, u8>,
    /// last time a page on chrome's error page was sent back to teams
    error_heal: Option<Instant>,
    /// a heal runs till then: navigations of the app wait
    heal_until: Option<Instant>,
    /// heals that run now, the hold ends only when the last one is done
    heals: u32,
    /// a page was on the microsoft sign-in on this link. Teams after that is a real
    /// sign in, teams alone is not (after AADSTS70045 teams stays on /v2/)
    saw_sign_in: bool,
    /// last reload of the app that went through, per page target (phone only)
    app_reloads: HashMap<String, Instant>,
}

/// The user agent of one page target, through a session of the shim itself.
#[derive(Default)]
struct Steer {
    session: Option<String>,
    agent: Option<Agent>,
    /// the desktop page script is in this session
    script: bool,
}

struct Job {
    target: String,
    agent: Agent,
    reload: bool,
    session: Option<String>,
}

/// Teams sends a phone to this page. Tried again at most this often per page, after that
/// it stays so the user sees it.
const UNSUPPORTED_PATH: &str = "/unsupported-browser";
const MAX_RESCUES: u8 = 2;
/// the title of that page, also when a worker serves it on /v2/ (english, the page
/// only exists so)
const UNSUPPORTED_TITLE: &str = "Unsupported Browser";
/// A page script that fails like this runs in chrome's "web page not available" page:
/// that has no origin so storage is closed. Teams can not come back by it self then.
const ERROR_PAGE_MARK: &str = "Access is denied for this document";
/// at most this often a page on the error page is sent back to teams
const ERROR_HEAL_GAP: Duration = Duration::from_secs(60);
/// On the phone a reload of teams is a full start of 250 MB in a renderer that swaps.
/// The app reloads on every 401 (presence gave 128 of them on one day) and that kept
/// the page busy all the time. So at most one reload of a teams page per this time.
const APP_RELOAD_GAP: Duration = Duration::from_secs(15 * 60);

/// The answer of a page script that ran in chrome's error page in stead of in teams.
fn ran_in_error_page(answer: &Value) -> bool {
    answer
        .pointer("/result/exceptionDetails")
        .is_some_and(|details| details.to_string().contains(ERROR_PAGE_MARK))
}

impl LinkState {
    /// Whether a reload of the app for `target` is held back on the phone. Only a page
    /// that is on teams already: a blank page or the sign-in always gets its navigation.
    fn app_reload_held(&mut self, target: &str, now: Instant) -> bool {
        let on_teams = self
            .targets
            .get(target)
            .and_then(|info| info.get("url"))
            .and_then(Value::as_str)
            .and_then(crate::ua::agent_for)
            == Some(Agent::Desktop);
        if !self.webview || !on_teams {
            return false;
        }
        let recent = self
            .app_reloads
            .get(target)
            .is_some_and(|last| now.saturating_duration_since(*last) < APP_RELOAD_GAP);
        if !recent {
            self.app_reloads.insert(target.to_owned(), now);
        }
        recent
    }

    fn healing(&self, now: Instant) -> bool {
        self.heal_until.is_some_and(|until| now < until)
    }

    /// a heal of the button, a error page and a rescue can run at the same time,
    /// the first one done must not end the hold of the others
    fn heal_started(&mut self, now: Instant) {
        self.heals += 1;
        let until = now + HEAL_HOLD;
        self.heal_until = Some(self.heal_until.map_or(until, |old| old.max(until)));
    }

    fn heal_done(&mut self) {
        self.heals = self.heals.saturating_sub(1);
        if self.heals == 0 {
            self.heal_until = None;
        }
    }

    /// True when teams on screen means signed in: the sign-in page came before it.
    fn signed_in_by(&mut self, info: &Value) -> bool {
        if sign_in_target(info) {
            self.saw_sign_in = true;
            // after a sign in the app must reload teams at once, the gap starts over
            self.app_reloads.clear();
            return false;
        }
        if teams_loaded(info) && self.saw_sign_in {
            self.saw_sign_in = false;
            return true;
        }
        false
    }

    /// True when the error page may be healed now, and remembers it.
    fn error_heal_due(&mut self, now: Instant) -> bool {
        if self
            .error_heal
            .is_some_and(|at| now.saturating_duration_since(at) < ERROR_HEAL_GAP)
        {
            return false;
        }
        self.error_heal = Some(now);
        true
    }

    /// The gateway browser starts empty on the phone and the app only looks for a open
    /// teams tab: a page when no page is on teams or sign-in yet.
    /// The empty page to open teams in, once per link: the phone may make its page only
    /// after the connect.
    fn take_blank_page(&mut self) -> Option<String> {
        if self.opened_start {
            return None;
        }
        let page = self.blank_page()?;
        self.opened_start = true;
        if self.plan.is_some() {
            self.steered.entry(page.clone()).or_default().agent = Some(Agent::Desktop);
        }
        Some(page)
    }

    fn blank_page(&self) -> Option<String> {
        let pages: Vec<(&String, &Value)> = self
            .targets
            .iter()
            .filter(|(_, info)| info.get("type").and_then(Value::as_str) == Some("page"))
            .collect();
        let busy = pages.iter().any(|(_, info)| {
            info.get("url")
                .and_then(Value::as_str)
                .and_then(crate::ua::agent_for)
                .is_some()
        });
        if busy {
            return None;
        }
        pages.first().map(|(id, _)| (*id).clone())
    }
    /// A page that is not desktop chrome yet. One that already shows teams or the
    /// sign-in was loaded as a phone, it gets a reload.
    fn steer_job(&mut self, info: &Value) -> Option<Job> {
        self.plan.as_ref()?;
        // workers stay as they are: the phone gateway never answers a override for them,
        // the rescue after the unsupported page covers the service worker
        if info.get("type").and_then(Value::as_str) != Some("page") {
            return None;
        }
        let target = info.get("targetId").and_then(Value::as_str)?;
        let steer = self.steered.entry(target.to_owned()).or_default();
        if steer.agent.is_some() {
            return None;
        }
        steer.agent = Some(Agent::Desktop);
        let reload = info
            .get("url")
            .and_then(Value::as_str)
            .and_then(crate::ua::agent_for)
            .is_some();
        Some(Job {
            target: target.to_owned(),
            agent: Agent::Desktop,
            reload,
            session: steer.session.clone(),
        })
    }

    /// A page that just landed on teams' unsupported-browser page while the session
    /// should look like a desktop: its target and session, to open teams again.
    fn rescue_job(&mut self, info: &Value) -> Option<(String, String)> {
        self.plan.as_ref()?;
        if !unsupported_page(info) {
            return None;
        }
        let target = info.get("targetId").and_then(Value::as_str)?;
        let session = self.steered.get(target)?.session.clone()?;
        let count = self.rescues.entry(target.to_owned()).or_default();
        if *count >= MAX_RESCUES {
            return None;
        }
        *count += 1;
        Some((target.to_owned(), session))
    }

    fn id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }

    fn remember(&mut self, info: &Value) {
        if let Some(id) = info.get("targetId").and_then(Value::as_str) {
            let url = info.get("url").and_then(Value::as_str).unwrap_or_default();
            let before = self
                .targets
                .get(id)
                .and_then(|old| old.get("url"))
                .and_then(Value::as_str);
            if before != Some(url)
                && let Some(place) = page_place(url)
            {
                log::info!("gateway: page now on {place}");
            }
            self.targets.insert(id.to_owned(), info.clone());
        }
    }
}

/// Host and path of a page url for the log, without query or fragment: those can carry
/// sign-in codes. Only the isMobile mark of the unsupported page is kept, that one tells
/// why teams turned the browser away.
fn page_place(url: &str) -> Option<String> {
    let parsed = url::Url::parse(url).ok()?;
    let host = parsed.host_str()?;
    let mobile = if parsed
        .fragment()
        .is_some_and(|f| f.contains("isMobile=true"))
    {
        " (isMobile=true)"
    } else {
        ""
    };
    Some(format!("{host}{}{mobile}", parsed.path()))
}

struct Link {
    out: mpsc::UnboundedSender<Vec<u8>>,
    state: Mutex<LinkState>,
    closed: AtomicBool,
    /// ends the writer, so the pipe really goes and the gateway frees the place
    stop: Arc<tokio::sync::Notify>,
}

impl Link {
    fn start(pipe: Box<dyn Pipe>) -> Arc<Link> {
        let (read, mut write) = tokio::io::split(pipe);
        let (out, mut out_rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let stop = Arc::new(tokio::sync::Notify::new());
        let link = Arc::new(Link {
            out,
            state: Mutex::new(LinkState::default()),
            closed: AtomicBool::new(false),
            stop: stop.clone(),
        });
        tokio::spawn(async move {
            loop {
                let mut frame = tokio::select! {
                    frame = out_rx.recv() => match frame {
                        Some(frame) => frame,
                        None => break,
                    },
                    () = stop.notified() => break,
                };
                frame.push(0);
                if write.write_all(&frame).await.is_err() || write.flush().await.is_err() {
                    break;
                }
            }
            let _ = write.shutdown().await;
        });
        let reader = link.clone();
        tokio::spawn(async move {
            let mut buffered = tokio::io::BufReader::with_capacity(64 * 1024, read);
            let mut buf = Vec::new();
            loop {
                if buf.capacity() > 1 << 20 {
                    buf = Vec::new();
                }
                buf.clear();
                let mut limited = (&mut buffered).take(MAX_MESSAGE as u64 + 1);
                match limited.read_until(0, &mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
                if buf.pop() != Some(0) {
                    // too big or cut off, a stream has no way back in step
                    log::warn!("gateway pipe out of step, closed");
                    break;
                }
                Link::dispatch(&reader, &buf);
            }
            reader.close();
        });
        link
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        // notify_one keeps the permit when the writer is just busy with a frame
        self.stop.notify_one();
        let mut state = self.state.lock().expect("gateway state");
        // dropping the senders ends every page websocket and internal call
        state.sessions.clear();
        state.pending.clear();
        state.targets.clear();
        state.steered.clear();
        state.rescues.clear();
    }

    fn dispatch(self: &Arc<Self>, raw: &[u8]) {
        let Ok(mut msg) = serde_json::from_slice::<Value>(raw) else {
            return;
        };
        let Some(object) = msg.as_object_mut() else {
            return;
        };
        let mut state = self.state.lock().expect("gateway state");
        if !object.contains_key("method") {
            let Some(id) = object.get("id").and_then(Value::as_u64) else {
                return;
            };
            match state.pending.remove(&id) {
                Some(Waiter::Client { tx, id }) => {
                    if ran_in_error_page(&Value::Object(object.clone()))
                        && state.error_heal_due(Instant::now())
                    {
                        tokio::spawn(heal_error_page(self.clone()));
                    }
                    object.insert("id".into(), id);
                    object.remove("sessionId");
                    let _ = tx.send(msg.to_string());
                }
                Some(Waiter::Internal(tx)) => {
                    let _ = tx.send(msg);
                }
                None => {}
            }
            return;
        }
        if let Some(session) = object.remove("sessionId") {
            if let Some(tx) = session.as_str().and_then(|s| state.sessions.get(s)) {
                let _ = tx.send(msg.to_string());
            }
            return;
        }
        let method = object
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let params = object.get("params").cloned().unwrap_or(Value::Null);
        match method.as_str() {
            "Target.targetCreated" | "Target.targetInfoChanged" => {
                if let Some(info) = params.get("targetInfo") {
                    state.remember(info);
                    if let Some(blank) = state.take_blank_page() {
                        tokio::spawn(open_start(self.clone(), blank));
                    }
                    if let Some(job) = state.steer_job(info) {
                        tokio::spawn(steer(self.clone(), job));
                    }
                    if let Some((target, session)) = state.rescue_job(info) {
                        tokio::spawn(rescue(self.clone(), target, session));
                    }
                    if let Some(target) = maybe_error_page(info) {
                        tokio::spawn(check_error_page(self.clone(), target));
                    }
                    // signed in again: later connects hidden, no sign-in notification.
                    // teams alone is no proof, it stays on /v2/ with a dead token to
                    if state.signed_in_by(info) {
                        crate::client::want_sign_in_window(false);
                    }
                }
            }
            "Target.targetDestroyed" => {
                if let Some(id) = params.get("targetId").and_then(Value::as_str) {
                    state.targets.remove(id);
                    state.steered.remove(id);
                    state.rescues.remove(id);
                }
            }
            "Target.detachedFromTarget" => {
                if let Some(id) = params.get("sessionId").and_then(Value::as_str) {
                    state.sessions.remove(id);
                }
            }
            _ => {}
        }
    }

    fn send(&self, msg: &Value) -> Result<(), String> {
        self.out
            .send(msg.to_string().into_bytes())
            .map_err(|_| "gateway pipe closed".to_owned())
    }

    /// A call of the shim itself on browser level.
    async fn call(&self, method: &str, params: Value) -> Result<Value, String> {
        self.call_in(None, method, params).await
    }

    /// A call of the shim itself, on browser level or in a own session.
    async fn call_in(
        &self,
        session: Option<&str>,
        method: &str,
        params: Value,
    ) -> Result<Value, String> {
        let (tx, rx) = oneshot::channel();
        let id = {
            let mut state = self.state.lock().expect("gateway state");
            let id = state.id();
            state.pending.insert(id, Waiter::Internal(tx));
            id
        };
        let mut msg = json!({ "id": id, "method": method, "params": params });
        if let Some(session) = session {
            msg["sessionId"] = session.into();
        }
        self.send(&msg)?;
        let answer = tokio::time::timeout(CALL_TIMEOUT, rx)
            .await
            .map_err(|_| format!("{method}: no answer from the gateway"))?
            .map_err(|_| "gateway pipe closed".to_owned())?;
        if let Some(error) = answer.get("error") {
            return Err(format!("{method}: {error}"));
        }
        Ok(answer)
    }

    /// A command of a page websocket: a own id up, its session on it.
    fn forward(
        &self,
        text: &str,
        session: &str,
        target: &str,
        tx: &mpsc::UnboundedSender<String>,
    ) -> Result<(), String> {
        let mut msg: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let object = msg.as_object_mut().ok_or("not a devtools command")?;
        let their_id = object.remove("id").ok_or("a devtools command without id")?;
        let (webview, healing) = {
            let state = self.state.lock().expect("gateway state");
            (state.webview, state.healing(Instant::now()))
        };
        if webview {
            webview_cookies(object);
        }
        // during the heal the app saw robots.txt as a parked tab and sent it to teams,
        // so the broken worker came back before it was removed. Held back, answered ok
        let method = object.get("method").and_then(Value::as_str);
        if healing && matches!(method, Some("Page.navigate" | "Page.reload")) {
            log::info!(
                "gateway: {} of the app held back during the heal",
                method.unwrap_or_default()
            );
            let answer = json!({ "id": their_id, "result": {} });
            let _ = tx.send(answer.to_string());
            return Ok(());
        }
        let reload = matches!(method, Some("Page.navigate" | "Page.reload"));
        if reload
            && self
                .state
                .lock()
                .expect("gateway state")
                .app_reload_held(target, Instant::now())
        {
            log::info!(
                "gateway: reload of the app held back, teams on the phone was reloaded short ago"
            );
            let answer = json!({ "id": their_id, "result": {} });
            let _ = tx.send(answer.to_string());
            return Ok(());
        }
        let id = {
            let mut state = self.state.lock().expect("gateway state");
            let id = state.id();
            state.pending.insert(
                id,
                Waiter::Client {
                    tx: tx.clone(),
                    id: their_id,
                },
            );
            id
        };
        object.insert("id".into(), id.into());
        object.insert("sessionId".into(), session.into());
        self.send(&msg)
    }

    fn page_list(&self, port: u16) -> Value {
        let state = self.state.lock().expect("gateway state");
        let pages: Vec<Value> = state
            .targets
            .iter()
            .filter(|(id, _)| valid_target_id(id))
            .map(|(id, info)| {
                json!({
                    "id": id,
                    "type": info.get("type").cloned().unwrap_or(Value::Null),
                    "title": info.get("title").cloned().unwrap_or(Value::Null),
                    "url": info.get("url").cloned().unwrap_or(Value::Null),
                    "webSocketDebuggerUrl": format!("ws://127.0.0.1:{port}/devtools/page/{id}"),
                })
            })
            .collect();
        Value::Array(pages)
    }
}

fn valid_target_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= MAX_TARGET_ID && id.bytes().all(|b| b.is_ascii_alphanumeric())
}

struct Request {
    path: String,
    headers: HashMap<String, String>,
    /// bytes after the head, belong to the websocket
    rest: Vec<u8>,
}

async fn read_head(conn: &mut TcpStream) -> io::Result<Request> {
    let mut buf = Vec::with_capacity(1024);
    let end = loop {
        if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break end;
        }
        if buf.len() > MAX_HEAD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "request head too big",
            ));
        }
        let mut chunk = [0u8; 2048];
        let n = conn.read(&mut chunk).await?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    parse_head(&buf[..end], buf[end + 4..].to_vec())
}

fn parse_head(head: &[u8], rest: Vec<u8>) -> io::Result<Request> {
    let bad = |what: &str| io::Error::new(io::ErrorKind::InvalidData, what.to_owned());
    let text = std::str::from_utf8(head).map_err(|_| bad("head not utf-8"))?;
    let mut lines = text.split("\r\n");
    let mut first = lines.next().unwrap_or_default().split(' ');
    if first.next() != Some("GET") {
        return Err(bad("only GET"));
    }
    let path = first.next().ok_or_else(|| bad("no path"))?.to_owned();
    let headers = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_owned()))
        .collect();
    Ok(Request {
        path,
        headers,
        rest,
    })
}

/// Only a local client of the app: the exact host, no browser origin.
fn allowed(request: &Request, port: u16) -> bool {
    let host_ok = request
        .headers
        .get("host")
        .is_some_and(|h| *h == format!("127.0.0.1:{port}") || *h == format!("localhost:{port}"));
    host_ok && !request.headers.contains_key("origin")
}

async fn respond(conn: &mut TcpStream, status: &str, body: &str) -> io::Result<()> {
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    conn.write_all(head.as_bytes()).await?;
    conn.write_all(body.as_bytes()).await?;
    conn.shutdown().await
}

async fn handle(hub: Arc<Hub>, mut conn: TcpStream) -> io::Result<()> {
    let request = tokio::time::timeout(HEAD_TIMEOUT, read_head(&mut conn))
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
    if !allowed(&request, hub.port) {
        return respond(&mut conn, "403 Forbidden", "{}").await;
    }
    let path = request
        .path
        .split('?')
        .next()
        .unwrap_or_default()
        .to_owned();
    match path.as_str() {
        "/json" | "/json/list" => match hub.link().await {
            Ok(link) => respond(&mut conn, "200 OK", &link.page_list(hub.port).to_string()).await,
            Err(error) => {
                log::warn!("gateway: {error}");
                respond(
                    &mut conn,
                    "502 Bad Gateway",
                    &json!({ "error": error }).to_string(),
                )
                .await
            }
        },
        "/json/version" => {
            let body = json!({ "Browser": "kopermail-gateway", "Protocol-Version": "1.3" });
            respond(&mut conn, "200 OK", &body.to_string()).await
        }
        _ => match path.strip_prefix("/devtools/page/") {
            Some(id) if valid_target_id(id) => page_socket(hub, conn, request, id.to_owned()).await,
            _ => respond(&mut conn, "404 Not Found", "{}").await,
        },
    }
}

async fn page_socket(
    hub: Arc<Hub>,
    mut conn: TcpStream,
    request: Request,
    target: String,
) -> io::Result<()> {
    let upgrade = request
        .headers
        .get("upgrade")
        .is_some_and(|u| u.eq_ignore_ascii_case("websocket"));
    let Some(key) = request.headers.get("sec-websocket-key").filter(|_| upgrade) else {
        return respond(&mut conn, "400 Bad Request", "{}").await;
    };
    let link = match hub.link().await {
        Ok(link) => link,
        Err(error) => {
            return respond(
                &mut conn,
                "502 Bad Gateway",
                &json!({ "error": error }).to_string(),
            )
            .await;
        }
    };
    let attached = link
        .call(
            "Target.attachToTarget",
            json!({ "targetId": target, "flatten": true }),
        )
        .await;
    let session = match attached
        .as_ref()
        .ok()
        .and_then(|a| a.pointer("/result/sessionId"))
        .and_then(Value::as_str)
    {
        Some(session) => session.to_owned(),
        None => {
            log::warn!("gateway: attach to {target} failed: {attached:?}");
            return respond(&mut conn, "404 Not Found", "{}").await;
        }
    };
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    link.state
        .lock()
        .expect("gateway state")
        .sessions
        .insert(session.clone(), tx.clone());
    // only the link keeps strong senders: when the pipe closes, rx ends
    let tx = tx.downgrade();

    let accept = derive_accept_key(key.as_bytes());
    let head = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    conn.write_all(head.as_bytes()).await?;
    let config = WebSocketConfig::default()
        .max_message_size(Some(MAX_MESSAGE))
        .max_frame_size(Some(MAX_MESSAGE));
    let mut socket =
        WebSocketStream::from_partially_read(conn, request.rest, Role::Server, Some(config)).await;
    loop {
        tokio::select! {
            incoming = socket.next() => match incoming {
                Some(Ok(Message::Text(text))) => {
                    let Some(strong) = tx.upgrade() else { break };
                    if let Err(error) = link.forward(&text, &session, &target, &strong) {
                        log::debug!("gateway: dropped a command: {error}");
                    }
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                Some(Ok(_)) => {}
            },
            outgoing = rx.recv() => match outgoing {
                Some(text) => {
                    if socket.send(Message::Text(text.into())).await.is_err() {
                        break;
                    }
                }
                // the gateway pipe is gone
                None => break,
            },
        }
    }
    link.state
        .lock()
        .expect("gateway state")
        .sessions
        .remove(&session);
    let _ = socket.close(None).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncRead, AsyncWrite};

    const DESKTOP: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36 Edg/131.0.0.0";
    const PHONE: &str = "Mozilla/5.0 (Linux; Android 16; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/133.0.6943.137 Mobile Safari/537.36";

    type Seen = Arc<Mutex<Vec<Value>>>;

    fn phone_with(url: &str) -> LinkState {
        let mut state = LinkState {
            webview: true,
            ..LinkState::default()
        };
        state
            .targets
            .insert("T1".into(), json!({"type": "page", "url": url}));
        state
    }

    #[test]
    fn a_teams_page_on_the_phone_gets_one_app_reload_per_gap() {
        let now = Instant::now();
        let mut state = phone_with("https://teams.cloud.microsoft/v2/");
        assert!(!state.app_reload_held("T1", now));
        assert!(state.app_reload_held("T1", now + Duration::from_secs(60)));
        assert!(!state.app_reload_held("T1", now + APP_RELOAD_GAP));
    }

    #[test]
    fn a_blank_or_sign_in_page_and_the_desktop_are_never_held() {
        let now = Instant::now();
        for url in [
            "about:blank",
            "https://login.microsoftonline.com/common/oauth2",
        ] {
            let mut state = phone_with(url);
            assert!(!state.app_reload_held("T1", now));
            assert!(!state.app_reload_held("T1", now));
        }
        let mut desktop = phone_with("https://teams.cloud.microsoft/v2/");
        desktop.webview = false;
        assert!(!desktop.app_reload_held("T1", now));
        assert!(!desktop.app_reload_held("T1", now));
    }

    #[test]
    fn the_sign_in_page_starts_the_reload_gap_over() {
        let now = Instant::now();
        let mut state = phone_with("https://teams.cloud.microsoft/v2/");
        assert!(!state.app_reload_held("T1", now));
        state.signed_in_by(
            &json!({"type": "page", "url": "https://login.microsoftonline.com/common/oauth2"}),
        );
        assert!(!state.app_reload_held("T1", now));
    }

    #[test]
    fn teams_alone_is_no_sign_in_only_after_the_sign_in_page() {
        let teams = json!({"type": "page", "url": "https://teams.cloud.microsoft/v2/", "title": "Microsoft Teams"});
        let login = json!({"type": "page", "url": "https://login.microsoftonline.com/common/oauth2/v2.0/authorize", "title": "Sign in"});
        let mut state = LinkState::default();
        assert!(
            !state.signed_in_by(&teams),
            "stuck on /v2/ is not signed in"
        );
        assert!(!state.signed_in_by(&login));
        assert!(state.signed_in_by(&teams));
        assert!(!state.signed_in_by(&teams), "once per sign in");
    }

    #[test]
    fn the_hold_lasts_till_the_last_heal_is_done() {
        let now = Instant::now();
        let mut state = LinkState::default();
        state.heal_started(now);
        state.heal_started(now);
        state.heal_done();
        assert!(state.healing(now), "the other heal still runs");
        state.heal_done();
        assert!(!state.healing(now));
    }

    #[test]
    fn the_dead_sign_in_is_only_removed_on_the_teams_origin() {
        assert_eq!(teams_origin(), "https://teams.cloud.microsoft");
        let script = FORGET_SIGN_IN.replace("__ORIGIN__", teams_origin());
        assert!(script.contains("location.origin !== 'https://teams.cloud.microsoft'"));
        // the same marks fetch.js reads the msal cache by
        assert!(script.contains("credentialType") && script.contains("e.nonce"));
        // all of teams' own auth state, else teams stays on its cached chats
        assert!(script.contains("k.startsWith('tmp.auth.v1.')"));
    }

    #[test]
    fn a_webview_error_page_on_teams_is_checked() {
        let id = "8AF135215EEBCADE94E37B352143E883";
        let info = |url: &str, title: &str| json!({ "targetId": id, "type": "page", "url": url, "title": title });
        // what the phone showed: the teams url as title, the error page inside
        let broken = info(crate::START_URL, "teams.cloud.microsoft/v2/");
        assert_eq!(maybe_error_page(&broken).as_deref(), Some(id));
        assert!(maybe_error_page(&info(crate::START_URL, "Chat | Microsoft Teams")).is_none());
        let sign_in = info(
            "https://login.microsoftonline.com/common/oauth2/v2.0/authorize",
            "x",
        );
        assert!(maybe_error_page(&sign_in).is_none());
        assert!(teams_loaded(&info(
            crate::START_URL,
            "Chat | Microsoft Teams"
        )));
        assert!(!teams_loaded(&broken) && !teams_loaded(&sign_in));

        let href = |value: &str| json!({ "result": { "result": { "value": value } } });
        assert!(is_error_address(&href("chrome-error://chromewebdata/")));
        assert!(!is_error_address(&href(crate::START_URL)));
        assert!(!is_error_address(&json!({ "error": { "code": -32000 } })));
        assert!(ERROR_ADDRESS.contains("location.origin === 'null'"));
    }

    /// A browser on the other end of the pipe: just enough devtools to test the shim.
    /// Every attach gets a session of its own, every command is kept in `seen`.
    async fn fake_browser<S: AsyncRead + AsyncWrite + Unpin>(
        stream: S,
        agent: &'static str,
        pages: Vec<Value>,
        seen: Seen,
    ) {
        let mut sessions = 0;
        let (read, mut write) = tokio::io::split(stream);
        let mut read = tokio::io::BufReader::new(read);
        loop {
            let mut buf = Vec::new();
            if read.read_until(0, &mut buf).await.unwrap_or(0) == 0 {
                return;
            }
            buf.pop();
            let msg: Value = serde_json::from_slice(&buf).unwrap();
            seen.lock().unwrap().push(msg.clone());
            let id = msg["id"].clone();
            let mut replies = vec![];
            match msg["method"].as_str().unwrap() {
                "Target.setDiscoverTargets" => replies.push(json!({ "id": id, "result": {} })),
                "Browser.getVersion" => {
                    replies.push(json!({ "id": id, "result": { "userAgent": agent } }));
                }
                "Target.getTargets" => {
                    replies.push(json!({ "id": id, "result": { "targetInfos": pages.clone() } }));
                }
                "Target.attachToTarget" => {
                    sessions += 1;
                    replies.push(
                        json!({ "id": id, "result": { "sessionId": format!("S{sessions}") } }),
                    );
                }
                method => {
                    let session = msg["sessionId"].clone();
                    assert!(session.is_string(), "{method} without its session");
                    replies.push(json!({ "method": "Runtime.consoleAPICalled", "sessionId": session, "params": {} }));
                    replies.push(
                        json!({ "id": id, "sessionId": session, "result": { "echo": method } }),
                    );
                }
            }
            for reply in replies {
                let mut frame = reply.to_string().into_bytes();
                frame.push(0);
                write.write_all(&frame).await.unwrap();
            }
        }
    }

    fn shim_with(agent: &'static str, seen: Seen) -> Shim {
        let teams = json!({ "targetId": "AB12", "type": "page", "title": "Teams", "url": "https://teams.cloud.microsoft/v2/" });
        shim_on(agent, vec![teams], seen)
    }

    fn shim_on(agent: &'static str, pages: Vec<Value>, seen: Seen) -> Shim {
        let connect: Connector = Arc::new(move || {
            let seen = seen.clone();
            let pages = pages.clone();
            Box::pin(async move {
                let (ours, theirs) = tokio::io::duplex(1 << 16);
                tokio::spawn(fake_browser(theirs, agent, pages, seen));
                Ok(Box::new(ours) as Box<dyn Pipe>)
            })
        });
        Shim::start(connect).unwrap()
    }

    async fn shim() -> Shim {
        shim_with(DESKTOP, Seen::default())
    }

    fn sent(seen: &Seen, method: &str) -> Vec<Value> {
        seen.lock()
            .unwrap()
            .iter()
            .filter(|m| m["method"] == method)
            .cloned()
            .collect()
    }

    #[tokio::test]
    async fn a_phone_gateway_gives_teams_the_desktop_script() {
        let seen = Seen::default();
        let shim = shim_with(PHONE, seen.clone());
        assert!(
            get(shim.port(), "/json/list", "")
                .await
                .starts_with("HTTP/1.1 200")
        );
        for _ in 0..50 {
            if !sent(&seen, "Page.reload").is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let script = sent(&seen, "Page.addScriptToEvaluateOnNewDocument");
        assert_eq!(script.len(), 1, "{script:?}");
        assert!(
            script[0]["params"]["source"]
                .as_str()
                .unwrap()
                .contains("Google Chrome")
        );
        assert_eq!(sent(&seen, "Page.enable").len(), 1);
        assert_eq!(sent(&seen, "Page.reload").len(), 1);
        let set = sent(&seen, "Network.setUserAgentOverride");
        assert_eq!(set.len(), 1, "{set:?}");
        assert!(
            set[0]["params"]["userAgent"]
                .as_str()
                .unwrap()
                .contains("Android 16; K")
        );
    }

    #[test]
    fn webview_cookies_use_the_network_domain() {
        let mut get =
            json!({ "method": "Storage.getCookies", "params": { "browserContextId": "x" } });
        webview_cookies(get.as_object_mut().unwrap());
        assert_eq!(
            get,
            json!({ "method": "Network.getAllCookies", "params": {} })
        );
        let mut set = json!({ "method": "Storage.setCookies", "params": { "cookies": [] } });
        webview_cookies(set.as_object_mut().unwrap());
        assert_eq!(set["method"], "Network.setCookies");
        let mut other = json!({ "method": "Runtime.evaluate" });
        webview_cookies(other.as_object_mut().unwrap());
        assert_eq!(other["method"], "Runtime.evaluate");
    }

    #[tokio::test]
    async fn an_empty_phone_page_opens_teams_with_the_desktop_agent() {
        let seen = Seen::default();
        let blank =
            json!({ "targetId": "CD34", "type": "page", "title": "", "url": "about:blank" });
        let shim = shim_on(PHONE, vec![blank], seen.clone());
        assert!(
            get(shim.port(), "/json/list", "")
                .await
                .starts_with("HTTP/1.1 200")
        );
        for _ in 0..50 {
            if !sent(&seen, "Page.navigate").is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let methods: Vec<String> = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|m| m.get("sessionId").is_some())
            .map(|m| m["method"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(
            methods,
            [
                "Network.setUserAgentOverride",
                "Page.enable",
                "Page.addScriptToEvaluateOnNewDocument",
                "Page.navigate"
            ]
        );
        assert_eq!(
            sent(&seen, "Page.navigate")[0]["params"]["url"],
            crate::START_URL
        );
    }

    #[tokio::test]
    async fn a_desktop_gateway_keeps_its_agent() {
        let seen = Seen::default();
        let shim = shim_with(DESKTOP, seen.clone());
        assert!(
            get(shim.port(), "/json/list", "")
                .await
                .starts_with("HTTP/1.1 200")
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(sent(&seen, "Page.addScriptToEvaluateOnNewDocument").is_empty());
    }

    async fn get(port: u16, path: &str, extra: &str) -> String {
        let mut conn = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let request = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n{extra}\r\n");
        conn.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        conn.read_to_string(&mut response).await.unwrap();
        response
    }

    #[tokio::test]
    async fn pages_are_listed_and_commands_go_through_their_session() {
        let shim = shim().await;
        let list = get(shim.port(), "/json/list", "").await;
        assert!(list.starts_with("HTTP/1.1 200"), "{list}");
        let ws_url = format!("ws://127.0.0.1:{}/devtools/page/AB12", shim.port());
        assert!(list.contains(&ws_url), "{list}");

        let (mut socket, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
        socket
            .send(Message::Text(
                r#"{"id":7,"method":"Runtime.evaluate","params":{}}"#.into(),
            ))
            .await
            .unwrap();
        let event: Value =
            serde_json::from_str(&socket.next().await.unwrap().unwrap().into_text().unwrap())
                .unwrap();
        assert_eq!(event["method"], "Runtime.consoleAPICalled");
        assert!(event.get("sessionId").is_none());
        let answer: Value =
            serde_json::from_str(&socket.next().await.unwrap().unwrap().into_text().unwrap())
                .unwrap();
        assert_eq!(answer["id"], 7);
        assert_eq!(answer["result"]["echo"], "Runtime.evaluate");
        assert!(answer.get("sessionId").is_none());
    }

    #[tokio::test]
    async fn web_pages_and_other_hosts_are_refused() {
        let shim = shim().await;
        let with_origin = get(
            shim.port(),
            "/json/list",
            "Origin: https://evil.example\r\n",
        )
        .await;
        assert!(with_origin.starts_with("HTTP/1.1 403"), "{with_origin}");

        let mut conn = TcpStream::connect(("127.0.0.1", shim.port()))
            .await
            .unwrap();
        conn.write_all(b"GET /json/list HTTP/1.1\r\nHost: evil.example\r\n\r\n")
            .await
            .unwrap();
        let mut response = String::new();
        conn.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 403"), "{response}");
    }

    #[tokio::test]
    async fn odd_paths_and_target_ids_are_refused() {
        let shim = shim().await;
        assert!(
            get(shim.port(), "/devtools/page/..%2f", "")
                .await
                .starts_with("HTTP/1.1 404")
        );
        assert!(
            get(shim.port(), "/json/new?https://evil.example", "")
                .await
                .starts_with("HTTP/1.1 404")
        );
        assert!(
            get(shim.port(), "/devtools/page/AB12", "")
                .await
                .starts_with("HTTP/1.1 400")
        );
    }

    #[test]
    fn page_place_drops_query_and_fragment() {
        assert_eq!(
            page_place("https://login.microsoftonline.com/common/oauth2/authorize?code=secret#x")
                .as_deref(),
            Some("login.microsoftonline.com/common/oauth2/authorize")
        );
        assert_eq!(
            page_place("https://teams.cloud.microsoft/v2/unsupported-browser#isMobile=true")
                .as_deref(),
            Some("teams.cloud.microsoft/v2/unsupported-browser (isMobile=true)")
        );
        assert_eq!(page_place("about:blank"), None);
    }

    #[test]
    fn the_unsupported_page_is_tried_again_twice() {
        assert!(is_unsupported(
            "https://teams.cloud.microsoft/v2/unsupported-browser#isMobile=true"
        ));
        assert!(!is_unsupported("https://teams.cloud.microsoft/v2/"));
        assert!(!is_unsupported("https://evil.example/unsupported-browser"));
        let mut state = LinkState {
            plan: Plan::for_browser(PHONE).map(Arc::new),
            ..LinkState::default()
        };
        let info = json!({
            "targetId": "P1",
            "type": "page",
            "url": "https://teams.cloud.microsoft/v2/unsupported-browser#isMobile=true",
        });
        // not steered yet: the steer job reloads it already
        assert_eq!(state.rescue_job(&info), None);
        state.steered.entry("P1".into()).or_default().session = Some("S1".into());
        assert_eq!(state.rescue_job(&info), Some(("P1".into(), "S1".into())));
        assert!(state.rescue_job(&info).is_some());
        assert_eq!(state.rescue_job(&info), None);
    }

    #[test]
    fn a_worker_copy_of_the_unsupported_page_is_rescued_and_no_sign_in() {
        let mut state = LinkState {
            plan: Plan::for_browser(PHONE).map(Arc::new),
            ..LinkState::default()
        };
        let info = json!({
            "targetId": "P2",
            "type": "page",
            "url": "https://teams.cloud.microsoft/v2/",
            "title": "Unsupported Browser | Microsoft Teams",
        });
        assert!(!teams_loaded(&info));
        state.steered.entry("P2".into()).or_default().session = Some("S2".into());
        assert_eq!(state.rescue_job(&info), Some(("P2".into(), "S2".into())));
        let fine = json!({
            "targetId": "P3",
            "type": "page",
            "url": "https://teams.cloud.microsoft/v2/",
            "title": "Chat | Microsoft Teams",
        });
        assert!(teams_loaded(&fine));
        state.steered.entry("P3".into()).or_default().session = Some("S3".into());
        assert_eq!(state.rescue_job(&fine), None);
        // a other site with that title is not teams
        let foreign = json!({
            "targetId": "P4",
            "type": "page",
            "url": "https://evil.example/",
            "title": "Unsupported Browser | Microsoft Teams",
        });
        assert!(!unsupported_page(&foreign));
    }

    #[test]
    fn workers_are_left_alone() {
        let mut state = LinkState {
            plan: Plan::for_browser(PHONE).map(Arc::new),
            ..LinkState::default()
        };
        let job = state.steer_job(&json!({
            "targetId": "W1",
            "type": "service_worker",
            "url": "https://teams.cloud.microsoft/sw.js",
        }));
        assert!(job.is_none());
        let other =
            json!({ "targetId": "X", "type": "iframe", "url": "https://teams.cloud.microsoft/" });
        assert!(state.steer_job(&other).is_none());
    }

    #[test]
    fn a_script_in_the_error_page_heals_once_a_minute() {
        let denied = json!({"id": 4, "result": {"result": {}, "exceptionDetails": {"exception": {"description": "SecurityError: Failed to read the 'localStorage' property from 'Window': Access is denied for this document."}}}});
        assert!(ran_in_error_page(&denied));
        let other = json!({"id": 5, "result": {"result": {}, "exceptionDetails": {"text": "TypeError: x is undefined"}}});
        assert!(!ran_in_error_page(&other));
        assert!(!ran_in_error_page(
            &json!({"id": 6, "result": {"result": {"value": 1}}})
        ));
        let mut state = LinkState::default();
        let start = Instant::now();
        assert!(state.error_heal_due(start));
        assert!(!state.error_heal_due(start + Duration::from_secs(30)));
        assert!(state.error_heal_due(start + ERROR_HEAL_GAP));
    }

    #[test]
    fn only_teams_pages_are_healed() {
        let targets: BTreeMap<String, Value> = [
            ("T1", "page", "https://teams.cloud.microsoft/v2/"),
            (
                "L1",
                "page",
                "https://login.microsoftonline.com/common/oauth2/v2.0/authorize",
            ),
            (
                "W1",
                "service_worker",
                "https://teams.cloud.microsoft/v2/serviceworker.js",
            ),
            ("O1", "page", "https://outlook.office.com/mail/"),
            ("a/b", "page", "https://teams.cloud.microsoft/v2/"),
        ]
        .into_iter()
        .map(|(id, kind, url)| (id.to_owned(), json!({ "type": kind, "url": url })))
        .collect();
        assert_eq!(teams_pages(&targets), ["T1"]);
    }

    #[test]
    fn target_ids() {
        assert!(valid_target_id("0A1B2C"));
        assert!(!valid_target_id(""));
        assert!(!valid_target_id("a/b"));
        assert!(!valid_target_id(&"a".repeat(MAX_TARGET_ID + 1)));
    }
}

/// Give a page target the user agent of its url: attach once with a own session (it
/// stays, a override only holds while its session does), set it, and reload a teams
/// page that was loaded with the mobile one.
async fn steer(link: Arc<Link>, job: Job) {
    let Some(plan) = link.state.lock().expect("gateway state").plan.clone() else {
        return;
    };
    let session = match job.session {
        Some(session) => session,
        None => {
            let attached = link
                .call(
                    "Target.attachToTarget",
                    json!({ "targetId": job.target, "flatten": true }),
                )
                .await;
            let Some(session) = attached
                .as_ref()
                .ok()
                .and_then(|a| a.pointer("/result/sessionId"))
                .and_then(Value::as_str)
                .map(str::to_owned)
            else {
                log::warn!(
                    "gateway: user agent of {} not set: {attached:?}",
                    job.target
                );
                forget(&link, &job.target);
                return;
            };
            if let Some(steer) = link
                .state
                .lock()
                .expect("gateway state")
                .steered
                .get_mut(&job.target)
            {
                steer.session = Some(session.clone());
            }
            session
        }
    };
    if let Err(error) = set_agent(&link, &session, &job.target, &plan, job.agent).await {
        log::warn!("gateway: user agent of {} not set: {error}", job.target);
        forget(&link, &job.target);
        return;
    }
    if job.reload
        && let Err(error) = link.call_in(Some(&session), "Page.reload", json!({})).await
    {
        log::warn!("gateway: reload after the user agent failed: {error}");
    }
}

/// A failed steer is tried again on the next url change of that target.
fn forget(link: &Link, target: &str) {
    if let Some(steer) = link
        .state
        .lock()
        .expect("gateway state")
        .steered
        .get_mut(target)
    {
        steer.agent = None;
    }
}

const UNREGISTER_WORKERS: &str = "navigator.serviceWorker.getRegistrations()\
    .then(rs => Promise.all(rs.map(r => r.unregister()))).then(done => done.length)";

/// Teams' msal accounts and tokens in the page storage. After the sign-in frequency
/// check (AADSTS70045) the refresh token is dead, but teams keeps it and stays on /v2/
/// in stead of going to the microsoft sign-in. Without them teams signs in itself.
/// Entries are found by content like session's fetch.js does: msal credentials and
/// accounts, sealed msal entries (newer msal.js encrypts them), msal.* bookkeeping and
/// everything of teams' own auth state. With only UserAuthState gone teams still knew the
/// user: it stayed on /v2/ with the chats from its cache and a small sign in link, so the
/// phone looked signed in. Only on the teams origin, `__ORIGIN__` is filled in.
const FORGET_SIGN_IN: &str = "(() => { \
    if (location.origin !== '__ORIGIN__') return {origin: location.origin, removed: -1}; \
    const dead = (k, v) => { \
      if (k.startsWith('msal.') || k.startsWith('tmp.auth.v1.')) return true; \
      let e; try { e = JSON.parse(v); } catch (x) { return false; } \
      if (!e || typeof e !== 'object') return false; \
      return typeof e.credentialType === 'string' || (e.homeAccountId && e.authorityType) \
        || (e.id && e.nonce && e.data); }; \
    let removed = 0; \
    for (const s of [localStorage, sessionStorage]) { \
      for (const k of Object.keys(s)) { if (dead(k, s.getItem(k) || '')) { s.removeItem(k); removed++; } } } \
    return {origin: location.origin, removed}; })()";

/// The origin of the teams start page, like https://teams.cloud.microsoft
fn teams_origin() -> &'static str {
    let url = crate::START_URL;
    let after_scheme = url.find("://").map_or(0, |at| at + 3);
    url[after_scheme..]
        .find('/')
        .map_or(url, |slash| &url[..after_scheme + slash])
}

async fn forget_sign_in(link: &Link, session: &str) -> Result<u64, String> {
    let expression = FORGET_SIGN_IN.replace("__ORIGIN__", teams_origin());
    let answer = link
        .call_in(
            Some(session),
            "Runtime.evaluate",
            json!({ "expression": expression, "returnByValue": true }),
        )
        .await?;
    if let Some(thrown) = answer.pointer("/result/exceptionDetails") {
        let text = thrown
            .pointer("/exception/description")
            .or_else(|| thrown.get("text"))
            .and_then(Value::as_str)
            .unwrap_or("script error");
        return Err(text.chars().take(200).collect());
    }
    let value = answer.pointer("/result/result/value").ok_or("no answer")?;
    match value.get("removed").and_then(Value::as_i64) {
        Some(removed) if removed >= 0 => Ok(removed as u64),
        _ => Err(format!(
            "page not on the teams origin but on {}",
            value.get("origin").and_then(Value::as_str).unwrap_or("?")
        )),
    }
}

/// The workers and their cache: a cached unsupported page would come back otherwise.
/// Runs in the unsupported page, that is on the teams origin.
const CLEAR_WORKER_CACHE: &str = "Promise.all([\
    navigator.serviceWorker.getRegistrations().then(rs => Promise.all(rs.map(r => r.unregister()))),\
    caches.keys().then(ks => Promise.all(ks.map(k => caches.delete(k))))\
    ]).then(([w, c]) => w.length + '/' + c.length)";

/// The page targets that are on teams. A page on the sign-in is left alone, the user may
/// be busy there.
fn teams_pages(targets: &BTreeMap<String, Value>) -> Vec<String> {
    targets
        .iter()
        .filter(|(id, info)| {
            valid_target_id(id)
                && info.get("type").and_then(Value::as_str) == Some("page")
                && info
                    .get("url")
                    .and_then(Value::as_str)
                    .and_then(crate::ua::agent_for)
                    == Some(Agent::Desktop)
        })
        .map(|(id, _)| id.clone())
        .collect()
}

/// A page target on the microsoft sign-in.
fn sign_in_page(targets: &BTreeMap<String, Value>) -> bool {
    targets.values().any(sign_in_target)
}

fn sign_in_target(info: &Value) -> bool {
    info.get("type").and_then(Value::as_str) == Some("page")
        && info
            .get("url")
            .and_then(Value::as_str)
            .and_then(crate::ua::agent_for)
            == Some(Agent::Real)
}

async fn heal(link: Arc<Link>) -> Result<usize, String> {
    heal_pages(link, false).await
}

async fn heal_pages(link: Arc<Link>, forget: bool) -> Result<usize, String> {
    let pages = teams_pages(&link.state.lock().expect("gateway state").targets);
    let total = pages.len();
    let mut healed = 0;
    let mut last = String::new();
    for target in pages {
        match heal_page(&link, &target, forget).await {
            Ok(()) => healed += 1,
            Err(error) => {
                log::warn!("gateway: teams page not cleared: {error}");
                last = error;
            }
        }
    }
    // every page failed is no success, the button says failed then
    if total > 0 && healed == 0 {
        return Err(last);
    }
    Ok(healed)
}

async fn heal_error_page(link: Arc<Link>) {
    match heal(link).await {
        Ok(pages) => {
            log::info!("gateway: page was on the error page, {pages} teams page(s) opened again")
        }
        Err(error) => log::warn!("gateway: page on the error page not opened again: {error}"),
    }
}

/// A teams page whose title has no "Teams" in it may be the error page of a android
/// WebView ("Web page not available", net::ERR_FAILED from a broken service worker).
/// That page lets scripts run, so `ran_in_error_page` never sees it and the app only
/// found no token, every day again. Teams itself has "Teams" in every title.
fn maybe_error_page(info: &Value) -> Option<String> {
    let id = info.get("targetId").and_then(Value::as_str)?;
    let url = info.get("url").and_then(Value::as_str)?;
    let title = info
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let teams = info.get("type").and_then(Value::as_str) == Some("page")
        && crate::ua::agent_for(url) == Some(Agent::Desktop);
    // the webview error page shows the url as title in the target info, also no "Teams"
    let foreign_title = !title.contains("Teams");
    (valid_target_id(id) && teams && foreign_title).then(|| id.to_owned())
}

/// Teams itself on screen: a teams page whose title has "Teams" in it.
fn teams_loaded(info: &Value) -> bool {
    let url = info.get("url").and_then(Value::as_str).unwrap_or_default();
    let title = info
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or_default();
    info.get("type").and_then(Value::as_str) == Some("page")
        && crate::ua::agent_for(url) == Some(Agent::Desktop)
        && title.contains("Teams")
        // "Unsupported Browser | Microsoft Teams" has Teams in it to, but is no sign in
        && !title.starts_with(UNSUPPORTED_TITLE)
}

/// Teams' unsupported-browser page, by its address or, when a service worker gave that
/// page for /v2/ itself, by its title. The worker fetches with the real agent of the
/// phone (the override is only for the page), so after a heal its fresh copy of /v2/
/// was the unsupported page and every reload showed it again.
fn unsupported_page(info: &Value) -> bool {
    let url = info.get("url").and_then(Value::as_str).unwrap_or_default();
    if is_unsupported(url) {
        return true;
    }
    let title = info
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or_default();
    info.get("type").and_then(Value::as_str) == Some("page")
        && crate::ua::agent_for(url) == Some(Agent::Desktop)
        && title.starts_with(UNSUPPORTED_TITLE)
}

/// The page itself tells it for sure and in every language: the error page is on
/// chrome-error://chromewebdata/ while the target still shows the teams url.
/// Page.getFrameTree is not allowed by the gateway, Runtime.evaluate is.
async fn check_error_page(link: Arc<Link>, target: String) {
    let known = link
        .state
        .lock()
        .expect("gateway state")
        .steered
        .get(&target)
        .and_then(|steer| steer.session.clone());
    let session = match known {
        Some(session) => session,
        None => {
            let attached = link
                .call(
                    "Target.attachToTarget",
                    json!({ "targetId": target, "flatten": true }),
                )
                .await;
            let Some(session) = attached.ok().and_then(|a| {
                a.pointer("/result/sessionId")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            }) else {
                return;
            };
            session
        }
    };
    let answer = match link
        .call_in(
            Some(&session),
            "Runtime.evaluate",
            json!({ "expression": ERROR_ADDRESS, "returnByValue": true }),
        )
        .await
    {
        Ok(answer) => answer,
        Err(error) => {
            log::warn!("gateway: address of {target} not read: {error}");
            return;
        }
    };
    if !is_error_address(&answer) {
        return;
    }
    if !link
        .state
        .lock()
        .expect("gateway state")
        .error_heal_due(Instant::now())
    {
        return;
    }
    log::info!("gateway: teams page is a error page on the phone, opening teams again");
    heal_error_page(link).await;
}

/// Loads WORKER_FREE_URL and waits till the page is on it.
async fn open_worker_free(link: &Link, session: &str) -> Result<(), String> {
    link.call_in(
        Some(session),
        "Page.navigate",
        json!({ "url": WORKER_FREE_URL }),
    )
    .await?;
    let deadline = Instant::now() + WORKER_FREE_WAIT;
    while Instant::now() < deadline {
        tokio::time::sleep(WORKER_FREE_POLL).await;
        let answer = link
            .call_in(
                Some(session),
                "Runtime.evaluate",
                json!({ "expression": "location.href", "returnByValue": true }),
            )
            .await;
        let here = answer.ok().and_then(|a| {
            a.pointer("/result/result/value")
                .and_then(Value::as_str)
                .map(str::to_owned)
        });
        if here.as_deref() == Some(WORKER_FREE_URL) {
            return Ok(());
        }
    }
    Err("robots.txt did not load in time".into())
}

/// The address of a page, or "chrome-error:" for the error page of a android WebView: that
/// one keeps the teams url but has no origin, so storage and the token are denied there.
const ERROR_ADDRESS: &str = "location.origin === 'null' && location.protocol === 'https:' \
    ? 'chrome-error:webview' : location.href";

fn is_error_address(answer: &Value) -> bool {
    answer
        .pointer("/result/result/value")
        .and_then(Value::as_str)
        .is_some_and(|href| href.starts_with("chrome-error:"))
}

/// Probes every teams page on the phone, a stuck one gets a reload (see `stuck`). Ends
/// with the link.
async fn watch_stuck(link: Arc<Link>) {
    let mut stuck = crate::stuck::Stuck::default();
    // own sessions, one per page: a new attach each minute would pile them up
    let mut sessions: HashMap<String, String> = HashMap::new();
    log::info!("gateway: timer probe of the teams pages runs every minute");
    loop {
        tokio::time::sleep(crate::stuck::PROBE_EVERY).await;
        if link.closed.load(Ordering::Acquire) {
            return;
        }
        let (pages, busy) = {
            let state = link.state.lock().expect("gateway state");
            let busy = state.healing(Instant::now()) || sign_in_page(&state.targets);
            (teams_pages(&state.targets), busy)
        };
        stuck.keep_only(&pages);
        sessions.retain(|target, _| pages.contains(target));
        // the user signs in or a heal runs: no reload in the middle of that
        if busy {
            continue;
        }
        for target in pages {
            if !stuck.due(&target, Instant::now()) {
                continue;
            }
            probe_page(&link, &target, &mut stuck, &mut sessions).await;
        }
    }
}

// the probe must end before call_in gives up, see PROBE_WAIT
const _: () = assert!(crate::stuck::PROBE_WAIT.as_secs() < CALL_TIMEOUT.as_secs());

async fn probe_page(
    link: &Link,
    target: &str,
    stuck: &mut crate::stuck::Stuck,
    sessions: &mut HashMap<String, String>,
) {
    let session = match sessions.get(target) {
        Some(session) => session.clone(),
        None => {
            let attached = link
                .call(
                    "Target.attachToTarget",
                    json!({ "targetId": target, "flatten": true }),
                )
                .await;
            let Some(session) = attached.ok().and_then(|answer| {
                answer
                    .pointer("/result/sessionId")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            }) else {
                // the page can be just gone, the next round sees it
                log::info!("gateway: no session for the timer probe of the teams page");
                return;
            };
            sessions.insert(target.to_owned(), session.clone());
            session
        }
    };
    let params = json!({
        "expression": crate::stuck::PROBE,
        "awaitPromise": true,
        "returnByValue": true,
    });
    let probe = link.call_in(Some(&session), "Runtime.evaluate", params);
    match tokio::time::timeout(crate::stuck::PROBE_WAIT, probe).await {
        // only the value of the timer is a working page
        Ok(Ok(answer)) if answer.pointer("/result/result/value") == Some(&json!(1)) => {
            stuck.answered(target);
            return;
        }
        Ok(Ok(answer)) => {
            let text: String = answer.to_string().chars().take(160).collect();
            log::info!("gateway: timer probe of the teams page gave no value: {text}");
        }
        // a error comes fast: the session is gone (new document), no stuck page
        Ok(Err(error)) => {
            log::info!("gateway: timer probe of the teams page failed: {error}");
            sessions.remove(target);
            return;
        }
        // only no answer at all counts
        Err(_) => {}
    }
    if !stuck.missed(target, Instant::now()) {
        log::info!("gateway: teams page on the phone did not run a timer, tries again");
        return;
    }
    log::warn!("gateway: teams page on the phone stopped running timers, reloaded");
    if let Err(error) = link.call_in(Some(&session), "Page.reload", json!({})).await {
        log::warn!("gateway: reload of the stuck teams page failed: {error}");
        // the session can be gone with the page, attach again next time
        sessions.remove(target);
    }
}

async fn heal_page(link: &Link, target: &str, forget: bool) -> Result<(), String> {
    let known = link
        .state
        .lock()
        .expect("gateway state")
        .steered
        .get(target)
        .and_then(|steer| steer.session.clone());
    let session = match known {
        Some(session) => session,
        None => link
            .call(
                "Target.attachToTarget",
                json!({ "targetId": target, "flatten": true }),
            )
            .await?
            .pointer("/result/sessionId")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or("no session for the teams page")?,
    };
    let plan = {
        let mut state = link.state.lock().expect("gateway state");
        // the rescue may try again after this
        state.rescues.remove(target);
        let plan = state.plan.clone();
        let steer = state.steered.entry(target.to_owned()).or_default();
        steer.session = Some(session.clone());
        if plan.is_some() {
            steer.agent = Some(Agent::Desktop);
        }
        plan
    };
    // the workers can only go from a teams document. Teams' own pages are served by the
    // broken worker (ERR_FAILED, the webview error page has no origin), robots.txt is
    // outside its scope and loads always. Tried by hand on the phone, so it works
    link.state
        .lock()
        .expect("gateway state")
        .heal_started(Instant::now());
    let healed = heal_without_worker(link, &session, target, plan, forget).await;
    link.state.lock().expect("gateway state").heal_done();
    healed
}

async fn heal_without_worker(
    link: &Link,
    session: &str,
    target: &str,
    plan: Option<Arc<Plan>>,
    forget: bool,
) -> Result<(), String> {
    let session = session.to_owned();
    let outside = open_worker_free(link, &session).await;
    if let Err(error) = &outside {
        log::warn!("gateway: teams page outside the worker not reached: {error}");
    }
    // only from robots.txt: on a error page the storage is not teams' own
    if forget {
        match outside {
            Ok(()) => match forget_sign_in(link, &session).await {
                Ok(removed) => log::info!("gateway: {removed} dead teams sign-in entries removed"),
                Err(error) => log::warn!("gateway: teams sign-in entries not removed: {error}"),
            },
            Err(_) => log::warn!("gateway: teams sign-in entries not removed, not on robots.txt"),
        }
    }
    match link
        .call_in(
            Some(&session),
            "Runtime.evaluate",
            json!({ "expression": UNREGISTER_WORKERS, "awaitPromise": true, "returnByValue": true }),
        )
        .await
    {
        Ok(removed) => {
            let count = removed
                .pointer("/result/result/value")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            log::info!("gateway: {count} teams service worker(s) removed, opening teams again");
        }
        Err(error) => {
            log::warn!("gateway: service workers not cleared ({error}), opening teams again")
        }
    }
    if let Some(plan) = plan {
        set_agent(link, &session, target, &plan, Agent::Desktop).await?;
    }
    link.call_in(
        Some(&session),
        "Page.navigate",
        json!({ "url": crate::START_URL }),
    )
    .await?;
    Ok(())
}

/// The Storage cookie methods as the Network ones a WebView does have. The same cookie
/// shapes, Storage only adds a optional browserContextId that a WebView does not know.
fn webview_cookies(command: &mut serde_json::Map<String, Value>) {
    let method = match command.get("method").and_then(Value::as_str) {
        Some("Storage.getCookies") => "Network.getAllCookies",
        Some("Storage.setCookies") => "Network.setCookies",
        _ => return,
    };
    command.insert("method".into(), method.into());
    if let Some(params) = command.get_mut("params").and_then(Value::as_object_mut) {
        params.remove("browserContextId");
    }
}

fn is_unsupported(url: &str) -> bool {
    url::Url::parse(url).is_ok_and(|parsed| {
        parsed.path().ends_with(UNSUPPORTED_PATH)
            && parsed
                .host_str()
                .and_then(|host| crate::ua::agent_for(&format!("https://{host}/")))
                == Some(Agent::Desktop)
    })
}

/// Back to teams after the unsupported-browser page. The first load can go through teams'
/// service worker before it has the desktop agent, a second load does not.
async fn rescue(link: Arc<Link>, target: String, session: String) {
    log::info!("gateway: teams answered unsupported browser, opening teams again");
    match link
        .call_in(
            Some(&session),
            "Runtime.evaluate",
            json!({ "expression": CLEAR_WORKER_CACHE, "awaitPromise": true, "returnByValue": true }),
        )
        .await
    {
        Ok(answer) => {
            let gone = answer
                .pointer("/result/result/value")
                .and_then(Value::as_str)
                .unwrap_or("?")
                .to_owned();
            log::info!("gateway: workers/caches removed: {gone}");
        }
        Err(error) => log::warn!("gateway: workers and cache not cleared: {error}"),
    }
    let plan = link.state.lock().expect("gateway state").plan.clone();
    if let Some(plan) = plan
        && let Err(error) = set_agent(&link, &session, &target, &plan, Agent::Desktop).await
    {
        log::warn!("gateway: desktop user agent not set again: {error}");
    }
    if let Err(error) = link
        .call_in(
            Some(&session),
            "Page.navigate",
            json!({ "url": crate::START_URL }),
        )
        .await
    {
        log::warn!("gateway: opening teams again failed: {error}");
    }
}

/// Load teams in a empty gateway page. On a phone first the desktop user agent, so teams
/// does not load once with the mobile one.
async fn open_start(link: Arc<Link>, target: String) {
    let attached = link
        .call(
            "Target.attachToTarget",
            json!({ "targetId": target, "flatten": true }),
        )
        .await;
    let Some(session) = attached
        .as_ref()
        .ok()
        .and_then(|a| a.pointer("/result/sessionId"))
        .and_then(Value::as_str)
        .map(str::to_owned)
    else {
        log::warn!("gateway: no session for the empty page {target}: {attached:?}");
        return;
    };
    let plan = link.state.lock().expect("gateway state").plan.clone();
    if let Some(plan) = plan {
        {
            let mut state = link.state.lock().expect("gateway state");
            let steer = state.steered.entry(target.clone()).or_default();
            steer.session = Some(session.clone());
            steer.agent = Some(Agent::Desktop);
        }
        if let Err(error) = set_agent(&link, &session, &target, &plan, Agent::Desktop).await {
            log::warn!("gateway: desktop user agent not set: {error}");
            forget(&link, &target);
        }
    }
    log::info!("gateway: opening teams in the empty gateway page");
    if let Err(error) = link
        .call_in(
            Some(&session),
            "Page.navigate",
            json!({ "url": crate::START_URL }),
        )
        .await
    {
        log::warn!("gateway: opening teams failed: {error}");
    }
}

/// Chrome on a android tablet for one page session: the header and client hints, and the page
/// script for navigator, touch and screen. Both stay for every later page of that
/// session.
async fn set_agent(
    link: &Link,
    session: &str,
    target: &str,
    plan: &Plan,
    agent: Agent,
) -> Result<(), String> {
    debug_assert_eq!(agent, Agent::Desktop);
    link.call_in(
        Some(session),
        "Network.setUserAgentOverride",
        plan.network(),
    )
    .await?;
    let has_script = link
        .state
        .lock()
        .expect("gateway state")
        .steered
        .get(target)
        .is_some_and(|steer| steer.script);
    if has_script {
        return Ok(());
    }
    // without Page.enable a android WebView takes the script but never runs it
    link.call_in(Some(session), "Page.enable", json!({}))
        .await?;
    link.call_in(
        Some(session),
        "Page.addScriptToEvaluateOnNewDocument",
        json!({ "source": plan.script() }),
    )
    .await?;
    if let Some(steer) = link
        .state
        .lock()
        .expect("gateway state")
        .steered
        .get_mut(target)
    {
        steer.script = true;
    }
    Ok(())
}
