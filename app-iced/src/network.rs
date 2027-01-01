//! Network runtime: a tokio thread (current_thread) that talks MTProto, plus
//! the Iced `Subscription` that streams `UiMessage`s into the UI. Adapted from
//! the custom `app` binary so the exact same `Request`/`UiMessage` bridge is
//! reused.

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use tokio::sync::Semaphore;

use grammers_client::client::{LoginToken, PasswordToken, SignInError};
use grammers_client::sender::UpdatesConfiguration;
use grammers_client::tl;
use grammers_client::update::Update;
use grammers_session::types::PeerRef;
use grammers_session::updates::UpdatesLike;
use grammers_session::Session;
use tg::auth::{export_login_token, import_login_token, import_login_token_in_dc};
use tg::client::{code_entities_of, Telegram};
use tg::session::{load_or_new, FileSession};
use tokio::sync::mpsc;
use crate::demo::serve_demo;

use crate::bridge::{
    AdminAction, ChatRow, DocMeta, DownloadTarget, MsgRow, Request, SearchHit, StickerMeta,
    StickerSetBridge, UiMessage,
};
use crate::qr_png::{login_payload, qr_png_bytes};

const ENV_FILE: &str = ".env";
const SESSION_FILE: &str = ".tg.session";
const MESSAGE_LIMIT: usize = 200;
/// Cap on search results returned per query.
pub(crate) const SEARCH_LIMIT: usize = 30;
/// Minimum delay between two re-runs of the *same* search query (the UI sends
/// one `Request::Search` per keystroke; MTProto round-trips are expensive).
const SEARCH_THROTTLE: std::time::Duration = std::time::Duration::from_millis(400);
/// Max simultaneous MTProto transfers (avatars + photo thumbnails). Kept small
/// so interactive requests share the connection without waiting on a backlog.
const DOWNLOAD_CONCURRENCY: usize = 4;

const DEFAULT_API_ID: Option<&str> = option_env!("TG_API_ID");
const DEFAULT_API_HASH: Option<&str> = option_env!("TG_API_HASH");

/// QR sign-in: pause between `export`/`import` token polls.
const QR_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(1500);
/// Upper bound for the backoff applied while a QR poll keeps failing (e.g. a
/// transient `FLOOD_WAIT`), so we never hammer a restricted session but the
/// last QR stays on screen for the scan.
const QR_POLL_MAX_BACKOFF: std::time::Duration = std::time::Duration::from_secs(30);
/// Consecutive poll failures before we drop the (possibly dead) token and
/// re-export a fresh one, so the QR keeps regenerating instead of blanking.
const QR_REFRESH_AFTER_ERRORS: u32 = 3;
/// Only every Nth unchanged-token poll is logged to stderr, so a stuck
/// poller ("rid of the scan, still no Success") is audible without flooding
/// a normal session where the QR just idles while waiting to be scanned.
const QR_LOG_UNCHANGED_EVERY: u32 = 20;

/// Receiver end of the UI feed, taken once by the Iced subscription.
static UI_RX: std::sync::Mutex<Option<mpsc::UnboundedReceiver<UiMessage>>> =
    std::sync::Mutex::new(None);

/// Per-user data directory under the XDG base (`…/telegram-rs`). A one-shot
/// migration moves a legacy `…/tg` directory aside on first run so existing
/// sessions (`.env`, `.tg.session`) and the media cache survive the rename
/// to "Telegram RS" without logging anyone out.
pub fn data_dir() -> PathBuf {
    if let Some(p) = std::env::var_os("TG_DATA_DIR") {
        return PathBuf::from(p);
    }
    if std::fs::metadata(ENV_FILE).is_ok() {
        return PathBuf::from(".");
    }
    let home = std::env::var_os("HOME").map(PathBuf::from);
    let base: Option<PathBuf> = {
        #[cfg(target_os = "linux")]
        {
            std::env::var_os("XDG_DATA_HOME")
                .map(PathBuf::from)
                .or_else(|| home.clone().map(|h| h.join(".local/share")))
        }
        #[cfg(target_os = "macos")]
        {
            home.clone().map(|h| h.join("Library/Application Support"))
        }
        #[cfg(target_os = "windows")]
        {
            std::env::var_os("APPDATA").map(PathBuf::from)
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
        {
            home
        }
    };
    base.map(migrate_legacy_data_dir)
        .unwrap_or_else(|| PathBuf::from("."))
}

/// Directory name used for the per-user data since the Telegram RS rename.
const DATA_SUBDIR: &str = "telegram-rs";
/// Pre-rename directory name, migrated away once.
const LEGACY_DATA_SUBDIR: &str = "tg";

fn migrate_legacy_data_dir(base: PathBuf) -> PathBuf {
    let new = base.join(DATA_SUBDIR);
    let old = base.join(LEGACY_DATA_SUBDIR);
    // First launch after the rename (and only that): move the whole tree —
    // session, .env and cache ride along. Both live under the same parent,
    // so the rename cannot cross filesystems.
    if !new.exists() && old.is_dir() {
        let _ = std::fs::rename(&old, &new);
    }
    new
}

pub fn env_path() -> PathBuf {
    data_dir().join(ENV_FILE)
}

pub fn session_path() -> PathBuf {
    data_dir().join(SESSION_FILE)
}

pub fn cache_dir() -> PathBuf {
    data_dir().join("data")
}

/// Shared notifications on/off flag (same pattern as [`crate::tray::TrayActions`]):
/// the settings panel flips it, the network runtime consults it before raising
/// a desktop notification.
#[derive(Debug, Default)]
pub struct NotifyPref(pub std::sync::atomic::AtomicBool);

impl NotifyPref {
    pub fn enabled(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// Recursive size in bytes of everything under `dir` (missing dir = 0).
pub fn dir_size_bytes(dir: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut total = 0u64;
    for e in entries.flatten() {
        let path = e.path();
        if path.is_dir() {
            total += dir_size_bytes(&path);
        } else if let Ok(meta) = e.metadata() {
            total += meta.len();
        }
    }
    total
}

/// Size of the media cache (the `data` subdir of the app data dir).
pub fn cache_bytes_on_disk() -> u64 {
    dir_size_bytes(&cache_dir())
}

/// Wipes every subdirectory of the cache dir. The session file and the
/// `last-chat` marker live one level up (data dir root) and are never
/// touched; only the known media subfolders are removed.
pub(crate) fn clear_cache_dirs() {
    for name in ["avatars", "media", "stickers", "thumbs", "demo"] {
        let _ = std::fs::remove_dir_all(cache_dir().join(name));
    }
}

/// Deletes the on-disk MTProto session (used on logout). A missing file
/// already counts as signed out; other I/O failures are reported but never
/// block the UI reset.
pub(crate) fn purge_session_file() {
    let path = session_path();
    if let Err(e) = std::fs::remove_file(&path) {
        if e.kind() != std::io::ErrorKind::NotFound {
            eprintln!("could not remove {}: {e}", path.display());
        }
    }
}

/// Maps chat ids to already-cached avatar files (no download needed).
fn avatar_files() -> Vec<(i64, String)> {
    let dir = cache_dir().join("avatars");
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return Vec::new();
    };
    entries
        .filter_map(|e| {
            let e = e.ok()?;
            if e.path().extension().and_then(|x| x.to_str()) != Some("jpg") {
                return None;
            }
            let id = e
                .file_name()
                .to_string_lossy()
                .trim_end_matches(".jpg")
                .parse::<i64>()
                .ok()?;
            Some((id, e.path().to_string_lossy().into_owned()))
        })
        .collect()
}

fn load_env(path: &Path) -> HashMap<String, String> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter_map(|line| {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                return None;
            }
            let (k, v) = line.split_once('=')?;
            Some((k.trim().to_string(), v.trim().to_string()))
        })
        .collect()
}

fn env_var(env: &HashMap<String, String>, name: &str) -> Option<String> {
    env.get(name)
        .cloned()
        .or_else(|| std::env::var(name).ok())
        .filter(|v| !v.is_empty())
}

pub fn api_id(env: &HashMap<String, String>) -> anyhow::Result<i32> {
    let raw = env_var(env, "API_ID").or_else(|| DEFAULT_API_ID.map(String::from));
    let Some(raw) = raw else {
        anyhow::bail!("API_ID is missing — embed it at build time or add it to .env");
    };
    raw.parse()
        .map_err(|_| anyhow::anyhow!("API_ID must be a number"))
}

pub fn api_hash(env: &HashMap<String, String>) -> Option<String> {
    env_var(env, "API_HASH").or_else(|| DEFAULT_API_HASH.map(String::from))
}

/// Spawns the network thread and returns the request sender for the UI.
///
/// `demo=true` runs the canned offline backend (with a photo message so image
/// rendering can be tested too); `big=true` seeds the first demo chat with a
/// ~400-message history so scroll performance can be exercised (the 5-message
/// demo chat never reproduces the lag of a real history). `false` connects to
/// the real account.
pub fn spawn_network(demo: bool, big: bool, notify: Arc<NotifyPref>) -> UnboundedSender<Request> {
    let (ui_tx, ui_rx) = mpsc::unbounded_channel::<UiMessage>();
    let (req_tx, mut req_rx) = mpsc::unbounded_channel::<Request>();
    let net_tx = req_tx.clone();
    {
        let mut guard = UI_RX.lock().expect("UI_RX lock");
        *guard = Some(ui_rx);
    }

    std::thread::Builder::new()
        .stack_size(1 << 20)
        .name("network".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("tokio runtime");
            rt.block_on(async move {
                if demo {
                    serve_demo(&ui_tx, &mut req_rx, big).await;
                    std::future::pending::<()>().await;
                }
                let session_path = session_path();
                let session = Arc::new(load_or_new(&session_path));
                let env = load_env(&env_path());
                let api_id = api_id(&env).expect("API_ID");
                let api_hash = api_hash(&env);
                let mut tg = match Telegram::connect(session.clone(), api_id).await {
                    Ok(tg) => tg,
                    Err(e) => {
                        let _ = ui_tx.send(UiMessage::Error(format!("Could not connect: {e}")));
                        std::future::pending::<()>().await;
                        return;
                    }
                };

                if !tg.is_authorized().await.unwrap_or(false) {
                    // Generation counter: every Start/Cancel invalidates any
                    // still-running QR poller of a previous generation.
                    let qr_cancel = Arc::new(std::sync::atomic::AtomicU64::new(0));
                    serve_login(
                        &tg,
                        session.clone(),
                        api_id,
                        api_hash.as_deref(),
                        &ui_tx,
                        &mut req_rx,
                        qr_cancel,
                    )
                    .await;
                    let _ = tg::session::save(&session, &session_path);
                }

                // Login is done (or a valid session was loaded): flip the UI
                // off the frozen QR page onto a "Loading chats…" state while
                // get_me + get_dialogs run, so the post-scan wait is visible.
                let _ = ui_tx.send(UiMessage::Connecting);
                let _ = tg.client().get_me().await;
                let updates_rx = tg.take_updates();
                let tg = Arc::new(tg);

                let mut peers: HashMap<i64, (String, PeerRef)> = HashMap::new();
                match refresh_dialogs(&tg, &ui_tx, &mut peers).await {
                    Ok(()) => {
                        // Warm the avatar cache in the background.
                        let net_tx = net_tx.clone();
                        let ui_tx2 = ui_tx.clone();
                        let peers2 = peers.clone();
                        tokio::task::spawn(async move {
                            for id in peers2.keys() {
                                let _ = net_tx.send(Request::DownloadAvatar { chat_id: *id });
                            }
                            // Populate any already-downloaded avatars immediately.
                            for (id, path) in avatar_files() {
                                let _ = ui_tx2.send(UiMessage::AvatarReady {
                                    chat_id: id,
                                    path: Some(path),
                                });
                            }
                        });
                        serve(tg, updates_rx, &ui_tx, &mut req_rx, &mut peers, &notify).await;
                    }
                    Err(e) => {
                        let _ = ui_tx.send(UiMessage::Error(format!("Could not load chats: {e}")));
                    }
                }
                std::future::pending::<()>().await;
            });
        })
        .expect("spawn network thread");

    req_tx
}

/// Iced subscription: a stream over the network's `UiMessage` channel.
pub fn network_subscription() -> iced::Subscription<crate::Message> {
    use iced::futures::stream::{poll_fn, Stream};
    use std::task::Poll;

    fn stream() -> impl Stream<Item = crate::Message> {
        // Take the receiver out of the static once; the app only runs one
        // subscription instance.
        let mut rx = UI_RX
            .lock()
            .expect("UI_RX lock")
            .take()
            .expect("UI_RX initialized before app run");
        poll_fn(move |cx| match rx.poll_recv(cx) {
            Poll::Ready(Some(msg)) => Poll::Ready(Some(crate::Message::Ui(msg))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        })
    }
    iced::Subscription::run(stream)
}

/// Sign-in flow (phone → code → 2FA), plus QR sign-in start/cancel routing.
///
/// Returns once the user is signed in (phone/2FA arm, or the QR poller
/// flipping `qr_success`) so the caller can save the session and enter the
/// main `serve()` loop. The QR poller runs detached; it signals completion
/// through a `watch` channel instead of holding `req_rx` hostage.
#[allow(clippy::too_many_arguments)]
async fn serve_login(
    tg: &Telegram,
    session: Arc<FileSession>,
    api_id: i32,
    api_hash: Option<&str>,
    ui_tx: &mpsc::UnboundedSender<UiMessage>,
    req_rx: &mut mpsc::UnboundedReceiver<Request>,
    qr_cancel: Arc<std::sync::atomic::AtomicU64>,
) {
    let mut token: Option<LoginToken> = None;
    let mut password: Option<PasswordToken> = None;
    // Flipped to true by the QR poller on `auth.LoginToken#Success`; the
    // generation-counter cancellation (`qr_cancel`) stays the only way a
    // poller stops otherwise.
    let (qr_success_tx, qr_success_rx) = tokio::sync::watch::channel(false);

    loop {
        // QR sign-in succeeded elsewhere: the login phase is over, hand
        // control (and `req_rx`) back to the caller.
        if *qr_success_rx.borrow() {
            return;
        }
        let pending: Vec<Request> = std::iter::from_fn(|| req_rx.try_recv().ok()).collect();
        for req in pending {
            match req {
                Request::LoginPhone { phone } => {
                    let Some(hash) = api_hash else {
                        let _ = ui_tx.send(UiMessage::Error(
                            "API_HASH is missing — rebuild with TG_API_HASH or add it to .env"
                                .to_string(),
                        ));
                        continue;
                    };
                    match tg.request_login_code(hash, &phone).await {
                        Ok(t) => {
                            token = Some(t);
                            password = None;
                            let _ = ui_tx.send(UiMessage::LoginCodeRequired);
                        }
                        Err(e) => {
                            let _ = ui_tx
                                .send(UiMessage::Error(format!("Could not send the code: {e}")));
                        }
                    }
                }
                Request::LoginCode { code } => {
                    let Some(t) = token.as_ref() else {
                        let _ = ui_tx.send(UiMessage::Error(
                            "No code request in progress — enter your phone again".to_string(),
                        ));
                        continue;
                    };
                    match tg.sign_in(t, &code).await {
                        Ok(Ok(())) => {
                            let _ = ui_tx.send(UiMessage::LoginOk {
                                name: String::new(),
                            });
                            return;
                        }
                        Ok(Err(SignInError::PasswordRequired(tok))) => {
                            let hint = tok.hint().map(|s| s.to_string()).unwrap_or_default();
                            password = Some(tok);
                            let _ = ui_tx.send(UiMessage::LoginPasswordRequired { hint });
                        }
                        Ok(Err(SignInError::InvalidCode)) => {
                            let _ =
                                ui_tx.send(UiMessage::Error("Invalid code, try again".to_string()));
                        }
                        Ok(Err(SignInError::SignUpRequired)) => {
                            let _ = ui_tx.send(UiMessage::Error(
                                "This number is not registered. Sign up in the official Telegram app first (free)"
                                    .to_string(),
                            ));
                        }
                        Ok(Err(e)) => {
                            let _ = ui_tx.send(UiMessage::Error(format!("Sign in failed: {e}")));
                        }
                        Err(e) => {
                            let _ = ui_tx.send(UiMessage::Error(format!("Sign in failed: {e}")));
                        }
                    }
                }
                Request::LoginPassword { password: pwd } => {
                    let Some(t) = password.take() else { continue };
                    match tg.check_password(t, &pwd).await {
                        Ok(Ok(())) => {
                            let _ = ui_tx.send(UiMessage::LoginOk {
                                name: String::new(),
                            });
                            return;
                        }
                        Ok(Err(new_token)) => {
                            password = Some(new_token);
                            let _ = ui_tx
                                .send(UiMessage::Error("Wrong password, try again".to_string()));
                        }
                        Err(e) => {
                            let _ = ui_tx.send(UiMessage::Error(format!("2FA failed: {e}")));
                        }
                    }
                }
                Request::QrLoginStart => {
                    let Some(hash) = api_hash else {
                        let _ = ui_tx.send(UiMessage::QrLoginFailed {
                            error:
                                "API_HASH is missing — rebuild with TG_API_HASH or add it to .env"
                                    .to_string(),
                        });
                        continue;
                    };
                    // A new generation invalidates any previous poll loop.
                    let gen = qr_cancel.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                    start_qr_login(
                        tg.client().clone(),
                        session.clone(),
                        gen,
                        api_id,
                        hash.to_string(),
                        ui_tx.clone(),
                        qr_cancel.clone(),
                        qr_success_tx.clone(),
                    );
                }
                Request::QrLoginCancel => {
                    qr_cancel.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                _ => {}
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// Detached QR sign-in poller: exports a login token, shows it as a QR PNG,
/// then keeps re-importing it every [`QR_POLL_INTERVAL`] until the phone scans
/// (server flips the token to a confirmed state), another device authorizes
/// (success), or the session fails/is cancelled. Runs on its own task so the
/// request loop stays responsive while the server holds the polls.
#[allow(clippy::too_many_arguments)]
fn start_qr_login(
    client: grammers_client::Client,
    session: Arc<FileSession>,
    gen: u64,
    api_id: i32,
    api_hash: String,
    ui_tx: mpsc::UnboundedSender<UiMessage>,
    cancel: Arc<std::sync::atomic::AtomicU64>,
    success: tokio::sync::watch::Sender<bool>,
) {
    tokio::spawn(async move {
        use std::sync::atomic::Ordering;
        let mut current: Option<Vec<u8>> = None;
        // DC to import the login token on. `None` = home DC (default). Set once
        // the server answers `LoginTokenMigrateTo` so subsequent imports are
        // sent to the datacenter that actually owns the token (a token imported
        // on the wrong DC never reaches `Success`).
        let mut login_dc: Option<i32> = None;
        // Backoff grows while polls keep failing; the QR stays visible so a
        // scan still works even if the server is momentarily rejecting polls.
        let mut backoff = QR_POLL_INTERVAL;
        let mut consecutive_errors: u32 = 0;
        // Previous QR PNG on disk; deleted once the replacement is on screen
        // so rotations don't accumulate files in the cache dir.
        let mut last_png: Option<std::path::PathBuf> = None;
        // Unchanged-token polls are logged only every N iterations (they
        // recur every QR_POLL_INTERVAL while no scan/confirm happens), so a
        // stuck poller is audible on stderr without flooding a normal session.
        let mut unchanged = 0u32;
        let dir = cache_dir().join("media");
        loop {
            if cancel.load(Ordering::SeqCst) != gen {
                return;
            }
            let res = match current.as_ref() {
                None => export_login_token(&client, api_id, &api_hash).await,
                Some(bytes) => match login_dc {
                    Some(dc) => import_login_token_in_dc(&client, dc, bytes.clone()).await,
                    None => import_login_token(&client, bytes.clone()).await,
                },
            };
            match res {
                Ok(tl::enums::auth::LoginToken::Token(tok)) => {
                    consecutive_errors = 0;
                    backoff = QR_POLL_INTERVAL;
                    if current.as_deref() != Some(&tok.token) {
                        unchanged = 0;
                        current = Some(tok.token.clone());
                        eprintln!(
                            "[telegram-rs] qr: new login token {}",
                            short_hash(&tok.token)
                        );
                        let png = qr_png_bytes(&login_payload(&tok.token));
                        match png {
                            Ok(bytes) => {
                                let _ = std::fs::create_dir_all(&dir);
                                // Unique name per token: the UI caches the
                                // decoded image by path (`Handle::from_path`),
                                // so rewriting one file would show a stale QR
                                // after a token refresh.
                                let path =
                                    dir.join(format!("login-qr-{}.png", short_hash(&tok.token)));
                                match std::fs::write(&path, bytes) {
                                    Ok(()) => {
                                        let _ = ui_tx.send(UiMessage::QrCodeReady {
                                            path: path.to_string_lossy().into_owned(),
                                        });
                                        // The UI has already switched to the new
                                        // path (messages are processed in order),
                                        // so the previous file can go.
                                        if let Some(old) = last_png.take() {
                                            let _ = std::fs::remove_file(old);
                                        }
                                        last_png = Some(path);
                                    }
                                    Err(e) => {
                                        let _ = ui_tx.send(UiMessage::QrLoginFailed {
                                            error: format!("Could not save the QR code: {e}"),
                                        });
                                        return;
                                    }
                                }
                            }
                            Err(e) => {
                                let _ = ui_tx.send(UiMessage::QrLoginFailed {
                                    error: format!("Could not render the QR code: {e}"),
                                });
                                return;
                            }
                        }
                    } else {
                        unchanged += 1;
                        if unchanged.is_multiple_of(QR_LOG_UNCHANGED_EVERY) {
                            eprintln!(
                                "[telegram-rs] qr: same token still pending (poll #{unchanged})"
                            );
                        }
                    }
                }
                Ok(tl::enums::auth::LoginToken::MigrateTo(mig)) => {
                    consecutive_errors = 0;
                    backoff = QR_POLL_INTERVAL;
                    // The token belongs to `mig.dc_id`, not the home DC. Import
                    // it on that DC; importing it here would keep failing
                    // forever ("importing login token") because the account was
                    // migrated. `login_dc` sticks for the rest of the login so
                    // every subsequent poll targets the right DC until Success.
                    login_dc = Some(mig.dc_id);
                    current = Some(mig.token.clone());
                    // Repoint the session's home DC at the migrated DC so the
                    // post-login fetches (get_me / get_dialogs) and the saved
                    // session file all target the DC that owns the account —
                    // otherwise the chat list comes back empty and a relaunch
                    // shows the QR again.
                    session.set_home_dc_id(mig.dc_id).await;
                    eprintln!(
                        "[telegram-rs] qr: server asked to migrate login to DC {} \
                         (token {}), now importing there",
                        mig.dc_id,
                        short_hash(&mig.token)
                    );
                }
                Ok(tl::enums::auth::LoginToken::Success(success_res)) => {
                    let name = authorization_user_name(&success_res.authorization);
                    eprintln!("[telegram-rs] qr: SUCCESS — finalizing login (self: {name})");
                    let _ = ui_tx.send(UiMessage::LoginOk { name });
                    // Tell serve_login to return: the caller then saves the
                    // session, refreshes dialogs and enters the main loop.
                    let _ = success.send(true);
                    return;
                }
                Err(e) => {
                    // Do NOT blank the QR here: a transient failure (flood,
                    // network blip) shouldn't kill a still-scanable code. Keep
                    // the last QR on screen, back off, and keep polling.
                    consecutive_errors += 1;
                    // After several failures the token may be stale/expired
                    // server-side: drop it so we re-export a fresh one.
                    if consecutive_errors >= QR_REFRESH_AFTER_ERRORS {
                        current = None;
                        login_dc = None;
                        consecutive_errors = 0;
                    }
                    backoff = (backoff * 2).min(QR_POLL_MAX_BACKOFF);
                    eprintln!("[telegram-rs] qr sign-in poll failed, backing off: {e}");
                    tokio::time::sleep(backoff).await;
                    continue;
                }
            }
            tokio::time::sleep(QR_POLL_INTERVAL).await;
        }
    });
}

/// 64-bit FNV-1a, hex-encoded: short collision-resistant suffix used to give
/// each QR token its own PNG filename (the UI caches decoded images by path).
pub(crate) fn short_hash(bytes: &[u8]) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{h:016x}")
}

/// Display name ("First Last") of the user inside an `auth.Authorization`.
fn authorization_user_name(authorization: &tl::enums::auth::Authorization) -> String {
    match authorization {
        tl::enums::auth::Authorization::Authorization(a) => match &a.user {
            tl::enums::User::User(u) => [
                u.first_name.clone().unwrap_or_default(),
                u.last_name.clone().unwrap_or_default(),
            ]
            .into_iter()
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join(" "),
            tl::enums::User::Empty(_) => String::new(),
        },
        tl::enums::auth::Authorization::SignUpRequired(_) => String::new(),
    }
}

/// Shared download cache: one map keyed by [`DownloadTarget`] instead of
/// parallel photo/document/sticker/thumbnail maps, plus sticker document
/// references (for re-sending) and MTProto transfer concurrency caps.
struct Downloads {
    paths: Mutex<HashMap<DownloadTarget, String>>,
    /// Document references seen in the picker listing:
    /// `doc_id -> (access_hash, file_reference)`, needed by `SendSticker`.
    sticker_refs: Mutex<HashMap<i64, (i64, Vec<u8>)>>,
    sem: Arc<Semaphore>,
    /// User-initiated downloads and picker thumbnails use their own budget so
    /// they never queue behind background photo/sticker prefetching.
    thumb_sem: Arc<Semaphore>,
}

impl Downloads {
    fn new() -> Self {
        Self {
            paths: Mutex::new(HashMap::new()),
            sticker_refs: Mutex::new(HashMap::new()),
            sem: Arc::new(Semaphore::new(DOWNLOAD_CONCURRENCY)),
            thumb_sem: Arc::new(Semaphore::new(DOWNLOAD_CONCURRENCY)),
        }
    }

    fn get(&self, target: DownloadTarget) -> Option<String> {
        self.paths.lock().unwrap().get(&target).cloned()
    }
}

/// Sort used by the network loop so `OpenChat` (history loading) is always
/// handled before slower background work (avatar downloads) in the same batch.
fn prioritize(pending: &mut [Request]) {
    pending.sort_by_key(|r| !matches!(r, Request::OpenChat { .. }));
}

/// Splits a core `MediaKind` into the bridge's photo / document / sticker
/// triple.
fn media_to_row(
    media: Option<tg::model::MediaKind>,
) -> (Option<(u32, u32)>, Option<DocMeta>, Option<StickerMeta>) {
    use crate::bridge::DocKind;
    use tg::model::MediaKind as MK;
    match media {
        Some(MK::Photo { width, height }) => (Some((width, height)), None, None),
        Some(MK::Document { name, size }) => (
            None,
            Some(DocMeta {
                name,
                size,
                kind: DocKind::File,
                duration: None,
            }),
            None,
        ),
        Some(MK::Video {
            name,
            size,
            duration,
        }) => (
            None,
            Some(DocMeta {
                name,
                size,
                kind: DocKind::Video,
                duration: Some(duration),
            }),
            None,
        ),
        Some(MK::Gif { name, size }) => (
            None,
            Some(DocMeta {
                name,
                size,
                kind: DocKind::Gif,
                duration: None,
            }),
            None,
        ),
        Some(MK::Audio {
            name,
            size,
            voice,
            duration,
        }) => (
            None,
            Some(DocMeta {
                name,
                size,
                kind: DocKind::Audio { voice },
                duration: Some(duration).filter(|d| *d > 0.0),
            }),
            None,
        ),
        // Stickers are NOT a document card: frameless image rendering.
        Some(MK::Sticker { alt, .. }) => (None, None, Some(StickerMeta { alt })),
        None => (None, None, None),
    }
}

/// Maps a core `MessageInfo` to a display row: splits the media kind into
/// photo vs document, resolves forward origins against the dialog list and
/// reuses any already-cached photo path.
fn msg_row_from_info(
    m: tg::model::MessageInfo,
    chat_id: i64,
    downloads: &Downloads,
    peers: &HashMap<i64, (String, PeerRef)>,
) -> MsgRow {
    let (photo, doc, sticker) = media_to_row(m.media);
    let forwarded_from = m.forwarded.and_then(|f| {
        f.name.or_else(|| {
            f.chat_id
                .and_then(|id| peers.get(&id))
                .map(|(title, _)| title.clone())
        })
    });
    let sticker_path = if sticker.is_some() {
        downloads.get(DownloadTarget::Sticker { chat_id, msg_id: m.id })
    } else {
        None
    };
    let cached = |t: DownloadTarget, present: bool| present.then(|| downloads.get(t)).flatten();
    MsgRow {
        id: m.id,
        text: m.text,
        code: m.code,
        date: m.date,
        out: m.out,
        photo_path: cached(DownloadTarget::Photo { chat_id, msg_id: m.id }, photo.is_some()),
        photo,
        doc_path: cached(DownloadTarget::Doc { chat_id, msg_id: m.id }, doc.is_some()),
        doc,
        sticker,
        sticker_path,
        reply_to: m.reply_to,
        reply_to_top: m.reply_to_top,
        forwarded_from,
        uploading: None,
        upload_token: None,
        read: false,
        sender_name: m.sender_name,
        sender_id: m.sender_id,
        reactions: m.reactions,
        pinned: m.pinned,
    }
}

/// Reloads the dialog list from the server, refreshes the id→peer map and
/// pushes the updated list to the UI. Used at boot and after any chat-list
/// mutation (create / leave / delete / rename), so both the UI rows and the
/// peer cache stay consistent.
async fn refresh_dialogs(
    tg: &Telegram,
    ui_tx: &mpsc::UnboundedSender<UiMessage>,
    peers: &mut HashMap<i64, (String, PeerRef)>,
) -> anyhow::Result<()> {
    let dialogs = tg.get_dialogs().await?;
    peers.clear();
    let rows: Vec<ChatRow> = dialogs
        .iter()
        .filter_map(|d| {
            let id = d.id.bot_api_dialog_id()?;
            peers.insert(id, (d.title.clone(), d.peer_ref));
            Some(ChatRow {
                id,
                title: d.title.clone(),
                subtitle: d.last_message.clone().unwrap_or_default(),
                date: d.last_date.unwrap_or(0),
                unread: d.unread_count,
                avatar_path: None,
            })
        })
        .collect();
    let _ = ui_tx.send(UiMessage::Dialogs(rows));
    Ok(())
}

/// Network loop: handles UI requests and real-time updates.
///
/// Interactive work (OpenChat, sends, edits…) is done inline with a priority
/// sort, so it is never queued behind slow downloads. Avatar and photo
/// thumbnails run in the background through [`Downloads`]' semaphore: awaiting
/// them one-by-one in this loop made a click on a chat take up to a minute
/// (every avatar of the dialog list downloaded first).
async fn serve(
    tg: Arc<Telegram>,
    updates_rx: tokio::sync::mpsc::Receiver<UpdatesLike>,
    ui_tx: &mpsc::UnboundedSender<UiMessage>,
    req_rx: &mut mpsc::UnboundedReceiver<Request>,
    peers: &mut HashMap<i64, (String, PeerRef)>,
    notify_pref: &NotifyPref,
) {
    let mut updates = match tg
        .client()
        .stream_updates(
            updates_rx,
            UpdatesConfiguration { catch_up: true },
        )
        .await
    {
        Ok(updates) => updates,
        Err(error) => {
            eprintln!("failed to initialize updates: {error}");
            return;
        }
    };

    let downloads = Arc::new(Downloads::new());

    let refresh = std::time::Duration::from_secs(15);
    let mut last_refresh = std::time::Instant::now();
    let mut open_id: Option<i64> = None;
    let mut open_sig: Option<(usize, String)> = None;
    // Bot-api id of the signed-in user, resolved lazily on the first
    // member-list fetch (sent to the UI as `MemberSelfId`).
    let mut self_id: Option<i64> = None;

    let save_every = std::time::Duration::from_secs(30);
    let mut last_save = std::time::Instant::now();
    let session = tg.session().clone();

    // Latest search request + when it was last actually run (throttle).
    let mut last_search: Option<(Option<i64>, String, std::time::Instant)> = None;

    let started = std::time::Instant::now();
    let grace = std::time::Duration::from_secs(10);

    loop {
        let pending_in: Vec<Request> = std::iter::from_fn(|| req_rx.try_recv().ok()).collect();

        // Coalesce Search requests (the UI sends one per keystroke): keep the
        // latest query per mode, and split them from the interactive work.
        let mut searches: Vec<(Option<i64>, String)> = Vec::new();
        let count = pending_in.len();
        let mut pending: Vec<Request> = Vec::with_capacity(count);
        for r in pending_in {
            match r {
                Request::Search { id, query } => {
                    searches.retain(|(m, _)| *m != id);
                    searches.push((id, query.trim().to_string()));
                }
                other => pending.push(other),
            }
        }
        prioritize(&mut pending);
        for req in pending {
            if let Request::OpenChat { id } = req {
                open_id = Some(id);
                open_sig = None;
            }
            handle_request(&tg, ui_tx, req, peers, &downloads, &mut self_id).await;
        }
        // Run throttled searches: re-running the same query within the window
        // is skipped (typing floods → one MTProto round-trip per pause).
        for (mode, query) in &searches {
            let throttled = last_search
                .as_ref()
                .is_some_and(|(m, q, t)| m == mode && q == query && t.elapsed() < SEARCH_THROTTLE);
            if throttled {
                continue;
            }
            last_search = Some((*mode, query.clone(), std::time::Instant::now()));
            handle_request(
                &tg,
                ui_tx,
                Request::Search {
                    id: *mode,
                    query: query.clone(),
                },
                peers,
                &downloads,
                &mut self_id,
            )
            .await;
        }

        if last_refresh.elapsed() >= refresh {
            last_refresh = std::time::Instant::now();
            if let Some(open) = open_id {
                if let Some((title, peer_ref)) = peers.get(&open) {
                    if let Ok(msgs) = tg.get_messages(peer_ref, MESSAGE_LIMIT).await {
                        let sig = (
                            msgs.len(),
                            msgs.iter()
                                .map(|m| format!("{}:{}", m.id, m.text.len()))
                                .collect::<String>(),
                        );
                        if Some(&sig) != open_sig.as_ref() {
                            open_sig = Some(sig);
                            let rows: Vec<MsgRow> = msgs
                                .iter()
                                .map(|m| msg_row_from_info(m.clone(), open, &downloads, peers))
                                .collect();
                            prefetch_media(&tg, ui_tx, &downloads, open, *peer_ref, &rows);
                            let _ = ui_tx.send(UiMessage::Messages {
                                id: open,
                                title: title.clone(),
                                rows,
                            });
                        }
                    }
                }
            }
        }

        if last_save.elapsed() >= save_every {
            last_save = std::time::Instant::now();
            if let Err(e) = tg::session::save(&session, &session_path()) {
                eprintln!("session save failed: {e}");
            }
        }

        if let Ok(Ok(update)) =
            tokio::time::timeout(std::time::Duration::from_millis(200), updates.next()).await
        {
            if started.elapsed() >= grace {
                // A message for a chat that is *not* open rings a desktop
                // notification.
                if let Update::NewMessage(ref msg) = update {
                    if let Some(peer) = msg.peer() {
                        let Some(cid) = peer.id().bot_api_dialog_id() else {
                            continue;
                        };
                        if open_id != Some(cid) && notify_pref.enabled() {
                            let title = peers
                                .get(&cid)
                                .map(|(t, _)| t.clone())
                                .unwrap_or_else(|| "Message".to_string());
                            notify_new_message(
                                open_id,
                                cid,
                                &title,
                                &crate::state::preview_text(msg.text(), &None, &None, &None),
                            );
                        }
                    }
                }
                handle_update(ui_tx, update, peers);
            }
        }
    }
}

fn handle_update(
    ui_tx: &mpsc::UnboundedSender<UiMessage>,
    update: Update,
    peers: &HashMap<i64, (String, PeerRef)>,
) {
    match update {
        Update::NewMessage(msg) => {
            if let Some(peer) = msg.peer() {
                let Some(chat_id) = peer.id().bot_api_dialog_id() else {
                    return;
                };
                let (photo, doc, sticker) =
                    media_to_row(tg::client::media_kind(msg.media().as_ref()));
                let forwarded_from = msg.forward_header().as_ref().and_then(|h| {
                    // Same resolution as history rows: the header's plain name
                    // wins, else look up the origin chat in the dialog list.
                    forward_name(h, peers)
                });
                // Sender name only matters in group-ish chats (same rule as
                // the history mapper in `tg`).
                let is_private = matches!(
                    msg.peer_id().kind(),
                    grammers_session::types::PeerKind::User
                );
                let sender_name = if is_private {
                    None
                } else {
                    msg.sender().and_then(|p| p.name()).map(str::to_string)
                };
                let sender_id = if is_private {
                    None
                } else {
                    msg.sender_id().and_then(|id| id.bot_api_dialog_id())
                };
                let reply_to_top = {
                    let m: &grammers_client::message::Message = &msg;
                    match &m.raw {
                        tl::enums::Message::Message(tl::types::Message {
                            reply_to: Some(tl::enums::MessageReplyHeader::Header(header)),
                            ..
                        }) => header.reply_to_top_id,
                        _ => None,
                    }
                };
                let _ = ui_tx.send(UiMessage::NewMessage {
                    chat_id,
                    row: MsgRow {
                        id: msg.id(),
                        text: msg.text().to_string(),
                        code: code_entities_of(&msg),
                        date: msg.date().as_second() as i32,
                        out: msg.outgoing(),
                        photo,
                        doc,
                        sticker,
                        reply_to: msg.reply_to_message_id(),
                        reply_to_top,
                        forwarded_from,
                        sender_name,
                        sender_id,
                        // Reactions arrive later as Update::MessageReactions.
                        ..MsgRow::text(0, "", 0, false)
                    },
                });
            }
        }
        Update::MessageEdited(msg) => {
            if let Some(peer) = msg.peer() {
                let Some(chat_id) = peer.id().bot_api_dialog_id() else {
                    return;
                };
                let _ = ui_tx.send(UiMessage::MessageEdited {
                    chat_id,
                    id: msg.id(),
                    text: msg.text().to_string(),
                    code: vec![],
                    date: msg.date().as_second() as i32,
                });
            }
        }
        Update::MessageDeleted(m) => {
            let _ = ui_tx.send(UiMessage::MessageDeleted {
                ids: m.messages().to_vec(),
            });
        }
        Update::Raw(raw) => match &*raw {
            grammers_client::tl::enums::Update::ReadHistoryInbox(u) => {
                let Some(id) = grammers_session::types::PeerId::from(u.peer.clone()).bot_api_dialog_id() else {
                    return;
                };
                let _ = ui_tx.send(UiMessage::UnreadCount {
                    chat_id: id,
                    count: u.still_unread_count.max(0),
                });
            }
            grammers_client::tl::enums::Update::ReadHistoryOutbox(u) => {
                let Some(id) = grammers_session::types::PeerId::from(u.peer.clone()).bot_api_dialog_id() else {
                    return;
                };
                let _ = ui_tx.send(UiMessage::ChatRead { id });
                let _ = ui_tx.send(UiMessage::OutboxRead {
                    chat_id: id,
                    max_id: u.max_id,
                });
            }
            grammers_client::tl::enums::Update::UserTyping(u) => {
                let Some(chat_id) = grammers_session::types::PeerId::user(u.user_id)
                    .and_then(|id| id.bot_api_dialog_id())
                else {
                    return;
                };
                let _ = ui_tx.send(UiMessage::PeerTyping {
                    chat_id,
                    typing: !action_is_cancel(&u.action),
                });
            }
            grammers_client::tl::enums::Update::ChatUserTyping(u) => {
                let Some(chat_id) = grammers_session::types::PeerId::chat(u.chat_id)
                    .and_then(|id| id.bot_api_dialog_id())
                else {
                    return;
                };
                let _ = ui_tx.send(UiMessage::PeerTyping {
                    chat_id,
                    typing: !action_is_cancel(&u.action),
                });
            }
            grammers_client::tl::enums::Update::ChannelUserTyping(u) => {
                let Some(chat_id) = grammers_session::types::PeerId::channel(u.channel_id)
                    .and_then(|id| id.bot_api_dialog_id())
                else {
                    return;
                };
                let _ = ui_tx.send(UiMessage::PeerTyping {
                    chat_id,
                    typing: !action_is_cancel(&u.action),
                });
            }
            grammers_client::tl::enums::Update::PinnedMessages(u) => {
                let Some(chat_id) = grammers_session::types::PeerId::from(u.peer.clone())
                    .bot_api_dialog_id()
                else {
                    return;
                };
                let _ = ui_tx.send(UiMessage::PinnedMessage {
                    chat_id,
                    msg_id: u.messages.last().copied(),
                });
            }
            grammers_client::tl::enums::Update::PinnedChannelMessages(u) => {
                let Some(chat_id) = grammers_session::types::PeerId::channel(u.channel_id)
                    .and_then(|id| id.bot_api_dialog_id())
                else {
                    return;
                };
                let _ = ui_tx.send(UiMessage::PinnedMessage {
                    chat_id,
                    msg_id: u.messages.last().copied(),
                });
            }
            grammers_client::tl::enums::Update::MessageReactions(u) => {
                // Reactions changed on an existing message (added/removed):
                // rebuild the chip list from the update's result set so the UI
                // reflects it without a full reload.
                let reactions = match &u.reactions {
                    grammers_client::tl::enums::MessageReactions::Reactions(r) => {
                        let mut chips = Vec::new();
                        for c in &r.results {
                            let grammers_client::tl::enums::ReactionCount::Count(c) = c;
                            if let grammers_client::tl::enums::Reaction::Emoji(e) = &c.reaction {
                                chips.push(crate::bridge::ReactionChip {
                                    emoji: e.emoticon.clone(),
                                    count: c.count as u32,
                                    chosen: c.chosen_order.is_some(),
                                });
                            }
                        }
                        chips
                    }
                };
                let Some(chat_id) = grammers_session::types::PeerId::from(u.peer.clone())
                    .bot_api_dialog_id()
                else {
                    return;
                };
                let _ = ui_tx.send(UiMessage::MessageReactions {
                    chat_id,
                    msg_id: u.msg_id,
                    reactions,
                });
            }
            _ => {}
        },
        _ => {}
    }
}

fn action_is_cancel(action: &grammers_client::tl::enums::SendMessageAction) -> bool {
    matches!(
        action,
        grammers_client::tl::enums::SendMessageAction::SendMessageCancelAction
    )
}

/// Resolves a raw forward header into a display name: the header's anonymous
/// `from_name` when present, else the origin chat's title from the dialog
/// list (covers the common "forwarded from a chat I know" case).
fn forward_name(
    header: &grammers_client::tl::enums::MessageFwdHeader,
    peers: &HashMap<i64, (String, PeerRef)>,
) -> Option<String> {
    let grammers_client::tl::enums::MessageFwdHeader::Header(h) = header;
    if let Some(name) = &h.from_name {
        return Some(name.clone());
    }
    let chat_id = h
        .from_id
        .as_ref()
        .and_then(|peer| grammers_session::types::PeerId::from(peer.clone()).bot_api_dialog_id())?;
    peers.get(&chat_id).map(|(title, _)| title.clone())
}

/// Looks up `id`'s peer or emits `"Unknown chat"` (the shared failure path for
/// peer-targeted requests).
fn lookup_peer(
    peers: &HashMap<i64, (String, PeerRef)>,
    ui_tx: &mpsc::UnboundedSender<UiMessage>,
    id: i64,
) -> Option<PeerRef> {
    match peers.get(&id).map(|(_, p)| *p) {
        Some(p) => Some(p),
        None => {
            let _ = ui_tx.send(UiMessage::Error("Unknown chat".to_string()));
            None
        }
    }
}

fn send_req_error(ui_tx: &mpsc::UnboundedSender<UiMessage>, err: &str, e: &anyhow::Error) {
    let _ = ui_tx.send(UiMessage::Error(format!("{err}: {e}")));
}

/// Runs a `Result<()>` operation on chat `id`; reports errors once instead of
/// repeating a 3-level peer/result match per request arm. Returns `Ok == true`.
async fn peer_exec<F, Fut>(
    peers: &HashMap<i64, (String, PeerRef)>,
    ui_tx: &mpsc::UnboundedSender<UiMessage>,
    id: i64,
    err: &str,
    f: F,
) -> bool
where
    F: FnOnce(PeerRef) -> Fut,
    Fut: Future<Output = anyhow::Result<()>>,
{
    match peers.get(&id).map(|(_, p)| *p) {
        Some(pr) => match f(pr).await {
            Ok(()) => true,
            Err(e) => {
                send_req_error(ui_tx, err, &e);
                false
            }
        },
        None => {
            let _ = ui_tx.send(UiMessage::Error("Unknown chat".to_string()));
            false
        }
    }
}

/// Runs a `Result<T>` operation on chat `id` and maps `Ok(T)` into a single
/// reply `UiMessage`, centralizing peer-missing and error reporting.
async fn peer_fetch<T, F, Fut, M>(
    peers: &HashMap<i64, (String, PeerRef)>,
    ui_tx: &mpsc::UnboundedSender<UiMessage>,
    id: i64,
    err: &str,
    f: F,
    map: M,
) where
    F: FnOnce(PeerRef) -> Fut,
    Fut: Future<Output = anyhow::Result<T>>,
    M: FnOnce(T) -> UiMessage,
{
    match peers.get(&id).map(|(_, p)| *p) {
        Some(pr) => match f(pr).await {
            Ok(v) => {
                let _ = ui_tx.send(map(v));
            }
            Err(e) => send_req_error(ui_tx, err, &e),
        },
        None => {
            let _ = ui_tx.send(UiMessage::Error("Unknown chat".to_string()));
        }
    }
}

async fn handle_request(
    tg: &Arc<Telegram>,
    ui_tx: &mpsc::UnboundedSender<UiMessage>,
    req: Request,
    peers: &mut HashMap<i64, (String, PeerRef)>,
    downloads: &Arc<Downloads>,
    self_id: &mut Option<i64>,
) {
    match req {
        Request::MarkRead { id } => {
            if let Some((_, peer_ref)) = peers.get(&id) {
                if tg.mark_read(peer_ref).await.is_ok() {
                    let _ = ui_tx.send(UiMessage::ChatRead { id });
                }
            }
        }
        Request::Typing { id, typing } => {
            if let Some((_, peer_ref)) = peers.get(&id) {
                let _ = tg.set_typing(peer_ref, typing).await;
            }
        }
        Request::OpenChat { id } => match peers.get(&id) {
            Some((title, peer_ref)) => match tg.get_messages(peer_ref, MESSAGE_LIMIT).await {
                Ok(messages) => {
                    let rows: Vec<MsgRow> = messages
                        .into_iter()
                        .map(|m| msg_row_from_info(m, id, downloads, peers))
                        .collect();
                    prefetch_media(tg, ui_tx, downloads, id, *peer_ref, &rows);
                    let _ = ui_tx.send(UiMessage::Messages {
                        id,
                        title: title.clone(),
                        rows,
                    });
                    if let Ok(pinned) = tg.get_pinned_message(peer_ref).await {
                        let _ = ui_tx.send(UiMessage::PinnedMessage {
                            chat_id: id,
                            msg_id: pinned.map(|p| p.id),
                        });
                    }
                }
                Err(e) => send_req_error(ui_tx, "Could not load messages", &e),
            },
            None => {
                let _ = ui_tx.send(UiMessage::Error("Unknown chat".to_string()));
            }
        },
        Request::DownloadAvatar { chat_id } => {
            if let Some((_, peer_ref)) = peers.get(&chat_id) {
                spawn_avatar(
                    tg.clone(),
                    ui_tx.clone(),
                    downloads.clone(),
                    chat_id,
                    *peer_ref,
                );
            }
        }
        Request::DownloadMedia(target) => match target {
            DownloadTarget::Doc { chat_id, .. }
            | DownloadTarget::Sticker { chat_id, .. }
            | DownloadTarget::Photo { chat_id, .. } => {
                if let Some(peer_ref) = lookup_peer(peers, ui_tx, chat_id) {
                    spawn_download(
                        tg.clone(),
                        ui_tx.clone(),
                        downloads.clone(),
                        target,
                        Some(peer_ref),
                    );
                }
            }
            DownloadTarget::StickerThumb { .. } => {
                spawn_download(
                    tg.clone(),
                    ui_tx.clone(),
                    downloads.clone(),
                    target,
                    None,
                );
            }
        },
        Request::SendMessage { id, text, reply_to, schedule_at } => {
            let schedule = schedule_at.map(|secs| {
                std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(secs as u64)
            });
            peer_exec(peers, ui_tx, id, "Send failed", |p| async move {
                tg.send_message(&p, &text, reply_to, schedule).await
            })
            .await;
        }
        Request::SendMedia {
            id,
            path,
            caption,
            is_photo: _,
            reply_to,
            token,
        } => {
            if let Some(peer_ref) = lookup_peer(peers, ui_tx, id) {
                spawn_upload(
                    tg.clone(),
                    ui_tx.clone(),
                    downloads.clone(),
                    id,
                    peer_ref,
                    std::path::PathBuf::from(path),
                    caption,
                    reply_to,
                    token,
                );
            }
        }
        Request::ForwardMessage {
            from_chat,
            msg_id,
            to_chat,
        } => match (peers.get(&from_chat), peers.get(&to_chat)) {
            (Some((_, from_peer)), Some((_, to_peer))) => {
                if let Err(e) = tg.forward_message(from_peer, msg_id, to_peer).await {
                    send_req_error(ui_tx, "Forward failed", &e);
                }
            }
            _ => {
                let _ = ui_tx.send(UiMessage::Error("Unknown chat".to_string()));
            }
        },
        Request::SendReaction { id, msg_id, emoji } => {
            peer_exec(peers, ui_tx, id, "Reaction failed", |p| async move {
                tg.send_reaction(&p, msg_id, &emoji).await
            })
            .await;
        }
        Request::SendSticker {
            id,
            doc_id,
            access_hash,
        } => {
            if let Some(peer_ref) = lookup_peer(peers, ui_tx, id) {
                let file_reference = downloads
                    .sticker_refs
                    .lock()
                    .unwrap()
                    .get(&doc_id)
                    .map(|(_, r)| r.clone())
                    .unwrap_or_default();
                if let Err(e) = tg
                    .send_sticker(&peer_ref, doc_id, access_hash, file_reference, None)
                    .await
                {
                    send_req_error(ui_tx, "Send failed", &e);
                }
            }
        }
        Request::GetStickerSets => match tg.sticker_sets().await {
            Ok(sets) => {
                // Remember the document references so picker clicks can re-send.
                {
                    let mut refs = downloads.sticker_refs.lock().unwrap();
                    refs.clear();
                    for set in &sets {
                        for d in &set.docs {
                            refs.insert(d.id, (d.access_hash, d.file_reference.clone()));
                        }
                    }
                }
                let bridge_sets: Vec<StickerSetBridge> = sets
                    .iter()
                    .map(|s| StickerSetBridge {
                        title: s.title.clone(),
                        short_name: s.short_name.clone(),
                        docs: s
                            .docs
                            .iter()
                            .map(|d| (d.id, d.access_hash, d.alt.clone()))
                            .collect(),
                    })
                    .collect();
                // Warm every thumbnail in the background; cells show a
                // placeholder until Downloaded streams in.
                for s in &sets {
                    for d in &s.docs {
                        spawn_download(
                            tg.clone(),
                            ui_tx.clone(),
                            downloads.clone(),
                            DownloadTarget::StickerThumb { doc_id: d.id },
                            None,
                        );
                    }
                }
                let _ = ui_tx.send(UiMessage::StickerSets(bridge_sets));
            }
            Err(e) => send_req_error(ui_tx, "Could not load sticker packs", &e),
        },
        Request::GetMe => match tg.get_me().await {
            Ok(p) => {
                let _ = ui_tx.send(UiMessage::MyProfile(p));
            }
            Err(e) => send_req_error(ui_tx, "Could not load profile", &e),
        },
        Request::UpdateProfile {
            first_name,
            last_name,
            bio,
        } => {
            if let Err(e) = tg.update_profile(first_name, last_name, bio).await {
                send_req_error(ui_tx, "Could not update profile", &e);
            }
            // Echo the refreshed profile either way (server state is the truth).
            match tg.get_me().await {
                Ok(p) => {
                    let _ = ui_tx.send(UiMessage::MyProfile(p));
                }
                Err(e) => send_req_error(ui_tx, "Could not load profile", &e),
            }
        }
        Request::GetSessions => match tg.sessions().await {
            Ok(list) => {
                let _ = ui_tx.send(UiMessage::Sessions(list));
            }
            Err(e) => send_req_error(ui_tx, "Could not list sessions", &e),
        },
        Request::RevokeSession { hash } => match tg.revoke_session(hash).await {
            Ok(()) => {
                let _ = ui_tx.send(UiMessage::SessionRevoked { hash });
            }
            Err(e) => send_req_error(ui_tx, "Could not revoke session", &e),
        },
        Request::ClearCache => {
            clear_cache_dirs();
            let _ = ui_tx.send(UiMessage::CacheCleared {
                bytes: cache_bytes_on_disk(),
            });
        }
        Request::LogOut => {
            // Best-effort server-side logout; local session is dropped either way.
            let _ = tg.log_out().await;
            purge_session_file();
            let _ = ui_tx.send(UiMessage::LoggedOut);
        }
        Request::Search { id, query } => {
            if query.is_empty() {
                let _ = ui_tx.send(UiMessage::SearchResults {
                    id,
                    query: String::new(),
                    hits: Vec::new(),
                });
                return;
            }
            let from = id.and_then(|cid| peers.get(&cid).map(|(t, p)| (cid, t.clone(), *p)));
            let hits = match from {
                Some((chat_id, title, peer_ref)) => {
                    match tg.search_chat(&peer_ref, &query, SEARCH_LIMIT).await {
                        Ok(hits) => hits
                            .into_iter()
                            .map(|m| SearchHit {
                                chat_id,
                                chat_title: title.clone(),
                                row: msg_row_from_info(m, chat_id, downloads, peers),
                            })
                            .collect(),
                        Err(e) => {
                            send_req_error(ui_tx, "Search failed", &e);
                            return;
                        }
                    }
                }
                None => match tg.search_global(&query, SEARCH_LIMIT).await {
                    Ok(hits) => hits
                        .into_iter()
                        .map(|g| SearchHit {
                            chat_id: g.peer_id,
                            chat_title: peers
                                .get(&g.peer_id)
                                .map(|(t, _)| t.clone())
                                .unwrap_or_else(|| "Chat".to_string()),
                            row: msg_row_from_info(g.msg, g.peer_id, downloads, peers),
                        })
                        .collect(),
                    Err(e) => {
                        send_req_error(ui_tx, "Search failed", &e);
                        return;
                    }
                },
            };
            let _ = ui_tx.send(UiMessage::SearchResults { id, query, hits });
        }
        Request::EditMessage { id, msg_id, text } => {
            peer_exec(peers, ui_tx, id, "Edit failed", |p| async move {
                tg.edit_message(&p, msg_id, &text).await
            })
            .await;
        }
        Request::DeleteMessage { id, msg_id } => {
            peer_exec(peers, ui_tx, id, "Delete failed", |p| async move {
                tg.delete_message(&p, msg_id).await
            })
            .await;
        }
        Request::PinMessage { id, msg_id, pin } => {
            peer_fetch(
                peers,
                ui_tx,
                id,
                "Pin failed",
                |p| async move {
                    if pin {
                        tg.pin_message(&p, msg_id).await
                    } else {
                        tg.unpin_message(&p, msg_id).await
                    }
                },
                |_| UiMessage::PinnedMessage {
                    chat_id: id,
                    msg_id: pin.then_some(msg_id),
                },
            )
            .await;
        }
        Request::CreateChannel {
            title,
            about,
            megagroup,
            members,
        } => {
            let result: anyhow::Result<i64> = if megagroup {
                let refs: Vec<PeerRef> = members
                    .iter()
                    .filter_map(|m| peers.get(m).map(|(_, p)| *p))
                    .collect();
                if refs.is_empty() {
                    tg.create_channel(&title, &about, true).await
                } else {
                    match tg.create_group(&title, &refs).await {
                        Ok(id) => Ok(id),
                        Err(_) => tg.create_channel(&title, &about, true).await,
                    }
                }
            } else {
                tg.create_channel(&title, &about, false).await
            };
            match result {
                Ok(id) => {
                    let _ = refresh_dialogs(tg, ui_tx, peers).await;
                    let _ = ui_tx.send(UiMessage::ChatCreated { id });
                }
                Err(e) => send_req_error(ui_tx, "Could not create chat", &e),
            }
        }
        Request::LeaveChat { id } | Request::DeleteChat { id } => {
            let result = match peers.get(&id) {
                Some((_, peer_ref)) => tg.leave_chat(peer_ref).await,
                None => Err(anyhow::anyhow!("unknown chat")),
            };
            match result {
                Ok(()) => {
                    peers.remove(&id);
                    let _ = refresh_dialogs(tg, ui_tx, peers).await;
                    let _ = ui_tx.send(UiMessage::ChatGone { id });
                }
                Err(e) => send_req_error(ui_tx, "Could not remove the chat", &e),
            }
        }
        Request::EditChatTitle { id, title } => {
            if peer_exec(peers, ui_tx, id, "Rename failed", |p| async move {
                tg.edit_chat_title(&p, &title).await
            })
            .await
            {
                let _ = refresh_dialogs(tg, ui_tx, peers).await;
            }
        }
        Request::GetChatInfo { id } => {
            peer_fetch(peers, ui_tx, id, "Could not load info", |p| async move {
                tg.get_chat_detail(&p).await
            }, UiMessage::ChatInfo)
            .await;
        }
        Request::SetMuted { id, muted } => {
            if let Some((_, peer_ref)) = peers.get(&id) {
                if let Err(e) = tg.set_muted(peer_ref, muted).await {
                    send_req_error(ui_tx, "Could not update mute", &e);
                }
            }
        }
        Request::SetBlocked { id, blocked } => {
            if let Some((_, peer_ref)) = peers.get(&id) {
                if let Err(e) = tg.set_blocked(peer_ref, blocked).await {
                    send_req_error(ui_tx, "Could not update block status", &e);
                }
            }
        }
        Request::GetPrivacy { key } => match tg.get_privacy(key).await {
            Ok(preset) => {
                let _ = ui_tx.send(UiMessage::Privacy { key, preset });
            }
            Err(e) => send_req_error(ui_tx, "Could not read privacy setting", &e),
        },
        Request::SetPrivacy { key, preset } => {
            if let Err(e) = tg.set_privacy(key, preset).await {
                send_req_error(ui_tx, "Could not update privacy setting", &e);
            }
        }
        Request::GetParticipants { id } => {
            if let Some(peer_ref) = lookup_peer(peers, ui_tx, id) {
                match tg.get_participants(&peer_ref, 200).await {
                    Ok(rows) => {
                        if self_id.is_none() {
                            *self_id = tg.self_user_id().await.ok();
                            if let Some(sid) = *self_id {
                                let _ = ui_tx.send(UiMessage::MemberSelfId { id: sid });
                            }
                        }
                        let _ = ui_tx.send(UiMessage::Participants(rows));
                    }
                    Err(e) => send_req_error(ui_tx, "Could not load members", &e),
                }
            }
        }
        Request::KickParticipant { id, user_id } => {
            peer_fetch(
                peers,
                ui_tx,
                id,
                "Kick failed",
                |p| async move { tg.kick_participant(&p, user_id).await },
                |_| UiMessage::ParticipantKicked { user_id },
            )
            .await;
        }
        Request::AdminMember { id, user_id, action } => {
            let err_label = format!("{} failed", action.label());
            peer_fetch(
                peers,
                ui_tx,
                id,
                &err_label,
                |p| async move {
                    match action {
                        AdminAction::Promote | AdminAction::Demote => {
                            tg.set_admin(&p, user_id, action == AdminAction::Promote).await
                        }
                        AdminAction::Ban | AdminAction::Remove => {
                            tg.ban_member(&p, user_id, action == AdminAction::Remove).await
                        }
                    }
                },
                |_| UiMessage::MemberUpdated { chat_id: id, user_id },
            )
            .await;
        }
        Request::GetTopics { id } => {
            if let Some(peer_ref) = lookup_peer(peers, ui_tx, id) {
                let forum = tg.is_forum(&peer_ref).await.unwrap_or(false);
                let topics = if forum {
                    tg.get_topics(&peer_ref).await.unwrap_or_default()
                } else {
                    Vec::new()
                };
                let _ = ui_tx.send(UiMessage::Topics { id, is_forum: forum, topics });
            }
        }
        Request::GetTopicMessages { id, topic_root } => {
            if let Some(peer_ref) = lookup_peer(peers, ui_tx, id) {
                match tg
                    .get_topic_messages(&peer_ref, topic_root, MESSAGE_LIMIT)
                    .await
                {
                    Ok(msgs) => {
                        let rows = msgs
                            .into_iter()
                            .map(|m| msg_row_from_info(m, id, downloads, peers))
                            .collect();
                        let _ = ui_tx.send(UiMessage::TopicMessages {
                            id,
                            root: topic_root,
                            rows,
                        });
                    }
                    Err(e) => send_req_error(ui_tx, "Could not load topic", &e),
                }
            }
        }
        Request::CreateTopic { id, title } => {
            if let Some(peer_ref) = lookup_peer(peers, ui_tx, id) {
                match tg.create_topic(&peer_ref, &title).await {
                    Ok(parsed) => {
                        let topics = tg.get_topics(&peer_ref).await.unwrap_or_default();
                        let _ = ui_tx.send(UiMessage::Topics {
                            id,
                            is_forum: true,
                            topics,
                        });
                        if let Some(t) = parsed {
                            let _ = ui_tx.send(UiMessage::TopicCreated { chat_id: id, topic: t });
                        }
                    }
                    Err(e) => send_req_error(ui_tx, "Could not create topic", &e),
                }
            }
        }
        Request::SendTopicMessage {
            id,
            text,
            topic_root,
        } => {
            peer_exec(peers, ui_tx, id, "Send failed", |p| async move {
                tg.send_to_topic(&p, &text, topic_root).await
            })
            .await;
        }
        Request::LoginPhone { .. }
        | Request::LoginCode { .. }
        | Request::LoginPassword { .. }
        | Request::QrLoginStart
        | Request::QrLoginCancel => {}
    }
}

/// Spawns a background avatar download (capped by the semaphore) and reports
/// the result to the UI.
fn spawn_avatar(
    tg: Arc<Telegram>,
    ui_tx: mpsc::UnboundedSender<UiMessage>,
    downloads: Arc<Downloads>,
    chat_id: i64,
    peer_ref: PeerRef,
) {
    tokio::spawn(async move {
        let _permit = downloads
            .sem
            .clone()
            .acquire_owned()
            .await
            .expect("download semaphore");
        let dir = cache_dir().join("avatars");
        let path = match tg.download_avatar(&peer_ref, &dir).await {
            Ok(p) => p.map(|p| p.to_string_lossy().into_owned()),
            Err(_) => None,
        };
        let _ = ui_tx.send(UiMessage::AvatarReady { chat_id, path });
    });
}

/// One cached background download for any message media or picker thumbnail;
/// reports completion once via [`UiMessage::Downloaded`].
fn spawn_download(
    tg: Arc<Telegram>,
    ui_tx: mpsc::UnboundedSender<UiMessage>,
    downloads: Arc<Downloads>,
    target: DownloadTarget,
    peer_ref: Option<PeerRef>,
) {
    if downloads.paths.lock().unwrap().contains_key(&target) {
        return;
    }
    // Picker thumbnails need their stored doc reference; bail before spawning.
    let thumb_ref = match target {
        DownloadTarget::StickerThumb { doc_id } => {
            match downloads.sticker_refs.lock().unwrap().get(&doc_id) {
                Some((h, r)) => Some((*h, r.clone())),
                None => {
                    eprintln!("sticker thumb {doc_id}: no stored reference");
                    return;
                }
            }
        }
        _ => None,
    };
    tokio::spawn(async move {
        // User-initiated docs and picker thumbs bypass the background prefetch queue.
        let sem = if matches!(
            target,
            DownloadTarget::Doc { .. } | DownloadTarget::StickerThumb { .. }
        ) {
            &downloads.thumb_sem
        } else {
            &downloads.sem
        };
        let _permit = sem.clone().acquire_owned().await.expect("download semaphore");
        let dir = match target {
            DownloadTarget::Photo { chat_id, .. } | DownloadTarget::Doc { chat_id, .. } => {
                cache_dir().join("media").join(chat_id.to_string())
            }
            DownloadTarget::Sticker { chat_id, .. } => {
                cache_dir().join("stickers").join(chat_id.to_string())
            }
            DownloadTarget::StickerThumb { .. } => cache_dir().join("stickers").join("thumbs"),
        };
        let result = match target {
            DownloadTarget::Photo { msg_id, .. } => {
                tg.download_photo(&peer_ref.expect("photo peer"), msg_id, &dir).await
            }
            DownloadTarget::Doc { msg_id, .. } => {
                tg.download_document(&peer_ref.expect("doc peer"), msg_id, &dir).await
            }
            DownloadTarget::Sticker { msg_id, .. } => {
                tg.download_sticker(&peer_ref.expect("sticker peer"), msg_id, &dir).await
            }
            DownloadTarget::StickerThumb { doc_id } => {
                let (hash, r) = thumb_ref.expect("thumb_ref checked above");
                tg.download_sticker_doc(doc_id, hash, r, &dir).await
            }
        };
        let path = match result {
            Ok(Some(p)) => {
                let s = p.to_string_lossy().into_owned();
                downloads
                    .paths
                    .lock()
                    .unwrap()
                    .insert(target, s.clone());
                Some(s)
            }
            Ok(None) => None,
            Err(e) => {
                eprintln!("download {target:?} failed: {e:#}");
                None
            }
        };
        let _ = ui_tx.send(UiMessage::Downloaded { target, path });
    });
}

/// Warms cached photo and sticker images for freshly loaded history rows.
fn prefetch_media(
    tg: &Arc<Telegram>,
    ui_tx: &mpsc::UnboundedSender<UiMessage>,
    downloads: &Arc<Downloads>,
    chat_id: i64,
    peer_ref: PeerRef,
    rows: &[MsgRow],
) {
    for m in rows {
        if m.photo.is_some() {
            spawn_download(
                tg.clone(),
                ui_tx.clone(),
                downloads.clone(),
                DownloadTarget::Photo { chat_id, msg_id: m.id },
                Some(peer_ref),
            );
        }
        if m.sticker.is_some() {
            spawn_download(
                tg.clone(),
                ui_tx.clone(),
                downloads.clone(),
                DownloadTarget::Sticker { chat_id, msg_id: m.id },
                Some(peer_ref),
            );
        }
    }
}

/// Spawns a background media upload + send, reporting progress to the UI
/// through the shared semaphore (uploads count as transfers like downloads).
#[allow(clippy::too_many_arguments)]
fn spawn_upload(
    tg: Arc<Telegram>,
    ui_tx: mpsc::UnboundedSender<UiMessage>,
    downloads: Arc<Downloads>,
    chat_id: i64,
    peer_ref: PeerRef,
    path: PathBuf,
    caption: String,
    reply_to: Option<i32>,
    token: u64,
) {
    tokio::spawn(async move {
        let _permit = downloads
            .sem
            .clone()
            .acquire_owned()
            .await
            .expect("download semaphore");
        // Progress callbacks hop through a std channel drained by a tiny
        // forwarder task: the upload callback is sync (`FnMut`) and must not
        // block on the async UI channel.
        let (progress_tx, mut progress_rx) = tokio::sync::mpsc::unbounded_channel::<f32>();
        let forwarder = tokio::spawn({
            let ui_tx = ui_tx.clone();
            async move {
                while let Some(p) = progress_rx.recv().await {
                    let _ = ui_tx.send(UiMessage::UploadProgress {
                        chat_id,
                        token,
                        progress: p,
                    });
                }
            }
        });
        let result = {
            let progress_tx = progress_tx.clone();
            tg.send_media(&peer_ref, &path, &caption, reply_to, move |sent, total| {
                let p = if total > 0 {
                    sent as f32 / total as f32
                } else {
                    1.0
                };
                let _ = progress_tx.send(p.clamp(0.0, 1.0));
            })
            .await
        };
        drop(progress_tx);
        let _ = forwarder.await;
        match result {
            Ok(_) => {
                let _ = ui_tx.send(UiMessage::UploadDone { chat_id, token });
            }
            Err(e) => {
                let _ = ui_tx.send(UiMessage::UploadDone { chat_id, token });
                let _ = ui_tx.send(UiMessage::Error(format!("Send failed: {e}")));
            }
        }
    });
}


/// Sends a desktop notification for a new message, unless it lands in the
/// currently open chat (that's visible already). Best-effort: any
/// notify-rust error is silently ignored.
pub fn notify_new_message(open_chat: Option<i64>, chat_id: i64, title: &str, preview: &str) {
    if open_chat == Some(chat_id) {
        return;
    }
    // Run the (blocking, D-Bus-backed) notify-rust call on its own OS thread.
    //
    // The sync `show()` path goes through `zbus::block_on`, which lazily builds a
    // fresh *multi-thread* tokio runtime and drives the future with it. If we call
    // it directly here we are running on the network thread, which has already
    // entered *its* current-thread runtime (`serve`/`spawn_network`). Tokio then
    // panics with "Cannot start a runtime from within a runtime"
    // (tokio multi_thread/mod.rs). That crash used to fire at random, whenever a
    // new-message notification arrived while the client was running a real session
    // (never in `--demo`, which has no notifications).
    //
    // Spawning a detached thread gives `zbus` its own clean thread to boot a
    // runtime on, so the notification is display-only work that can never panic
    // or block the network loop. Notifications are rare, so a throwaway thread
    // per notification is acceptable.
    let title = title.to_owned();
    let preview = preview.to_owned();
    std::thread::spawn(move || {
        let _ = notify_rust::Notification::new()
            .summary(&title)
            .body(&preview)
            .appname("tg")
            .show();
    });
}

/// Re-exported so `main.rs` can type the sender.
pub type UnboundedSender<T> = mpsc::UnboundedSender<T>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_data_dir_migrates_once() {
        let base = std::env::temp_dir().join(format!("telegram-rs-mig-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(base.join("tg")).unwrap();
        std::fs::write(base.join("tg").join(".tg.session"), "s").unwrap();

        // First call moves the legacy tree under the new name.
        let dir = migrate_legacy_data_dir(base.clone());
        assert_eq!(dir, base.join("telegram-rs"));
        assert!(dir.join(".tg.session").exists());
        assert!(!base.join("tg").exists());

        // Later calls are no-ops (existing dir is never clobbered).
        assert_eq!(migrate_legacy_data_dir(base.clone()), dir);

        // A fresh install has no legacy tree: nothing to do.
        let fresh = base.join("fresh-base");
        std::fs::create_dir_all(&fresh).unwrap();
        assert_eq!(
            migrate_legacy_data_dir(fresh.clone()),
            fresh.join("telegram-rs")
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn short_hash_is_stable_and_token_sensitive() {
        let a = [0u8; 32];
        let b = {
            let mut t = a;
            t[31] = 1;
            t
        };
        // Stable for the same token (idempotent re-renders keep one file)…
        assert_eq!(short_hash(&a), short_hash(&a));
        // …distinct per token (rotation must produce a new filename, else the
        // path-cached UI image would go stale), and always filename-safe.
        assert_ne!(short_hash(&a), short_hash(&b));
        let h = short_hash(&a);
        assert_eq!(h.len(), 16);
        assert!(h.bytes().all(|c| c.is_ascii_hexdigit()));
    }

    /// Regression guard for the network-thread crash:
    /// "Cannot start a runtime from within a runtime" (tokio multi_thread/mod.rs).
    ///
    /// The old bug: `notify_new_message` called `notify_rust::show()` (the blocking,
    /// D-Bus-backed path) directly on the network thread. That thread has *already*
    /// entered its own current-thread runtime (`serve`/`spawn_network`). notify-rust
    /// fans out to `zbus::block_on`, which lazily boots a fresh *multi-thread* tokio
    /// runtime and drives the future with it — building a runtime inside a runtime.
    /// Tokio panics *atomically*, before any D-Bus I/O happens, so the crash fired at
    /// random whenever a new-message notification arrived during a real session
    /// (never in `--demo`, which emits no notifications).
    ///
    /// The fix moves the `show()` call onto a detached thread, so zbus builds its
    /// runtime on a clean thread. This test reproduces the exact panic condition
    /// (a current-thread runtime entered on the caller thread) and asserts we get
    /// through it. It also passes without a D-Bus session (the spawned thread simply
    /// fails fast), which is why it's deterministic in CI.
    #[test]
    fn notification_off_main_runtime_does_not_panic() {
        // Drop any D-Bus session so the detached notify thread fails instantly and
        // silently instead of trying to reach a daemon (we only test the no-panic
        // property here; the only side effect is the best-effort error being ignored).
        let saved = std::env::var_os("DBUS_SESSION_BUS_ADDRESS");
        std::env::remove_var("DBUS_SESSION_BUS_ADDRESS");

        // Same shape as the real network thread: a current-thread runtime entered via
        // `block_on`. Before the fix this is where the nested-runtime panic fired.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // A notification for a chat that is NOT the open one is the real trigger.
            notify_new_message(Some(1), 2, "Sender", "New message");
        });

        // Still alive => we did not panic inside the runtime. Restore the env.
        if let Some(v) = saved {
            std::env::set_var("DBUS_SESSION_BUS_ADDRESS", v);
        }
    }

    #[test]
    fn media_to_row_classifies_document_kinds() {
        use crate::bridge::DocKind;
        // Video → DocKind::Video with duration.
        let (photo, doc, _) = media_to_row(Some(tg::model::MediaKind::Video {
            name: "v.mp4".into(),
            size: 10,
            duration: 42.0,
        }));
        assert!(photo.is_none());
        assert_eq!(doc.as_ref().map(|d| d.kind), Some(DocKind::Video));
        assert_eq!(doc.unwrap().duration, Some(42.0));
        // Voice → DocKind::Audio { voice: true }.
        let (_, doc, _) = media_to_row(Some(tg::model::MediaKind::Audio {
            name: "v.ogg".into(),
            size: 20,
            voice: true,
            duration: 12.0,
        }));
        assert_eq!(doc.as_ref().and_then(|d| d.duration), Some(12.0));
        assert_eq!(doc.unwrap().kind, DocKind::Audio { voice: true });
        // Plain file stays a file.
        let (_, doc, _) = media_to_row(Some(tg::model::MediaKind::Document {
            name: "f.pdf".into(),
            size: 30,
        }));
        assert_eq!(doc.unwrap().kind, DocKind::File);
    }

    #[test]
    fn media_to_row_classifies_stickers_as_frameless_media() {
        // A sticker is neither a photo nor a document card: it maps to its
        // own frameless slot carrying the emoji.
        let (photo, doc, sticker) = media_to_row(Some(tg::model::MediaKind::Sticker {
            name: String::new(),
            size: 1234,
            alt: "🎉".into(),
        }));
        assert!(photo.is_none());
        assert!(doc.is_none(), "stickers must not render as document cards");
        assert_eq!(sticker.map(|s| s.alt), Some("🎉".to_string()));
    }

    #[test]
    fn open_chat_requests_are_handled_first() {
        let mut pending = vec![
            Request::MarkRead { id: 1 },
            Request::OpenChat { id: 2 },
            Request::DownloadAvatar { chat_id: 3 },
            Request::OpenChat { id: 4 },
        ];
        prioritize(&mut pending);
        let first_opens: Vec<i64> = pending
            .iter()
            .take_while(|r| matches!(r, Request::OpenChat { .. }))
            .map(|r| match r {
                Request::OpenChat { id } => *id,
                _ => unreachable!(),
            })
            .collect();
        assert!(
            first_opens.contains(&2) && first_opens.contains(&4),
            "all OpenChat requests must be processed before slower work"
        );
        assert!(
            pending
                .iter()
                .skip(first_opens.len())
                .all(|r| !matches!(r, Request::OpenChat { .. })),
            "no OpenChat must remain after the non-OpenChat work"
        );
    }

    #[test]
    fn prioritize_is_stable_with_a_single_open_chat() {
        let mut pending = vec![
            Request::DownloadAvatar { chat_id: 1 },
            Request::OpenChat { id: 9 },
        ];
        prioritize(&mut pending);
        assert!(matches!(pending[0], Request::OpenChat { id: 9 }));
    }
}
