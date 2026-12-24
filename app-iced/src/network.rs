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
use tg::session::{load_secure_migrated, save_secure, FileSession};
use tokio::sync::mpsc;

use crate::accounts::{AccountId, AccountPaths};
use crate::bridge::{
    AccountEvent, ChatDetail, ChatKind, ChatRow, CodeSpan, DocKind, DocMeta, MsgRow, MyProfile,
    ParticipantRole, ParticipantRow, Request, SearchHit, SessionInfo, StickerMeta,
    StickerSetBridge, TopicRow, UiMessage,
};
use crate::qr_png::{login_payload, qr_png_bytes};

const ENV_FILE: &str = ".env";
const MESSAGE_LIMIT: usize = 200;
/// Cap on search results returned per query.
const SEARCH_LIMIT: usize = 30;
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

/// One independent runtime and event feed per account.
#[derive(Debug)]
pub struct NetworkHandle {
    pub account: AccountId,
    pub req_tx: UnboundedSender<Request>,
}

type EventReceiver = Arc<Mutex<Option<mpsc::UnboundedReceiver<AccountEvent>>>>;

static EVENT_RECEIVERS: std::sync::LazyLock<Mutex<HashMap<AccountId, EventReceiver>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

#[derive(Clone)]
struct AccountUiSender {
    account: AccountId,
    tx: mpsc::UnboundedSender<AccountEvent>,
}

impl AccountUiSender {
    fn send(
        &self,
        message: UiMessage,
    ) -> Result<(), mpsc::error::SendError<AccountEvent>> {
        self.tx.send(AccountEvent {
            account: self.account,
            message,
        })
    }

    fn error(&self, error: impl Into<String>) -> Result<(), mpsc::error::SendError<AccountEvent>> {
        self.error_scoped(error, None, None)
    }

    fn error_scoped(
        &self,
        error: impl Into<String>,
        chat_id: Option<i64>,
        request_id: Option<u64>,
    ) -> Result<(), mpsc::error::SendError<AccountEvent>> {
        self.send(UiMessage::Error {
            error: error.into(),
            chat_id,
            request_id,
        })
    }
}

/// Account labels and UI visibility shared with all runtimes. Inactive
/// accounts always notify; the active account notifies only for other chats.
#[derive(Debug, Default)]
pub struct NotificationView {
    active: std::sync::atomic::AtomicU64,
    open_chat: std::sync::atomic::AtomicI64,
    labels: Mutex<HashMap<AccountId, String>>,
}

impl NotificationView {
    pub fn set_active(&self, account: Option<AccountId>) {
        self.active.store(
            account.map_or(0, AccountId::get),
            std::sync::atomic::Ordering::SeqCst,
        );
    }

    pub fn set_open_chat(&self, chat: Option<i64>) {
        self.open_chat.store(chat.unwrap_or(0), std::sync::atomic::Ordering::SeqCst);
    }

    pub fn set_label(&self, account: AccountId, label: impl Into<String>) {
        self.labels.lock().unwrap().insert(account, label.into());
    }

    fn label(&self, account: AccountId) -> String {
        self.labels
            .lock()
            .unwrap()
            .get(&account)
            .filter(|label| !label.trim().is_empty())
            .cloned()
            .unwrap_or_else(|| format!("Account {account}"))
    }

    fn visible(&self, account: AccountId, chat: i64) -> bool {
        self.active.load(std::sync::atomic::Ordering::SeqCst)
            == account.get()
            && self.open_chat.load(std::sync::atomic::Ordering::SeqCst) == chat
    }
}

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
    #[cfg(not(target_os = "windows"))]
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
pub fn cache_bytes_on_disk(cache: &Path) -> u64 {
    dir_size_bytes(cache)
}

/// Wipes every subdirectory of the cache dir. The session file and the
/// `last-chat` marker live one level up (data dir root) and are never
/// touched; only the known media subfolders are removed.
fn clear_cache_dirs(cache: &Path) {
    for name in ["avatars", "media", "stickers", "thumbs", "demo", "paste"] {
        let _ = std::fs::remove_dir_all(cache.join(name));
    }
}

/// Deletes the on-disk MTProto session (used on logout). A missing file
/// already counts as signed out; any other failure must keep the UI signed in
/// rather than claiming that local credentials were purged.
fn purge_session_file(paths: &AccountPaths) -> std::io::Result<()> {
    let path = paths.session();
    match std::fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// Maps chat ids to already-cached avatar files (no download needed).
fn avatar_files(cache: &Path) -> Vec<(i64, String)> {
    let dir = cache.join("avatars");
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
pub fn spawn_network(
    account: AccountId,
    paths: AccountPaths,
    demo: bool,
    big: bool,
    notify: Arc<NotifyPref>,
    notification_view: Arc<NotificationView>,
) -> NetworkHandle {
    let (event_tx, event_rx) = mpsc::unbounded_channel::<AccountEvent>();
    let ui_tx = AccountUiSender {
        account,
        tx: event_tx,
    };
    let (req_tx, mut req_rx) = mpsc::unbounded_channel::<Request>();
    let account_key = account.to_string();

    std::thread::Builder::new()
        .stack_size(1 << 20)
        .name(format!("network-{account}"))
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("tokio runtime");
            rt.block_on(async move {
                if demo {
                    serve_demo(&ui_tx, &mut req_rx, big, &paths).await;
                    return;
                }
                let session_path = paths.session();
                let session = Arc::new(match load_secure_migrated(&session_path, &account_key) {
                    Ok(Some(session)) => session,
                    Ok(None) => FileSession::new(),
                    Err(error) => {
                        let _ = ui_tx.error(format!(
                            "Could not load the encrypted session: {error}"
                        ));
                        return;
                    }
                });
                let env = load_env(&env_path());
                let api_id = match api_id(&env) {
                    Ok(id) => id,
                    Err(error) => {
                        let _ = ui_tx.error(error.to_string());
                        return;
                    }
                };
                let api_hash = api_hash(&env);
                let mut tg = match Telegram::connect(session.clone(), api_id).await {
                    Ok(tg) => tg,
                    Err(e) => {
                        let _ = ui_tx.error(format!("Could not connect: {e}"));
                        return;
                    }
                };

                if !tg.is_authorized().await.unwrap_or(false) {
                    let qr_cancel = Arc::new(std::sync::atomic::AtomicU64::new(0));
                    serve_login(
                        &tg,
                        session.clone(),
                        api_id,
                        api_hash.as_deref(),
                        &ui_tx,
                        &mut req_rx,
                        &paths.data(),
                        qr_cancel,
                    )
                    .await;
                    if let Err(error) = save_secure(&session, &session_path, &account_key) {
                        let _ = ui_tx.error(format!(
                            "Could not save the encrypted session: {error}"
                        ));
                        tg.shutdown().await;
                        return;
                    }
                }

                let _ = ui_tx.send(UiMessage::Connecting);
                if let Ok(profile) = tg.get_me().await {
                    let _ = ui_tx.send(UiMessage::MyProfile(MyProfile {
                        name: profile.name,
                        last_name: profile.last_name,
                        username: profile.username,
                        phone: profile.phone,
                        bio: profile.bio,
                    }));
                }
                let updates_rx = tg.take_updates();

                let mut peers: HashMap<i64, (String, PeerRef)> = HashMap::new();
                match refresh_dialogs(&tg, &ui_tx, &mut peers, &paths.data()).await {
                    Ok(()) => {
                        serve(
                            tg,
                            updates_rx,
                            &ui_tx,
                            &mut req_rx,
                            &mut peers,
                            &notify,
                            &paths,
                            account,
                            notification_view,
                        )
                        .await;
                    }
                    Err(e) => {
                        let _ = ui_tx.error(format!("Could not load chats: {e}"));
                        tg.shutdown().await;
                    }
                }
            });
        })
        .expect("spawn network thread");

    EVENT_RECEIVERS
        .lock()
        .expect("account events registry lock")
        .insert(account, Arc::new(Mutex::new(Some(event_rx))));

    NetworkHandle { account, req_tx }
}

/// Iced subscription for one account's event feed.
pub fn network_subscription(handle: &NetworkHandle) -> iced::Subscription<AccountEvent> {
    use iced::futures::stream::poll_fn;
    use std::task::Poll;

    iced::Subscription::run_with(handle.account, |account| {
        let mut rx = EVENT_RECEIVERS
            .lock()
            .expect("account events registry lock")
            .get(account)
            .and_then(|events| events.lock().expect("account events lock").take());
        poll_fn(move |cx| match rx.as_mut() {
            Some(rx) => rx.poll_recv(cx),
            None => Poll::Pending,
        })
    })
}

/// A canned demo chat. Titles are owned (not `&'static str`) so the
/// create/rename demo handlers can add or edit chats at runtime.
struct DemoChat {
    id: i64,
    title: String,
    subtitle: String,
    /// Seconds ago of the last message.
    last_ago: i32,
    unread: i32,
    hue: f32,
}

/// Generated demo assets: one landscape photo per chat.
struct DemoAssets {
    /// Landscape/photo demo images showcased in media messages and channels.
    photos: HashMap<i64, String>,
}

fn hsl_to_rgb(h: f32, s: f32, l: f32) -> (u8, u8, u8) {
    let c = (1.0 - (2.0 * l - 1.0).abs()) * s;
    let h = (h % 1.0) * 6.0;
    let x = c * (1.0 - ((h % 2.0) - 1.0).abs());
    let (r, g, b) = if h < 1.0 {
        (c, x, 0.0)
    } else if h < 2.0 {
        (x, c, 0.0)
    } else if h < 3.0 {
        (0.0, c, x)
    } else if h < 4.0 {
        (0.0, x, c)
    } else if h < 5.0 {
        (x, 0.0, c)
    } else {
        (c, 0.0, x)
    };
    let m = l - c / 2.0;
    (
        ((r + m) * 255.0).clamp(0.0, 255.0) as u8,
        ((g + m) * 255.0).clamp(0.0, 255.0) as u8,
        ((b + m) * 255.0).clamp(0.0, 255.0) as u8,
    )
}

/// Generates a minimal valid WAV (1 s 440 Hz 16-bit mono PCM) — the canned
/// stand-in for downloaded voice notes so the demo exercises playback
/// end-to-end. Returns the path written.
fn demo_voice_wav(path: &std::path::Path) -> String {
    let rate = 8000u32;
    let secs = 1u32;
    let data_len = rate * secs; // 16-bit mono = 2 bytes/sample
    let mut bytes = Vec::with_capacity(44 + (data_len * 2) as usize);
    // RIFF header.
    bytes.extend_from_slice(b"RIFF");
    bytes.extend_from_slice(&(36 + data_len * 2).to_le_bytes());
    bytes.extend_from_slice(b"WAVE");
    // fmt chunk.
    bytes.extend_from_slice(b"fmt ");
    bytes.extend_from_slice(&16u32.to_le_bytes());
    bytes.extend_from_slice(&1u16.to_le_bytes()); // PCM
    bytes.extend_from_slice(&1u16.to_le_bytes()); // mono
    bytes.extend_from_slice(&rate.to_le_bytes());
    bytes.extend_from_slice(&(rate * 2).to_le_bytes()); // byte rate
    bytes.extend_from_slice(&2u16.to_le_bytes()); // block align
    bytes.extend_from_slice(&16u16.to_le_bytes()); // bits per sample
                                                   // data chunk.
    bytes.extend_from_slice(b"data");
    bytes.extend_from_slice(&(data_len * 2).to_le_bytes());
    for i in 0..data_len {
        let t = i as f32 / rate as f32;
        let sample = (t * 440.0 * std::f32::consts::TAU).sin();
        let v = (sample * i16::MAX as f32).round() as i16;
        bytes.extend_from_slice(&v.to_le_bytes());
    }
    let _ = std::fs::create_dir_all(path);
    let wav = path.join("voice.wav");
    let _ = std::fs::write(&wav, bytes);
    wav.to_string_lossy().into_owned()
}

fn save_png(pixmap: &tiny_skia::Pixmap, path: &Path) {
    let _ = std::fs::create_dir_all(path.parent().expect("parent dir"));
    if let Ok(bytes) = pixmap.encode_png() {
        let _ = std::fs::write(path, bytes);
    }
}

/// Fills `pixmap` with a vertical gradient between two HSL colors.
fn gradient_fill(pm: &mut tiny_skia::Pixmap, h1: f32, s1: f32, l1: f32, h2: f32, s2: f32, l2: f32) {
    let (r1, g1, b1) = hsl_to_rgb(h1, s1, l1);
    let (r2, g2, b2) = hsl_to_rgb(h2, s2, l2);
    let (w, h) = (pm.width(), pm.height());
    for y in 0..h {
        let t = y as f32 / h as f32;
        let r = (r1 as f32 + (r2 as f32 - r1 as f32) * t) as u8;
        let g = (g1 as f32 + (g2 as f32 - g1 as f32) * t) as u8;
        let b = (b1 as f32 + (b2 as f32 - b1 as f32) * t) as u8;
        for x in 0..w {
            let off = (y * w + x) as usize * 4;
            pm.data_mut()[off..off + 4].copy_from_slice(&[r, g, b, 255]);
        }
    }
}

/// Generates demo photos with tiny-skia, written under `demo/`.
fn ensure_demo_assets(chats: &[DemoChat], cache: &Path) -> DemoAssets {
    use tiny_skia::{Color, Paint, Transform};

    let base = cache.join("demo");
    let mut assets = DemoAssets {
        photos: HashMap::new(),
    };

    for chat in chats {
        // Landscape photo: 640x480 sky gradient + sun + water band.
        let (w, h) = (640u32, 480u32);
        let mut pm = tiny_skia::Pixmap::new(w, h).expect("photo pixmap");
        gradient_fill(
            &mut pm,
            (chat.hue + 0.5) % 1.0,
            0.7,
            0.6,
            (chat.hue + 0.85) % 1.0,
            0.7,
            0.15,
        );
        let mut paint = Paint::default();
        paint.set_color(Color::from_rgba8(255, 230, 160, 240));
        let sun = tiny_skia::PathBuilder::from_circle(w as f32 * 0.75, h as f32 * 0.3, 60.0)
            .expect("sun");
        pm.fill_path(
            &sun,
            &paint,
            tiny_skia::FillRule::Winding,
            Transform::identity(),
            None,
        );
        // Dark water band (bottom).
        paint.set_color(Color::from_rgba8(20, 50, 100, 255));
        let band = tiny_skia::PathBuilder::from_rect(
            tiny_skia::Rect::from_xywh(0.0, h as f32 * 0.72, w as f32, h as f32 * 0.28)
                .expect("band rect"),
        );
        pm.fill_path(
            &band,
            &paint,
            tiny_skia::FillRule::Winding,
            Transform::identity(),
            None,
        );
        let path = base.join("media").join(format!("{}.png", chat.id));
        save_png(&pm, &path);
        assets
            .photos
            .insert(chat.id, path.to_string_lossy().into_owned());
    }

    assets
}

/// One generated demo sticker document.
struct DemoSticker {
    doc_id: i64,
    access_hash: i64,
    alt: String,
    path: String,
}

/// A generated demo sticker pack (stand-in for `messages.getAllStickers`).
struct DemoStickerSet {
    title: String,
    short_name: String,
    docs: Vec<DemoSticker>,
}

/// Generates two demo sticker packs of 10 stickers each as 512x512 PNGs
/// (simple tiny-skia shapes on transparent background, one shape family per
/// index). Written under `demo/stickers/<set>/`; deterministic, so repeated
/// runs reuse the same files.
fn ensure_demo_stickers(cache: &Path) -> Vec<DemoStickerSet> {
    use tiny_skia::{Color, Paint, Transform};

    let alts = ["😀", "🎉", "❤️", "⭐", "🌙", "🔥", "🍀", "💎", "🎵", "⚡"];
    let palettes: [[u8; 3]; 10] = [
        [244, 67, 54],
        [233, 30, 99],
        [156, 39, 176],
        [103, 58, 183],
        [33, 150, 243],
        [0, 188, 212],
        [76, 175, 80],
        [205, 220, 57],
        [255, 152, 0],
        [121, 85, 72],
    ];
    let sets = [
        ("Happy Blocks", "happy_blocks"),
        ("Rust Buddies", "rust_buddies"),
    ];
    let mut out = Vec::new();
    for (si, (title, short)) in sets.iter().enumerate() {
        let mut docs = Vec::new();
        for (i, alt) in alts.iter().enumerate() {
            let size = 512u32;
            let c = palettes[(i + si * 3) % palettes.len()];
            let mut pm = tiny_skia::Pixmap::new(size, size).expect("sticker pixmap");
            let paint = |a: u8| {
                let mut p = Paint::default();
                p.set_color(Color::from_rgba8(c[0], c[1], c[2], a));
                p
            };
            let fill = |pm: &mut tiny_skia::Pixmap, path: &tiny_skia::Path, a: u8| {
                pm.fill_path(
                    path,
                    &paint(a),
                    tiny_skia::FillRule::Winding,
                    Transform::identity(),
                    None,
                );
            };
            let cx = size as f32 / 2.0;
            let cy = size as f32 / 2.0;
            let r = size as f32 * 0.36;
            match i % 5 {
                0 => {
                    // Filled disc + white ring highlight.
                    if let Some(p) = tiny_skia::PathBuilder::from_circle(cx, cy, r) {
                        fill(&mut pm, &p, 255);
                    }
                    if let Some(p) =
                        tiny_skia::PathBuilder::from_circle(cx - r * 0.3, cy - r * 0.35, r * 0.22)
                    {
                        fill(&mut pm, &p, 140);
                    }
                }
                1 => {
                    // Five-point star.
                    let mut pb = tiny_skia::PathBuilder::new();
                    for k in 0..10 {
                        let ang =
                            -std::f32::consts::FRAC_PI_2 + k as f32 * std::f32::consts::PI / 5.0;
                        let rad = if k % 2 == 0 { r } else { r * 0.45 };
                        let (x, y) = (cx + rad * ang.cos(), cy + rad * ang.sin());
                        if k == 0 {
                            pb.move_to(x, y);
                        } else {
                            pb.line_to(x, y);
                        }
                    }
                    pb.close();
                    if let Some(p) = pb.finish() {
                        fill(&mut pm, &p, 235);
                    }
                }
                2 => {
                    // Heart: two discs + a triangle.
                    if let (Some(l), Some(rr)) = (
                        tiny_skia::PathBuilder::from_circle(cx - r * 0.45, cy - r * 0.25, r * 0.48),
                        tiny_skia::PathBuilder::from_circle(cx + r * 0.45, cy - r * 0.25, r * 0.48),
                    ) {
                        let mut pb = tiny_skia::PathBuilder::new();
                        pb.move_to(cx - r * 0.9, cy - r * 0.05);
                        pb.line_to(cx + r * 0.9, cy - r * 0.05);
                        pb.line_to(cx, cy + r);
                        pb.close();
                        fill(&mut pm, &l, 240);
                        fill(&mut pm, &rr, 240);
                        if let Some(t) = pb.finish() {
                            fill(&mut pm, &t, 240);
                        }
                    }
                }
                3 => {
                    // Rounded square rotated 45° (diamond-ish).
                    let d = r * 0.95;
                    let mut pb = tiny_skia::PathBuilder::new();
                    pb.move_to(cx, cy - d);
                    pb.line_to(cx + d, cy);
                    pb.line_to(cx, cy + d);
                    pb.line_to(cx - d, cy);
                    pb.close();
                    if let Some(p) = pb.finish() {
                        fill(&mut pm, &p, 225);
                    }
                }
                _ => {
                    // Donut: big disc minus an inner punch-out via even-odd.
                    let mut pb = tiny_skia::PathBuilder::new();
                    let outer = tiny_skia::PathBuilder::from_circle(cx, cy, r).expect("outer ring");
                    let inner =
                        tiny_skia::PathBuilder::from_circle(cx, cy, r * 0.45).expect("inner ring");
                    pb.push_path(&outer);
                    pb.push_path(&inner);
                    if let Some(p) = pb.finish() {
                        pm.fill_path(
                            &p,
                            &paint(230),
                            tiny_skia::FillRule::EvenOdd,
                            Transform::identity(),
                            None,
                        );
                    }
                }
            }
            let path = cache
                .join("demo")
                .join("stickers")
                .join(short)
                .join(format!("{i}.png"));
            save_png(&pm, &path);
            let doc_id = 900_000_000i64 + (si as i64) * 1000 + i as i64;
            docs.push(DemoSticker {
                doc_id,
                access_hash: doc_id.wrapping_mul(7919),
                alt: alt.to_string(),
                path: path.to_string_lossy().into_owned(),
            });
        }
        out.push(DemoStickerSet {
            title: title.to_string(),
            short_name: short.to_string(),
            docs,
        });
    }
    out
}

/// Two canned active sessions for the demo (settings panel > Sessions).
fn demo_sessions() -> Vec<SessionInfo> {
    vec![
        SessionInfo {
            device: "This device".into(),
            platform: "Linux".into(),
            country: "France".into(),
            current: true,
            hash: 111_001,
        },
        SessionInfo {
            device: "iPhone 15".into(),
            platform: "iOS 17".into(),
            country: "France".into(),
            current: false,
            hash: 222_002,
        },
    ]
}

/// Canned info-panel detail for a demo chat (`None` = unknown chat).
fn demo_chat_detail(id: i64) -> Option<ChatDetail> {
    let d = match id {
        1001 => ChatDetail {
            id,
            title: "Camille".into(),
            kind: ChatKind::User,
            is_forum: false,
            username: Some("camille_dev".into()),
            bio: Some("Rust & mountains. Weekend hike photos inside 🏔".into()),
            phone: Some("+33 6 12 34 56 78".into()),
            members_count: None,
        },
        1002 => ChatDetail {
            id,
            title: "Rust Group".into(),
            kind: ChatKind::Group,
            is_forum: true,
            username: None,
            bio: Some("Weekly project reviews — Fridays at 18:00.".into()),
            phone: None,
            members_count: Some(6),
        },
        1003 => ChatDetail {
            id,
            title: "Landscape Channel".into(),
            kind: ChatKind::Channel,
            is_forum: false,
            username: Some("paysages".into()),
            bio: Some("Landscapes from around the world, one photo a day 🌍".into()),
            phone: None,
            members_count: Some(1284),
        },
        1004 => ChatDetail {
            id,
            title: "Family Group".into(),
            kind: ChatKind::Group,
            is_forum: false,
            username: None,
            bio: None,
            phone: None,
            members_count: Some(4),
        },
        1005 => ChatDetail {
            id,
            title: "Paris Bots".into(),
            kind: ChatKind::Bot,
            is_forum: false,
            username: Some("parisbot".into()),
            bio: Some("Release news for Paris bots. /help for commands.".into()),
            phone: None,
            members_count: None,
        },
        _ => return None,
    };
    Some(d)
}

/// Bot-api id the demo account ("Demo User") carries in every canned member
/// list; sent to the UI so admin actions hide on yourself.
const DEMO_SELF_ID: i64 = 2006;

/// Canned member lists of the demo groups/channels, as a mutable seed: the
/// demo admin actions flip roles/remove members in this store.
fn demo_participants_init() -> HashMap<i64, Vec<ParticipantRow>> {
    let p = |id: i64, name: &str, role| ParticipantRow {
        id,
        name: name.to_string(),
        username: None,
        role,
    };
    let named = |id: i64, name: &str, username: &str, role| ParticipantRow {
        id,
        name: name.to_string(),
        username: Some(username.to_string()),
        role,
    };
    HashMap::from([
        (
            1002,
            vec![
                named(2001, "Camille", "camille_dev", ParticipantRole::Creator),
                named(2002, "Léo", "leo_builds", ParticipantRole::Admin),
                named(2003, "Thomas", "thomas_rs", ParticipantRole::Member),
                p(2004, "Sofia", ParticipantRole::Member),
                p(2005, "Marc", ParticipantRole::Member),
                p(DEMO_SELF_ID, "Demo User", ParticipantRole::Member),
            ],
        ),
        (
            1003,
            vec![
                p(2201, "Camille", ParticipantRole::Creator),
                p(2202, "Léo", ParticipantRole::Admin),
                p(DEMO_SELF_ID, "Demo User", ParticipantRole::Member),
            ],
        ),
        (
            1004,
            vec![
                p(2101, "Mom", ParticipantRole::Creator),
                p(2102, "Dad", ParticipantRole::Member),
                p(2103, "Sophie", ParticipantRole::Member),
                p(DEMO_SELF_ID, "Demo User", ParticipantRole::Member),
            ],
        ),
    ])
}

/// Offline "backend" for `--demo`: replays canned dialogs/messages, echoes
/// edits/deletes, and includes generated avatar/photo images so the full
/// image pipeline is exercised. `big=true` extends the first chat (Camille)
/// to a ~400-message generated history for scroll-performance measurement.
async fn serve_demo(
    ui_tx: &AccountUiSender,
    req_rx: &mut mpsc::UnboundedReceiver<Request>,
    big: bool,
    paths: &AccountPaths,
) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i32;

    let chats = vec![
        DemoChat {
            id: 1001,
            title: "Camille".into(),
            subtitle: "Great! see you tomorrow 👋".into(),
            last_ago: 42,
            unread: 3,
            hue: 0.55,
        },
        DemoChat {
            id: 1002,
            title: "Rust Group".into(),
            subtitle: "Thomas: novel review of the PR?".into(),
            last_ago: 7200,
            unread: 0,
            hue: 0.1,
        },
        DemoChat {
            id: 1003,
            title: "Landscape Channel".into(),
            subtitle: "Sunset over the sea 🏖".into(),
            last_ago: 86400,
            unread: 0,
            hue: 0.95,
        },
        DemoChat {
            id: 1004,
            title: "Family Group".into(),
            subtitle: "Mom: when are you coming over?".into(),
            last_ago: 172800,
            unread: 12,
            hue: 0.3,
        },
        DemoChat {
            id: 1005,
            title: "Paris Bots".into(),
            subtitle: "New version 2.4.0 released".into(),
            last_ago: 604800,
            unread: 0,
            hue: 0.75,
        },
    ];
    // Shared with the request handlers below so create/leave/delete/rename
    // can mutate the list at runtime (the closures only borrow it).
    let chats = std::rc::Rc::new(std::cell::RefCell::new(chats));

    // Member lists (info panel), mutable so demo admin actions visibly
    // flip roles / remove members and the refresh re-serves the mutation.
    let parts = std::rc::Rc::new(std::cell::RefCell::new(demo_participants_init()));

    // Forum topics (chips bar): only the Rust Group is a forum; created
    // topics are appended at runtime so the bar echoes the mutation. The
    // Family Group deliberately stays a plain group (mixed QA experience).
    let demo_topics = std::rc::Rc::new(std::cell::RefCell::new(HashMap::from([(
        1002i64,
        vec![
            TopicRow {
                id: 20,
                root_msg_id: 20,
                title: "Announcements".into(),
                icon_color: 0,
            },
            TopicRow {
                id: 30,
                root_msg_id: 30,
                title: "PR review".into(),
                icon_color: 1,
            },
            TopicRow {
                id: 40,
                root_msg_id: 40,
                title: "Random".into(),
                icon_color: 2,
            },
        ],
    )])));

    // Canned own-profile, mutated by UpdateProfile so the edit flow echoes.
    struct DemoProfile {
        first_name: Option<String>,
        last_name: Option<String>,
        username: Option<String>,
        phone: Option<String>,
        bio: Option<String>,
    }
    let demo_profile = std::rc::Rc::new(std::cell::RefCell::new(DemoProfile {
        first_name: Some("Demo".into()),
        last_name: Some("User".into()),
        username: Some("demo_user".into()),
        phone: Some("+33612345678".into()),
        bio: Some("Just trying out tg.".into()),
    }));

    let assets = ensure_demo_assets(&chats.borrow(), &paths.data());
    // Fake QR sign-in flow (demo): current run generation, 0 = none active.
    let demo_qr_gen = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    // "First Last" echo name for the canned profile (empty parts dropped).
    let demo_display_name = |p: &DemoProfile| -> String {
        [
            p.first_name.clone().unwrap_or_default(),
            p.last_name.clone().unwrap_or_default(),
        ]
        .into_iter()
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
    };
    // Two canned sticker packs (512x512 generated PNGs) + their picker data.
    let demo_stickers = ensure_demo_stickers(&paths.data());
    // Snapshot of the chat list as dialog rows (also used by the
    // create/leave/delete handlers to refresh the UI).
    let build_rows = |chats: &[DemoChat]| -> Vec<ChatRow> {
        chats
            .iter()
            .map(|c| ChatRow {
                id: c.id,
                title: c.title.clone(),
                subtitle: c.subtitle.clone(),
                date: now - c.last_ago,
                unread: c.unread,
                avatar_path: None,
            })
            .collect()
    };
    let _ = ui_tx.send(UiMessage::Dialogs(build_rows(&chats.borrow())));
    // Demo starts signed-in: the chat UI is the surface we want to exercise.
    let _ = ui_tx.send(UiMessage::LoginOk {
        name: "Demo".to_string(),
    });

    let photo_of = |chat: &DemoChat| assets.photos.get(&chat.id).cloned();
    let msgs_for = |id: i64| -> Vec<MsgRow> {
        let chats = chats.borrow();
        let chat = chats.iter().find(|c| c.id == id);
        let photo = chat.and_then(&photo_of);
        let doc_row = |id: i32, text: &str, date: i32, name: &str, size: i64| MsgRow {
            doc: Some(DocMeta {
                name: name.into(),
                size,
                kind: DocKind::File,
                duration: None,
            }),
            ..MsgRow::text(id, text, date, false)
        };
        match id {
            1001 if big => {
                let count: usize = std::env::var("TG_BIG_N")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(420);
                (0..count)
                    .map(|i| {
                    let id = i as i32;
                    let body = if i % 7 == 0 {
                        "A longer message to force line wrapping and test the bubble height calculation over several lines, with a few emojis 🎉 and some text, plus a little more text to measure wrapping.".to_string()
                    } else {
                        format!(
                            "Message {id} of the big test conversation — the quick brown fox jumps over the lazy dog {id}"
                        )
                    };
                    MsgRow {
                        photo: if i % 40 == 7 { Some((640, 480)) } else { None },
                        photo_path: if i % 40 == 7 { photo.clone() } else { None },
                        reply_to: if i % 25 == 5 { Some(id - 1) } else { None },
                        ..MsgRow::text(
                            id,
                            body,
                            now - (i as i32) * 10,
                            i % 2 == 0,
                        )
                    }
                })
                .collect()
            },
            1001 => vec![
                MsgRow::text(1, "Hi! did you see my new photo?", now - 700, false),
                MsgRow {
                    photo: Some((640, 480)),
                    photo_path: photo.clone(),
                    ..MsgRow::text(2, "", now - 650, true)
                },
                MsgRow {
                    reply_to: Some(1),
                    ..MsgRow::text(3, "Stunning! taken this morning?", now - 600, true)
                },
                MsgRow {
                    doc: Some(DocMeta {
                        name: "sunset.mp4".into(),
                        size: 8_423_168,
                        kind: DocKind::Video,
                        duration: Some(47.0),
                    }),
                    ..MsgRow::text(4, "A short clip of the sunset 🌅", now - 575, true)
                },
                MsgRow {
                    forwarded_from: Some("Landscape Channel".into()),
                    photo: Some((640, 480)),
                    photo_path: photo.clone(),
                    reactions: vec![
                        crate::bridge::ReactionChip {
                            emoji: "🔥".into(),
                            count: 4,
                            chosen: false,
                        },
                        crate::bridge::ReactionChip {
                            emoji: "😍".into(),
                            count: 2,
                            chosen: true,
                        },
                        crate::bridge::ReactionChip {
                            emoji: "👍".into(),
                            count: 1,
                            chosen: false,
                        },
                    ],
                    ..MsgRow::text(5, "Look at this one 😍", now - 550, false)
                },
                MsgRow {
                    doc: Some(DocMeta {
                        name: "voice-memo.ogg".into(),
                        size: 310_000,
                        kind: DocKind::Audio { voice: true },
                        duration: Some(12.0),
                    }),
                    ..MsgRow::text(6, "", now - 520, false)
                },
                MsgRow {
                    doc: Some(DocMeta { name: "quarterly-plan.xlsx".into(), size: 96_470, kind: DocKind::File, duration: None }),
                    ..MsgRow::text(7, "", now - 500, true)
                },
                MsgRow::text(8, "Awesome, going there Saturday? 😎", now - 300, false),
                MsgRow::text(
                    9,
                    "Hey, the docs are here: https://doc.rust-lang.org/book/ 😉",
                    now - 120,
                    false,
                ),
                MsgRow::text(
                    10,
                    "And the full changelog: https://github.com/rust-lang/rust/blob/master/RELEASES.md#version-1800-2021-10-21",
                    now - 100,
                    true,
                ),
                MsgRow {
                    code: vec![
                        CodeSpan { start: 31, end: 41, block: None },
                        CodeSpan { start: 60, end: 107, block: Some("rust".into()) },
                    ],
                    ..MsgRow::text(12, "As promised, the snippet using f32::clamp - compiles clean:\nfn clamp(x: f32) -> f32 { x.clamp(0.0, 100.0) }\n\nShip it?", now - 60, true)
                },
                MsgRow::text(11, "Yes! see you tomorrow 👋", now - 42, true),
            ],
            1002 => vec![
                // Canned forum-topic threads: a root row per topic (id ==
                // topic id, as the server does) + replies carrying the
                // thread's reply header (reply_to = topic root).
                MsgRow::text(20, "Topic \u{201c}Announcements\u{201d} created", now - 20000, false),
                MsgRow {
                    reply_to: Some(20),
                    ..MsgRow::text(21, "v0.9 shipped \u{1f389}", now - 19500, false)
                },
                MsgRow::text(30, "Topic \u{201c}PR review\u{201d} created", now - 19000, false),
                MsgRow {
                    reply_to: Some(30),
                    ..MsgRow::text(31, "novel review of the PR?", now - 18500, false)
                },
                MsgRow {
                    reply_to: Some(30),
                    ..MsgRow::text(32, "LGTM once CI passes", now - 18000, true)
                },
                MsgRow {
                    reply_to: Some(30),
                    sender_name: Some("Thomas".into()),
                    sender_id: Some(2003),
                    code: vec![
                        CodeSpan { start: 37, end: 45, block: None },
                        CodeSpan { start: 71, end: 101, block: Some("rust".into()) },
                    ],
                    ..MsgRow::text(33, "Proposing to pin the build with the \"--locked\" flag so CI can't drift:\ncargo build --release --locked\n\nSpeedy and deterministic - green to ship?", now - 17800, false)
                },
                MsgRow::text(40, "Topic \u{201c}Random\u{201d} created", now - 17500, false),
                MsgRow {
                    reply_to: Some(40),
                    ..MsgRow::text(41, "Random fact: Rust compiles \u{1f980}", now - 17000, false)
                },
                MsgRow {
                    sender_name: Some("Camille".into()),
                    sender_id: Some(2001),
                    reactions: vec![],
                    pinned: true,
                    ..MsgRow::text(1, "Who wants to present their project on Friday?", now - 14400, false)
                },
                MsgRow {
                    forwarded_from: Some("Landscape Channel".into()),
                    sender_name: Some("Léo".into()),
                    sender_id: Some(2002),
                    reactions: vec![],
                    ..MsgRow::text(2, "[forwarded] Photo from last weekend 🌄", now - 10800, false)
                },
                MsgRow {
                    sticker: demo_stickers
                        .first()
                        .and_then(|s| s.docs.first())
                        .map(|d| StickerMeta { alt: d.alt.clone() }),
                    sticker_path: demo_stickers
                        .first()
                        .and_then(|s| s.docs.first())
                        .map(|d| d.path.clone()),
                    sender_name: Some("Léo".into()),
                    sender_id: Some(2002),
                    reactions: vec![],
                    ..MsgRow::text(3, "", now - 7500, false)
                },
                MsgRow {
                    sender_name: Some("Camille".into()),
                    sender_id: Some(2001),
                    reactions: vec![],
                    ..MsgRow::text(4, "@Léo can you review it before Friday?", now - 7300, false)
                },
                MsgRow::text(5, "I can, the CI finally passes 🎉", now - 7200, true),
                doc_row(
                    6,
                    "",
                    now - 7000,
                    "quarterly-report.pdf",
                    2_458_112,
                ),
                MsgRow {
                    sticker: demo_stickers
                        .get(1)
                        .and_then(|s| s.docs.get(4))
                        .map(|d| StickerMeta { alt: d.alt.clone() }),
                    sticker_path: demo_stickers
                        .get(1)
                        .and_then(|s| s.docs.get(4))
                        .map(|d| d.path.clone()),
                    ..MsgRow::text(7, "", now - 6500, true)
                },
            ],
            1003 => vec![
                MsgRow {
                    photo: Some((640, 480)),
                    photo_path: photo,
                    ..MsgRow::text(1, "Photo from last weekend 🌄", now - 90000, true)
                },
                MsgRow::text(2, "Beautiful, we'll make it the cover!", now - 89000, false),
            ],
            1004 => vec![
                MsgRow::text(1, "Sunday's lunch is moved", now - 172800, false),
                MsgRow::text(2, "Ok, we'll bring dessert 🍰", now - 160000, true),
            ],
            1005 => vec![
                MsgRow::text(1, "v2.4.0: new online status API", now - 604800, false),
                MsgRow::text(2, "Thanks for the update!", now - 600000, true),
            ],
            _ => vec![],
        }
    };

    let mut edits: HashMap<i32, String> = HashMap::new();
    // Next message id handed to optimistic local sends (or the echo below).
    let mut next_id = 10000i32;
    // Id of the next chat created through CreateChannel (1006+), and the
    // currently-open demo chat (renames refresh its conversation header).
    let mut next_chat_id = 1006i64;
    let mut demo_open: Option<i64> = None;
    // Simulate the peer replying in Camille's chat every ~12 s: a typing
    // burst of ~3 s followed by the message.
    let mut incoming_idx = 0usize;
    let incoming = [
        "Hey there!",
        "Did you see the news this morning?",
        "On my way, picking you up in 20 min.",
        "Don't forget to grab the package on the way 😉",
    ];
    // Next time an incoming message is delivered; typing starts 3 s earlier.
    let mut next_incoming = std::time::Instant::now() + std::time::Duration::from_secs(4);
    let mut typing_sent = false;
    // Previous demo QR PNG (unique name per token — the UI caches decoded
    // images by path); removed once the replacement is on screen.
    let mut demo_qr_last: Option<std::path::PathBuf> = None;

    loop {
        let mut pending: Vec<Request> = std::iter::from_fn(|| req_rx.try_recv().ok()).collect();
        for req in pending.drain(..) {
            match req {
                Request::OpenChat { id } => {
                    demo_open = Some(id);
                    let rows = msgs_for(id)
                        .into_iter()
                        .map(|mut m| {
                            if let Some(text) = edits.get(&m.id) {
                                m.text = text.clone();
                            }
                            m
                        })
                        .collect();
                    let title = chats
                        .borrow()
                        .iter()
                        .find(|c| c.id == id)
                        .map(|c| c.title.clone())
                        .unwrap_or_else(|| "Chat".to_string());
                    let _ = ui_tx.send(UiMessage::Messages { id, title, rows });
                    // Demo pinned message: the group pins its topic message.
                    let _ = ui_tx.send(UiMessage::PinnedMessage {
                        chat_id: id,
                        msg_id: (id == 1002).then_some(1),
                    });
                }
                Request::SendMessage {
                    id,
                    text,
                    reply_to,
                    schedule_at: _,
                    random_id,
                } => {
                    let nid = next_id;
                    next_id += 1;
                    // The server would echo the outgoing message back through
                    // an update; reply with it so the optimistic flow works.
                    let _ = ui_tx.send(UiMessage::NewMessage {
                        chat_id: id,
                        id: nid,
                        random_id: Some(random_id),
                        upload_token: None,
                        text,
                        code: vec![],
                        custom_emoji: vec![],
                        date: now,
                        out: true,
                        photo: None,
                        doc: None,
                        sticker: None,
                        reply_to,
                        reply_to_top: reply_to,
                        forwarded_from: None,
                        sender_name: None,
                        sender_id: None,
                        reactions: vec![],
                    });
                }
                Request::SendMedia {
                    id,
                    path,
                    caption,
                    is_photo,
                    reply_to,
                    token,
                } => {
                    let nid = next_id;
                    next_id += 1;
                    // Simulate an upload: progress ticks over ~1.5 s, then
                    // the echo carries the media (the demo photo stands in
                    // as the "uploaded" image).
                    let ui_tx = ui_tx.clone();
                    let photo = chats
                        .borrow()
                        .iter()
                        .find(|c| c.id == id)
                        .and_then(|c| assets.photos.get(&c.id).cloned());
                    tokio::spawn(async move {
                        const STEPS: u32 = 10;
                        for step in 1..=STEPS {
                            let _ = ui_tx.send(UiMessage::UploadProgress {
                                chat_id: id,
                                token,
                                progress: step as f32 / STEPS as f32,
                            });
                            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                        }
                        let _ = ui_tx.send(UiMessage::UploadDone { chat_id: id, token });
                        let name = std::path::Path::new(&path)
                            .file_name()
                            .map(|n| n.to_string_lossy().into_owned())
                            .unwrap_or_else(|| "file".into());
                        let size = std::fs::metadata(&path)
                            .map(|m| m.len() as i64)
                            .unwrap_or(0);
                        let _ = ui_tx.send(UiMessage::NewMessage {
                            chat_id: id,
                            id: nid,
                            random_id: None,
                            upload_token: Some(token),
                            text: caption,
                            code: vec![],
                            custom_emoji: vec![],
                            date: now,
                            out: true,
                            photo: is_photo.then_some((640, 480)),
                            doc: (!is_photo).then_some(DocMeta {
                                name,
                                size,
                                kind: DocKind::File,
                                duration: None,
                            }),
                            sticker: None,
                            reply_to,
                            reply_to_top: reply_to,
                            forwarded_from: None,
                            sender_name: None,
                            sender_id: None,
                            reactions: vec![],
                        });
                        if !is_photo {
                            // The document is already on disk (we just picked
                            // it); expose it directly as downloaded.
                            let _ = ui_tx.send(UiMessage::DocReady {
                                chat_id: id,
                                msg_id: nid,
                                path: Some(path),
                            });
                        } else if let Some(p) = photo {
                            let _ = ui_tx.send(UiMessage::PhotoReady {
                                chat_id: id,
                                msg_id: nid,
                                path: Some(p),
                            });
                        }
                    });
                }
                Request::ForwardMessage {
                    from_chat,
                    msg_id,
                    to_chat,
                } => {
                    // Find the original row and echo a forwarded copy into
                    // the destination chat.
                    let origin = msgs_for(from_chat).into_iter().find(|m| m.id == msg_id);
                    let Some(origin) = origin else { continue };
                    let from_title = chats
                        .borrow()
                        .iter()
                        .find(|c| c.id == from_chat)
                        .map(|c| c.title.clone())
                        .unwrap_or_default();
                    let nid = next_id;
                    next_id += 1;
                    let _ = ui_tx.send(UiMessage::NewMessage {
                        chat_id: to_chat,
                        id: nid,
                        random_id: None,
                        upload_token: None,
                        text: origin.text,
                        code: vec![],
                        custom_emoji: vec![],
                        date: now,
                        out: true,
                        photo: origin.photo,
                        doc: origin.doc,
                        sticker: None,
                        reply_to: None,
                        reply_to_top: None,
                        forwarded_from: Some(from_title),
                        sender_name: None,
                        sender_id: None,
                        reactions: vec![],
                    });
                    if let Some(p) = origin.photo_path {
                        let _ = ui_tx.send(UiMessage::PhotoReady {
                            chat_id: to_chat,
                            msg_id: nid,
                            path: Some(p),
                        });
                    }
                    if let Some(p) = origin.doc_path {
                        let _ = ui_tx.send(UiMessage::DocReady {
                            chat_id: to_chat,
                            msg_id: nid,
                            path: Some(p),
                        });
                    }
                }
                Request::DownloadDoc { chat_id, msg_id } => {
                    // Demo docs resolve to their canned stand-in file: a real
                    // generated WAV for voice notes (so playback can be exercised),
                    // a text file otherwise.
                    let path = paths.data().join("demo");
                    let is_voice = msgs_for(chat_id)
                        .iter()
                        .find(|m| m.id == msg_id)
                        .is_some_and(|m| {
                            matches!(
                                m.doc.as_ref().map(|d| d.kind),
                                Some(DocKind::Audio { voice: true })
                            )
                        });
                    let file = if is_voice {
                        demo_voice_wav(&path)
                    } else {
                        path.join("doc.txt").to_string_lossy().into_owned()
                    };
                    let _ = ui_tx.send(UiMessage::DocReady {
                        chat_id,
                        msg_id,
                        path: Some(file),
                    });
                }
                Request::Search {
                    id,
                    query,
                    request_id,
                } => {
                    let q = query.to_lowercase();
                    let hits: Vec<SearchHit> = if let Some(chat_id) = id {
                        // In-chat: filter the chat's canned history.
                        let chat_title = chats
                            .borrow()
                            .iter()
                            .find(|c| c.id == chat_id)
                            .map(|c| c.title.clone())
                            .unwrap_or_else(|| "Chat".to_string());
                        msgs_for(chat_id)
                            .into_iter()
                            .filter(|m| !q.is_empty() && m.text.to_lowercase().contains(&q))
                            .map(|row| SearchHit {
                                chat_id,
                                chat_title: chat_title.clone(),
                                row,
                            })
                            .take(SEARCH_LIMIT)
                            .collect()
                    } else {
                        // Global: match dialog titles + message bodies.
                        let mut hits = Vec::new();
                        for c in chats.borrow().iter() {
                            let mut found = false;
                            if !q.is_empty() && c.title.to_lowercase().contains(&q) {
                                found = true;
                            }
                            let mut chat_hits: Vec<MsgRow> = msgs_for(c.id)
                                .into_iter()
                                .filter(|m| {
                                    found || (!q.is_empty() && m.text.to_lowercase().contains(&q))
                                })
                                .collect();
                            if !chat_hits.is_empty() {
                                hits.push(SearchHit {
                                    chat_id: c.id,
                                    chat_title: c.title.to_string(),
                                    row: chat_hits.remove(0),
                                });
                            }
                        }
                        hits.truncate(SEARCH_LIMIT);
                        hits
                    };
                    let _ = ui_tx.send(UiMessage::SearchResults {
                        id,
                        query,
                        request_id,
                        hits,
                    });
                }
                Request::EditMessage { id, msg_id, text } => {
                    edits.insert(msg_id, text.clone());
                    let _ = ui_tx.send(UiMessage::MessageEdited {
                        chat_id: id,
                        id: msg_id,
                        text,
                        code: vec![],
                        custom_emoji: vec![],
                        date: now,
                    });
                }
                Request::DeleteMessage { id, msg_id } => {
                    edits.remove(&msg_id);
                    let _ = ui_tx.send(UiMessage::MessageDeleted {
                        chat_id: id,
                        ids: vec![msg_id],
                    });
                }
                Request::PinMessage { id, msg_id, pin } => {
                    let _ = ui_tx.send(UiMessage::PinnedMessage {
                        chat_id: id,
                        msg_id: pin.then_some(msg_id),
                    });
                }
                Request::CreateChannel {
                    title,
                    about: _,
                    megagroup: _,
                    members: _,
                } => {
                    let id = next_chat_id;
                    next_chat_id += 1;
                    // Deterministic hue from the id so the letter-circle
                    // avatar (no file is generated for runtime chats) gets a
                    // stable palette color.
                    let hue = ((id as f32 * 0.618_034) % 1.0 + 1.0) % 1.0;
                    chats.borrow_mut().push(DemoChat {
                        id,
                        title,
                        subtitle: String::new(),
                        last_ago: 0,
                        unread: 0,
                        hue,
                    });
                    let _ = ui_tx.send(UiMessage::Dialogs(build_rows(&chats.borrow())));
                    let _ = ui_tx.send(UiMessage::ChatCreated { id });
                }
                Request::LeaveChat { id } | Request::DeleteChat { id } => {
                    chats.borrow_mut().retain(|c| c.id != id);
                    let _ = ui_tx.send(UiMessage::Dialogs(build_rows(&chats.borrow())));
                    let _ = ui_tx.send(UiMessage::ChatGone { id });
                }
                Request::EditChatTitle { id, title } => {
                    if let Some(c) = chats.borrow_mut().iter_mut().find(|c| c.id == id) {
                        c.title = title.clone();
                    }
                    let _ = ui_tx.send(UiMessage::Dialogs(build_rows(&chats.borrow())));
                    if demo_open == Some(id) {
                        let rows = msgs_for(id);
                        let _ = ui_tx.send(UiMessage::Messages { id, title, rows });
                    }
                }
                Request::MarkRead { id } => {
                    let _ = ui_tx.send(UiMessage::ChatRead { id });
                }
                Request::GetChatInfo { id } => {
                    if let Some(detail) = demo_chat_detail(id) {
                        let _ = ui_tx.send(UiMessage::ChatInfo(detail));
                    }
                }
                Request::GetParticipants { id } => {
                    // Tell the UI who we are (admin actions hide on self),
                    // then serve the current member list.
                    let _ = ui_tx.send(UiMessage::MemberSelfId { id: DEMO_SELF_ID });
                    let rows = parts.borrow().get(&id).cloned().unwrap_or_default();
                    let _ = ui_tx.send(UiMessage::Participants {
                        chat_id: id,
                        rows,
                    });
                }
                Request::AdminPromote { id, user_id } | Request::AdminDemote { id, user_id } => {
                    let promote = matches!(req, Request::AdminPromote { .. });
                    if let Some(rows) = parts.borrow_mut().get_mut(&id) {
                        if let Some(p) = rows.iter_mut().find(|p| p.id == user_id) {
                            if p.role != ParticipantRole::Creator {
                                p.role = if promote {
                                    ParticipantRole::Admin
                                } else {
                                    ParticipantRole::Member
                                };
                            }
                        }
                    }
                    // The server would answer through an update; pause briefly
                    // so the demo feels round-trippy, then echo.
                    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
                    let _ = ui_tx.send(UiMessage::MemberUpdated {
                        chat_id: id,
                        user_id,
                    });
                }
                Request::AdminBan { id, user_id, .. } => {
                    if let Some(rows) = parts.borrow_mut().get_mut(&id) {
                        rows.retain(|p| p.id != user_id);
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
                    let _ = ui_tx.send(UiMessage::MemberUpdated {
                        chat_id: id,
                        user_id,
                    });
                }
                Request::GetTopics { id } => {
                    let topics = demo_topics.borrow().get(&id).cloned().unwrap_or_default();
                    let _ = ui_tx.send(UiMessage::Topics {
                        id,
                        is_forum: id == 1002,
                        topics,
                    });
                }
                Request::GetTopicMessages { id, topic_root } => {
                    // Mirror the server thread reply: only the topic's own
                    // messages (root message + its in-thread replies).
                    let rows = msgs_for(id)
                        .into_iter()
                        .filter(|m| {
                            m.id == topic_root
                                || m.reply_to == Some(topic_root)
                                || m.reply_to_top == Some(topic_root)
                        })
                        .collect();
                    let _ = ui_tx.send(UiMessage::TopicMessages {
                        id,
                        root: topic_root,
                        rows,
                    });
                }
                Request::CreateTopic { id, title } => {
                    // New topic: its id is the root service message id, as
                    // the server does (topic keyed by its root message).
                    let nid = next_id;
                    next_id += 1;
                    let mut all = demo_topics.borrow_mut();
                    let list = all.entry(id).or_default();
                    let topic = TopicRow {
                        id: nid as i64,
                        root_msg_id: nid,
                        icon_color: (list.len() % 7) as i32,
                        title: title.clone(),
                    };
                    list.push(topic.clone());
                    drop(all);
                    // The server echoes the root service message.
                    let _ = ui_tx.send(UiMessage::NewMessage {
                        chat_id: id,
                        id: nid,
                        random_id: None,
                        upload_token: None,
                        text: format!("Topic \u{201c}{title}\u{201d} created"),
                        code: vec![],
                        custom_emoji: vec![],
                        date: now,
                        out: false,
                        photo: None,
                        doc: None,
                        sticker: None,
                        reply_to: None,
                        reply_to_top: None,
                        forwarded_from: None,
                        sender_name: None,
                        sender_id: None,
                        reactions: vec![],
                    });
                    let _ = ui_tx.send(UiMessage::Topics {
                        id,
                        is_forum: true,
                        topics: demo_topics.borrow().get(&id).cloned().unwrap_or_default(),
                    });
                    let _ = ui_tx.send(UiMessage::TopicCreated { chat_id: id, topic });
                }
                Request::SendTopicMessage {
                    id,
                    text,
                    topic_root,
                    random_id,
                } => {
                    let nid = next_id;
                    next_id += 1;
                    // The server tags thread messages with a reply header
                    // pointing at the topic root; the echo mirrors that so
                    // the optimistic row merges and stays in the thread view.
                    let _ = ui_tx.send(UiMessage::NewMessage {
                        chat_id: id,
                        id: nid,
                        random_id: Some(random_id),
                        upload_token: None,
                        text,
                        code: vec![],
                        custom_emoji: vec![],
                        date: now,
                        out: true,
                        photo: None,
                        doc: None,
                        sticker: None,
                        reply_to: Some(topic_root),
                        reply_to_top: Some(topic_root),
                        forwarded_from: None,
                        sender_name: None,
                        sender_id: None,
                        reactions: vec![],
                    });
                }
                Request::SetMuted { .. } => {}
                Request::SetBlocked { .. } => {}
                Request::GetPrivacy { key } => {
                    let _ = ui_tx.send(UiMessage::Privacy {
                        key,
                        preset: tg::privacy::PrivacyPreset::Everyone,
                    });
                }
                Request::SetPrivacy { .. } => {}
                Request::SendReaction { id, msg_id, emoji } => {
                    // Demo has no live back-end: echo the reaction
                    // optimistically so the chip appears on the message, as the
                    // real server would via an UpdateMessageReactions.
                    let _ = ui_tx.send(UiMessage::MessageReactions {
                        chat_id: id,
                        msg_id,
                        reactions: vec![crate::bridge::ReactionChip {
                            emoji,
                            count: 1,
                            chosen: true,
                        }],
                    });
                }
                Request::KickParticipant { id, user_id } => {
                    // The server would confirm through an update; echo it.
                    let _ = ui_tx.send(UiMessage::ParticipantKicked {
                        chat_id: id,
                        user_id,
                    });
                }
                Request::Typing { .. } => {}
                Request::GetStickerSets => {
                    // The packs + thumbnails are pre-generated: everything
                    // answers immediately from disk.
                    let bridge_sets: Vec<StickerSetBridge> = demo_stickers
                        .iter()
                        .map(|s| StickerSetBridge {
                            title: s.title.clone(),
                            short_name: s.short_name.clone(),
                            docs: s
                                .docs
                                .iter()
                                .map(|d| (d.doc_id, d.access_hash, d.alt.clone()))
                                .collect(),
                        })
                        .collect();
                    let _ = ui_tx.send(UiMessage::StickerSets(bridge_sets));
                    for set in &demo_stickers {
                        for d in &set.docs {
                            let _ = ui_tx.send(UiMessage::StickerThumbReady {
                                doc_id: d.doc_id,
                                path: Some(d.path.clone()),
                            });
                        }
                    }
                }
                Request::SendSticker {
                    id,
                    doc_id,
                    access_hash: _,
                    random_id,
                } => {
                    let doc = demo_stickers
                        .iter()
                        .flat_map(|s| &s.docs)
                        .find(|d| d.doc_id == doc_id);
                    let Some(doc) = doc else { continue };
                    let nid = next_id;
                    next_id += 1;
                    let _ = ui_tx.send(UiMessage::NewMessage {
                        chat_id: id,
                        id: nid,
                        random_id: Some(random_id),
                        upload_token: None,
                        text: String::new(),
                        code: vec![],
                        custom_emoji: vec![],
                        date: now,
                        out: true,
                        photo: None,
                        doc: None,
                        sticker: Some(StickerMeta {
                            alt: doc.alt.clone(),
                        }),
                        reply_to: None,
                        reply_to_top: None,
                        forwarded_from: None,
                        sender_name: None,
                        sender_id: None,
                        reactions: vec![],
                    });
                    let _ = ui_tx.send(UiMessage::StickerPathReady {
                        chat_id: id,
                        msg_id: nid,
                        path: Some(doc.path.clone()),
                    });
                }
                Request::DownloadSticker { chat_id, msg_id } => {
                    let path = msgs_for(chat_id)
                        .into_iter()
                        .find(|m| m.id == msg_id)
                        .and_then(|m| m.sticker_path);
                    if let Some(p) = path {
                        let _ = ui_tx.send(UiMessage::StickerPathReady {
                            chat_id,
                            msg_id,
                            path: Some(p),
                        });
                    }
                }
                Request::GetMe => {
                    let p = demo_profile.borrow();
                    let _ = ui_tx.send(UiMessage::MyProfile(MyProfile {
                        name: demo_display_name(&p),
                        last_name: p.last_name.clone(),
                        username: p.username.clone(),
                        phone: p.phone.clone(),
                        bio: p.bio.clone(),
                    }));
                }
                Request::UpdateProfile {
                    first_name,
                    last_name,
                    bio,
                } => {
                    {
                        let mut p = demo_profile.borrow_mut();
                        if first_name.is_some() {
                            p.first_name = first_name;
                        }
                        p.last_name = last_name.filter(|s| !s.trim().is_empty());
                        p.bio = bio;
                    }
                    let p = demo_profile.borrow();
                    let _ = ui_tx.send(UiMessage::MyProfile(MyProfile {
                        name: demo_display_name(&p),
                        last_name: p.last_name.clone(),
                        username: p.username.clone(),
                        phone: p.phone.clone(),
                        bio: p.bio.clone(),
                    }));
                }
                Request::GetSessions => {
                    let _ = ui_tx.send(UiMessage::Sessions(demo_sessions()));
                }
                Request::RevokeSession { hash } => {
                    let _ = ui_tx.send(UiMessage::SessionRevoked { hash });
                }
                Request::ClearCache => {
                    clear_cache_dirs(&paths.data());
                    let _ = ui_tx.send(UiMessage::CacheCleared {
                        bytes: cache_bytes_on_disk(&paths.data()),
                    });
                }
                Request::LogOut => {
                    // Invalidate the delayed QR task before the final UI event.
                    demo_qr_gen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if let Err(error) = purge_session_file(paths) {
                        let _ = ui_tx.error(format!(
                            "Could not remove the local session: {error}"
                        ));
                        continue;
                    }
                    clear_cache_dirs(&paths.data());
                    let _ = ui_tx.send(UiMessage::LoggedOut { server_error: None });
                    return;
                }
                Request::QrLoginStart => {
                    // Pseudo-token derived from the current time: every Start
                    // produces a fresh code (unique filename per token so the
                    // path-cached image re-decodes).
                    let seed = now as u64 ^ 0x5eed;
                    let token: Vec<u8> = (0..32u8)
                        .map(|i| {
                            ((seed >> (i % 8)) as u8)
                                .wrapping_mul(31 + i)
                                .wrapping_add(i)
                        })
                        .collect();
                    let png = qr_png_bytes(&login_payload(&token));
                    if let Ok(bytes) = png {
                        let dir = paths.data().join("demo");
                        let _ = std::fs::create_dir_all(&dir);
                        let path = dir.join(format!("login-qr-{}.png", short_hash(&token)));
                        let _ = std::fs::write(&path, bytes);
                        let _ = ui_tx.send(UiMessage::QrCodeReady {
                            path: path.to_string_lossy().into_owned(),
                        });
                        // UI already switched paths; the old file can go.
                        if let Some(old) = demo_qr_last.take() {
                            let _ = std::fs::remove_file(old);
                        }
                        demo_qr_last = Some(path);
                    }
                    // Auto-complete after ~8 s so QA can close the flow offline
                    // ("confirmed" flashes midway to exercise the status line).
                    // The canned dialogs ride along right after LoginOk — the
                    // real path re-fetches them via `serve_login` returning;
                    // the demo runtime has no such hand-off, so mirror it here
                    // or the sidebar stays empty post-QR-login.
                    let gen = demo_qr_gen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                    let ui_tx2 = ui_tx.clone();
                    let running = demo_qr_gen.clone();
                    let rows = build_rows(&chats.borrow());
                    tokio::spawn(async move {
                        use std::sync::atomic::Ordering;
                        for i in 0..8 {
                            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                            if running.load(Ordering::SeqCst) != gen {
                                return;
                            }
                            if i == 3 {
                                if running.load(Ordering::SeqCst) != gen {
                                    return;
                                }
                                let _ = ui_tx2.send(UiMessage::QrScanConfirmed);
                            }
                        }
                        if running.load(Ordering::SeqCst) != gen {
                            return;
                        }
                        running.store(0, Ordering::SeqCst);
                        let _ = ui_tx2.send(UiMessage::LoginOk {
                            name: "QR Demo".to_string(),
                        });
                        let _ = ui_tx2.send(UiMessage::Dialogs(rows));
                    });
                }
                Request::QrLoginCancel => {
                    demo_qr_gen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                _ => {}
            }
        }
        // Simulated peer activity in Camille's chat: typing burst → message.
        {
            let now_inst = std::time::Instant::now();
            let typing_on = now_inst + std::time::Duration::from_secs(3) >= next_incoming
                && now_inst < next_incoming;
            if typing_on != typing_sent {
                typing_sent = typing_on;
                let _ = ui_tx.send(UiMessage::PeerTyping {
                    chat_id: 1001,
                    typing: typing_on,
                });
            }
            if now_inst >= next_incoming {
                let text = incoming[incoming_idx % incoming.len()].to_string();
                incoming_idx += 1;
                let _ = ui_tx.send(UiMessage::PeerTyping {
                    chat_id: 1001,
                    typing: false,
                });
                typing_sent = false;
                let date = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs() as i32;
                let _ = ui_tx.send(UiMessage::NewMessage {
                    chat_id: 1001,
                    id: next_id,
                    random_id: None,
                    upload_token: None,
                    text,
                    code: vec![],
                    custom_emoji: vec![],
                    date,
                    out: false,
                    photo: None,
                    doc: None,
                    sticker: None,
                    reply_to: None,
                    reply_to_top: None,
                    forwarded_from: None,
                    sender_name: None,
                    sender_id: None,
                    reactions: vec![],
                });
                next_id += 1;
                next_incoming = now_inst + std::time::Duration::from_secs(45);
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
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
    ui_tx: &AccountUiSender,
    req_rx: &mut mpsc::UnboundedReceiver<Request>,
    cache: &Path,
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
                        let _ = ui_tx.error("API_HASH is missing — rebuild with TG_API_HASH or add it to .env"
                            .to_string());
                        continue;
                    };
                    match tg.request_login_code(hash, &phone).await {
                        Ok(t) => {
                            token = Some(t);
                            password = None;
                            let _ = ui_tx.send(UiMessage::LoginCodeRequired);
                        }
                        Err(e) => {
                            let _ = ui_tx.error(format!("Could not send the code: {e}"));
                        }
                    }
                }
                Request::LoginCode { code } => {
                    let Some(t) = token.as_ref() else {
                        let _ = ui_tx.error("No code request in progress — enter your phone again".to_string());
                        continue;
                    };
                    match tg.sign_in(t, &code).await {
                        Ok(Ok(())) => {
                            // Phone/2FA authentication wins over any detached
                            // QR poller still completing an older request.
                            qr_cancel.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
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
                                ui_tx.error("Invalid code, try again".to_string());
                        }
                        Ok(Err(SignInError::SignUpRequired)) => {
                            let _ = ui_tx.error("This number is not registered. Sign up in the official Telegram app first (free)"
                                .to_string());
                        }
                        Ok(Err(e)) => {
                            let _ = ui_tx.error(format!("Sign in failed: {e}"));
                        }
                        Err(e) => {
                            let _ = ui_tx.error(format!("Sign in failed: {e}"));
                        }
                    }
                }
                Request::LoginPassword { password: pwd } => {
                    let Some(t) = password.take() else { continue };
                    match tg.check_password(t, &pwd).await {
                        Ok(Ok(())) => {
                            // Phone/2FA authentication wins over any detached
                            // QR poller still completing an older request.
                            qr_cancel.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            let _ = ui_tx.send(UiMessage::LoginOk {
                                name: String::new(),
                            });
                            return;
                        }
                        Ok(Err(new_token)) => {
                            password = Some(new_token);
                            let _ = ui_tx.error("Wrong password, try again".to_string());
                        }
                        Err(e) => {
                            let _ = ui_tx.error(format!("2FA failed: {e}"));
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
                        cache.to_path_buf(),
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
    ui_tx: AccountUiSender,
    cache: PathBuf,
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
        let dir = cache.join("media");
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
            if cancel.load(Ordering::SeqCst) != gen {
                return;
            }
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
                                        if cancel.load(Ordering::SeqCst) != gen {
                                            return;
                                        }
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
                                        if cancel.load(Ordering::SeqCst) != gen {
                                            return;
                                        }
                                        let _ = ui_tx.send(UiMessage::QrLoginFailed {
                                            error: format!("Could not save the QR code: {e}"),
                                        });
                                        return;
                                    }
                                }
                            }
                            Err(e) => {
                                if cancel.load(Ordering::SeqCst) != gen {
                                    return;
                                }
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
                    if cancel.load(Ordering::SeqCst) != gen {
                        return;
                    }
                    eprintln!(
                        "[telegram-rs] qr: server asked to migrate login to DC {} \
                         (token {}), now importing there",
                        mig.dc_id,
                        short_hash(&mig.token)
                    );
                }
                Ok(tl::enums::auth::LoginToken::Success(success_res)) => {
                    if cancel.load(Ordering::SeqCst) != gen {
                        return;
                    }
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
                    if cancel.load(Ordering::SeqCst) != gen {
                        return;
                    }
                    continue;
                }
            }
            tokio::time::sleep(QR_POLL_INTERVAL).await;
            if cancel.load(Ordering::SeqCst) != gen {
                return;
            }
        }
    });
}

/// 64-bit FNV-1a, hex-encoded: short collision-resistant suffix used to give
/// each QR token its own PNG filename (the UI caches decoded images by path).
fn short_hash(bytes: &[u8]) -> String {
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

/// Shared download state: on-disk photo/document paths (keyed by chat/message),
/// sticker document references (for re-sending) and a concurrency cap for
/// background MTProto transfers.
struct Downloads {
    cache: PathBuf,
    photos: Mutex<HashMap<(i64, i32), String>>,
    docs: Mutex<HashMap<(i64, i32), String>>,
    stickers: Mutex<HashMap<(i64, i32), String>>,
    /// Document references seen in the picker listing:
    /// `doc_id -> (access_hash, file_reference)`, needed by `SendSticker`.
    sticker_refs: Mutex<HashMap<i64, (i64, Vec<u8>)>>,
    /// On-disk picker thumbnails: `doc_id -> path`.
    thumbs: Mutex<HashMap<i64, String>>,
    /// Custom emoji paths; `None` marks a queued resolution/download.
    custom_emoji: Mutex<HashMap<i64, Option<PathBuf>>>,
    tasks: Mutex<tokio::task::JoinSet<()>>,
    sem: Arc<Semaphore>,
    /// Picker thumbnails use their own small budget so user-initiated
    /// sticker loads never queue behind the startup media backlog
    /// (avatars + history photo thumbnails can hold the shared semaphore
    /// for tens of seconds on a real account).
    thumb_sem: Arc<Semaphore>,
}

impl Downloads {
    fn new(cache: PathBuf) -> Self {
        Self {
            cache,
            photos: Mutex::new(HashMap::new()),
            docs: Mutex::new(HashMap::new()),
            stickers: Mutex::new(HashMap::new()),
            sticker_refs: Mutex::new(HashMap::new()),
            thumbs: Mutex::new(HashMap::new()),
            custom_emoji: Mutex::new(HashMap::new()),
            tasks: Mutex::new(tokio::task::JoinSet::new()),
            sem: Arc::new(Semaphore::new(DOWNLOAD_CONCURRENCY)),
            thumb_sem: Arc::new(Semaphore::new(DOWNLOAD_CONCURRENCY)),
        }
    }

    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        self.tasks.lock().unwrap().spawn(task);
    }

    async fn shutdown(&self) {
        let mut tasks = std::mem::replace(
            &mut *self.tasks.lock().unwrap(),
            tokio::task::JoinSet::new(),
        );
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    }

    async fn clear(&self) {
        // Join before deleting files: aborted tasks cannot recreate cache
        // entries or emit late Ready events after CacheCleared.
        self.shutdown().await;
        self.photos.lock().unwrap().clear();
        self.docs.lock().unwrap().clear();
        self.stickers.lock().unwrap().clear();
        self.sticker_refs.lock().unwrap().clear();
        self.thumbs.lock().unwrap().clear();
        self.custom_emoji.lock().unwrap().clear();
        clear_cache_dirs(&self.cache);
    }

    fn path(&self, chat_id: i64, msg_id: i32) -> Option<String> {
        self.photos.lock().unwrap().get(&(chat_id, msg_id)).cloned()
    }

    fn insert(&self, chat_id: i64, msg_id: i32, path: String) {
        self.photos.lock().unwrap().insert((chat_id, msg_id), path);
    }

    fn doc_path(&self, chat_id: i64, msg_id: i32) -> Option<String> {
        self.docs.lock().unwrap().get(&(chat_id, msg_id)).cloned()
    }

    fn insert_doc(&self, chat_id: i64, msg_id: i32, path: String) {
        self.docs.lock().unwrap().insert((chat_id, msg_id), path);
    }

    fn sticker_path(&self, chat_id: i64, msg_id: i32) -> Option<String> {
        self.stickers
            .lock()
            .unwrap()
            .get(&(chat_id, msg_id))
            .cloned()
    }

    fn insert_sticker(&self, chat_id: i64, msg_id: i32, path: String) {
        self.stickers
            .lock()
            .unwrap()
            .insert((chat_id, msg_id), path);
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
/// Hash all server-provided fields that can affect a history row. `Hash` uses
/// length-delimited string/sequence encodings, avoiding ambiguous hand-built
/// signatures such as `id:text.len()` concatenation.
fn messages_signature(messages: &[tg::model::MessageInfo]) -> u64 {
    use std::hash::{Hash, Hasher};

    fn hash_media(media: &Option<tg::model::MediaKind>, hasher: &mut std::hash::DefaultHasher) {
        use tg::model::MediaKind;
        std::mem::discriminant(media).hash(hasher);
        match media {
            Some(MediaKind::Photo { width, height }) => (width, height).hash(hasher),
            Some(
                MediaKind::Document { name, size }
                | MediaKind::Gif { name, size }
                | MediaKind::Sticker { name, size, .. },
            ) => (name, size).hash(hasher),
            Some(MediaKind::Video {
                name,
                size,
                duration,
            }) => (name, size, duration.to_bits()).hash(hasher),
            Some(MediaKind::Audio {
                name,
                size,
                voice,
                duration,
            }) => (name, size, voice, duration.to_bits()).hash(hasher),
            None => {}
        }
    }

    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    messages.len().hash(&mut hasher);
    for message in messages {
        (
            message.id,
            &message.text,
            message.date,
            message.out,
            message.reply_to,
            message.reply_to_top,
            &message.sender_name,
            message.sender_id,
            message.pinned,
        )
            .hash(&mut hasher);
        if let Some(forwarded) = &message.forwarded {
            (forwarded.chat_id, &forwarded.name).hash(&mut hasher);
        } else {
            None::<(Option<i64>, Option<String>)>.hash(&mut hasher);
        }
        message.code.len().hash(&mut hasher);
        for entity in &message.code {
            (entity.start, entity.end, &entity.block).hash(&mut hasher);
        }
        message.custom_emoji.len().hash(&mut hasher);
        for entity in &message.custom_emoji {
            (&entity.range, entity.document_id).hash(&mut hasher);
        }
        hash_media(&message.media, &mut hasher);
        message.reactions.len().hash(&mut hasher);
        for reaction in &message.reactions {
            (&reaction.emoji, reaction.count, reaction.mine).hash(&mut hasher);
        }
    }
    hasher.finish()
}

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
        downloads.sticker_path(chat_id, m.id)
    } else {
        None
    };
    MsgRow {
        id: m.id,
        text: m.text,
        code: m
            .code
            .into_iter()
            .map(|c| CodeSpan {
                start: c.start,
                end: c.end,
                block: c.block,
            })
            .collect(),
        custom_emoji: m.custom_emoji,
        date: m.date,
        out: m.out,
        photo_path: photo.as_ref().and_then(|_| downloads.path(chat_id, m.id)),
        photo,
        doc_path: doc.as_ref().and_then(|_| downloads.doc_path(chat_id, m.id)),
        doc,
        sticker,
        sticker_path,
        reply_to: m.reply_to,
        reply_to_top: m.reply_to_top,
        forwarded_from,
        uploading: None,
        upload_token: None,
        random_id: None,
        read: false,
        sender_name: m.sender_name,
        sender_id: m.sender_id,
        reactions: m
            .reactions
            .iter()
            .map(|r| crate::bridge::ReactionChip {
                emoji: r.emoji.clone(),
                count: r.count,
                chosen: r.mine,
            })
            .collect(),
        pinned: m.pinned,
    }
}

/// Reloads the dialog list from the server, refreshes the id→peer map and
/// pushes the updated list to the UI. Used at boot and after any chat-list
/// mutation (create / leave / delete / rename), so both the UI rows and the
/// peer cache stay consistent.
async fn refresh_dialogs(
    tg: &Telegram,
    ui_tx: &AccountUiSender,
    peers: &mut HashMap<i64, (String, PeerRef)>,
    cache: &Path,
) -> anyhow::Result<()> {
    let dialogs = tg.get_dialogs().await?;
    let avatars: HashMap<i64, String> = avatar_files(cache).into_iter().collect();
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
                // `Dialogs` replaces the UI rows, so carry every memoized
                // avatar instead of blanking photos until the next download.
                avatar_path: avatars.get(&id).cloned(),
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
    tg: Telegram,
    updates_rx: tokio::sync::mpsc::Receiver<UpdatesLike>,
    ui_tx: &AccountUiSender,
    req_rx: &mut mpsc::UnboundedReceiver<Request>,
    peers: &mut HashMap<i64, (String, PeerRef)>,
    notify_pref: &NotifyPref,
    paths: &AccountPaths,
    account: AccountId,
    notification_view: Arc<NotificationView>,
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
            tg.shutdown().await;
            return;
        }
    };

    let tg = Arc::new(tg);
    let downloads = Arc::new(Downloads::new(paths.data()));
    for (chat_id, (_, peer_ref)) in peers.iter() {
        spawn_avatar(
            tg.clone(),
            ui_tx.clone(),
            downloads.clone(),
            *chat_id,
            *peer_ref,
        );
    }
    for (chat_id, path) in avatar_files(&paths.data()) {
        let _ = ui_tx.send(UiMessage::AvatarReady {
            chat_id,
            path: Some(path),
        });
    }
    let notifications_active = Arc::new(std::sync::atomic::AtomicBool::new(true));

    let refresh = std::time::Duration::from_secs(15);
    let mut last_refresh = std::time::Instant::now();
    let mut open_id: Option<i64> = None;
    let mut open_sig: Option<u64> = None;
    // Bot-api id of the signed-in user, resolved lazily on the first
    // member-list fetch (sent to the UI as `MemberSelfId`).
    let mut self_id: Option<i64> = None;

    let save_every = std::time::Duration::from_secs(30);
    let mut last_save = std::time::Instant::now();
    let session = tg.session().clone();
    let session_path = paths.session();
    let account_key = account.to_string();

    // Latest search request + when it was last actually run (throttle).
    let mut last_search: Option<(Option<i64>, String, u64, std::time::Instant)> = None;

    let started = std::time::Instant::now();
    let grace = std::time::Duration::from_secs(10);

    let server_error;
    'session: loop {
        let pending_in: Vec<Request> = std::iter::from_fn(|| req_rx.try_recv().ok()).collect();

        // Coalesce Search requests (the UI sends one per keystroke): keep the
        // latest query per mode, and split them from the interactive work.
        let mut searches: Vec<(Option<i64>, String, u64)> = Vec::new();
        let count = pending_in.len();
        let mut pending: Vec<Request> = Vec::with_capacity(count);
        for r in pending_in {
            match r {
                Request::Search {
                    id,
                    query,
                    request_id,
                } => {
                    searches.retain(|(m, _, _)| *m != id);
                    searches.push((id, query.trim().to_string(), request_id));
                }
                other => pending.push(other),
            }
        }
        prioritize(&mut pending);
        for req in pending {
            if matches!(&req, Request::LogOut) {
                notifications_active.store(false, std::sync::atomic::Ordering::SeqCst);
                server_error = tg.log_out().await.err().map(|error| error.to_string());
                break 'session;
            }
            if let Request::OpenChat { id } = req {
                open_id = Some(id);
                open_sig = None;
            }
            handle_request(&tg, ui_tx, req, peers, &downloads, &mut self_id).await;
        }
        // Run throttled searches: re-running the same query within the window
        // is skipped (typing floods → one MTProto round-trip per pause).
        for (mode, query, request_id) in &searches {
            let throttled = last_search.as_ref().is_some_and(|(m, q, r, t)| {
                m == mode && q == query && r == request_id && t.elapsed() < SEARCH_THROTTLE
            });
            if throttled {
                continue;
            }
            last_search = Some((
                *mode,
                query.clone(),
                *request_id,
                std::time::Instant::now(),
            ));
            handle_request(
                &tg,
                ui_tx,
                Request::Search {
                    id: *mode,
                    query: query.clone(),
                    request_id: *request_id,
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
                        let sig = messages_signature(&msgs);
                        if Some(&sig) != open_sig.as_ref() {
                            open_sig = Some(sig);
                            let rows: Vec<MsgRow> = msgs
                                .iter()
                                .map(|m| msg_row_from_info(m.clone(), open, &downloads, peers))
                                .collect();
                            let _ = ui_tx.send(UiMessage::Messages {
                                id: open,
                                title: title.clone(),
                                rows,
                            });
                            spawn_custom_emoji_downloads(
                                &tg,
                                ui_tx,
                                &downloads,
                                msgs.iter().flat_map(|message| {
                                    message.custom_emoji.iter().map(|entity| entity.document_id)
                                }),
                            );
                            // Warm photo thumbnails for any new photo messages.
                            for m in &msgs {
                                if matches!(m.media, Some(tg::model::MediaKind::Photo { .. })) {
                                    spawn_photo(
                                        tg.clone(),
                                        ui_tx.clone(),
                                        downloads.clone(),
                                        open,
                                        *peer_ref,
                                        m.id,
                                    );
                                }
                                if matches!(m.media, Some(tg::model::MediaKind::Sticker { .. })) {
                                    spawn_sticker_download(
                                        tg.clone(),
                                        ui_tx.clone(),
                                        downloads.clone(),
                                        open,
                                        *peer_ref,
                                        m.id,
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }

        if last_save.elapsed() >= save_every {
            last_save = std::time::Instant::now();
            if let Err(e) = save_secure(&session, &session_path, &account_key) {
                eprintln!("session save failed: {e}");
            }
        }

        let dispatch = |update| {
            if started.elapsed() >= grace {
                // Startup grace suppresses only desktop notifications; every
                // update must still reach state or reconnect history is lost.
                // Visibility is global: inactive accounts always notify, while
                // the active account suppresses only its currently open chat.
                if let Update::NewMessage(msg) = &update {
                    if let Some(peer) = msg.peer() {
                        if let Some(cid) = peer.id().bot_api_dialog_id() {
                            if notify_pref.enabled() {
                                let title = peers
                                    .get(&cid)
                                    .map(|(t, _)| t.clone())
                                    .unwrap_or_else(|| "Message".to_string());
                                notify_new_message_guarded(
                                    account,
                                    cid,
                                    &title,
                                    &crate::state::preview_text(
                                        msg.text(),
                                        &None,
                                        &None,
                                        &None,
                                    ),
                                    notification_view.clone(),
                                    notifications_active.clone(),
                                );
                            }
                        }
                    }
                }
            }
            handle_update(&tg, ui_tx, &downloads, update, peers, open_id);
        };
        if let Ok(Ok(update)) =
            tokio::time::timeout(std::time::Duration::from_millis(200), updates.next()).await
        {
            dispatch(update);
        }
        // UpdateStream exposes no non-blocking drain; a buffered item still
        // polls ready, so a 1 ms budget only costs the empty-queue exit.
        while let Ok(Ok(update)) =
            tokio::time::timeout(std::time::Duration::from_millis(1), updates.next()).await
        {
            dispatch(update);
        }
    }

    // No transfer, upload, periodic save or update may outlive local logout.
    downloads.shutdown().await;
    tg.shutdown().await;
    if let Err(error) = purge_session_file(paths) {
        let _ = ui_tx.error(format!(
            "Could not remove the local session: {error}"
        ));
        return;
    }
    clear_cache_dirs(&paths.data());
    let _ = ui_tx.send(UiMessage::LoggedOut { server_error });
}

fn handle_update(
    tg: &Arc<Telegram>,
    ui_tx: &AccountUiSender,
    downloads: &Arc<Downloads>,
    update: Update,
    peers: &HashMap<i64, (String, PeerRef)>,
    open_id: Option<i64>,
) {
    match update {
        Update::NewMessage(msg) => {
            if let Some(peer) = msg.peer() {
                let Some(chat_id) = peer.id().bot_api_dialog_id() else {
                    return;
                };
                let (photo, doc, sticker) =
                    media_to_row(tg::client::media_kind(msg.media().as_ref()));
                let custom_emoji = msg
                    .fmt_entities()
                    .map(|entities| {
                        tg::custom_emoji::extract_custom_emoji(msg.text(), entities)
                    })
                    .unwrap_or_default();
                spawn_custom_emoji_downloads(
                    tg,
                    ui_tx,
                    downloads,
                    custom_emoji.iter().map(|entity| entity.document_id),
                );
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
                let _ = ui_tx.send(UiMessage::NewMessage {
                    chat_id,
                    id: msg.id(),
                    random_id: None,
                    upload_token: None,
                    text: msg.text().to_string(),
                    code: code_entities_of(&msg)
                        .into_iter()
                        .map(|c| CodeSpan {
                            start: c.start,
                            end: c.end,
                            block: c.block,
                        })
                        .collect(),
                    custom_emoji,
                    date: msg.date().as_second() as i32,
                    out: msg.outgoing(),
                    photo,
                    doc,
                    sticker,
                    reply_to: msg.reply_to_message_id(),
                    // Thread root (`reply_to_top_id`): keeps in-thread replies to
                    // other posts visible in the topic view (grammers exposes
                    // only the direct reply target).
                    reply_to_top: {
                        let m: &grammers_client::message::Message = &msg;
                        match &m.raw {
                            tl::enums::Message::Message(tl::types::Message {
                                reply_to: Some(tl::enums::MessageReplyHeader::Header(header)),
                                ..
                            }) => header.reply_to_top_id,
                            _ => None,
                        }
                    },
                    forwarded_from,
                    sender_name,
                    sender_id,
                    // Brand-new messages rarely carry reactions yet; they arrive
                    // (and are rendered) as a later Update::MessageReactions.
                    reactions: vec![],
                });
            }
        }
        Update::MessageEdited(msg) => {
            if let Some(peer) = msg.peer() {
                let Some(chat_id) = peer.id().bot_api_dialog_id() else {
                    return;
                };
                let custom_emoji = msg
                    .fmt_entities()
                    .map(|entities| {
                        tg::custom_emoji::extract_custom_emoji(msg.text(), entities)
                    })
                    .unwrap_or_default();
                spawn_custom_emoji_downloads(
                    tg,
                    ui_tx,
                    downloads,
                    custom_emoji.iter().map(|entity| entity.document_id),
                );
                let _ = ui_tx.send(UiMessage::MessageEdited {
                    chat_id,
                    id: msg.id(),
                    text: msg.text().to_string(),
                    code: vec![],
                    custom_emoji,
                    date: msg.date().as_second() as i32,
                });
            }
        }
        Update::MessageDeleted(m) => {
            // Non-channel deletion updates carry no peer, and the UI only
            // tracks message ids for the open chat. Channel updates are
            // self-scoping and must not depend on which chat is open.
            let chat_id = m
                .channel_id()
                .and_then(|id| {
                    grammers_session::types::PeerId::channel(id)?.bot_api_dialog_id()
                })
                .or(open_id);
            if let Some(chat_id) = chat_id {
                let _ = ui_tx.send(UiMessage::MessageDeleted {
                    chat_id,
                    ids: m.messages().to_vec(),
                });
            }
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

/// Maps a core `ChatDetail` onto its bridge duplicate.
fn chat_detail_to_bridge(d: tg::model::ChatDetail) -> ChatDetail {
    let kind = match d.kind {
        tg::model::ChatKind::User => ChatKind::User,
        tg::model::ChatKind::Group => ChatKind::Group,
        tg::model::ChatKind::Channel => ChatKind::Channel,
        tg::model::ChatKind::Bot => ChatKind::Bot,
    };
    ChatDetail {
        id: d.id,
        title: d.title,
        kind,
        username: d.username,
        bio: d.bio,
        phone: d.phone,
        members_count: d.members_count,
        is_forum: d.is_forum,
    }
}

/// Maps a core `TopicInfo` onto its bridge duplicate.
fn topic_to_bridge(t: tg::model::TopicInfo) -> TopicRow {
    TopicRow {
        id: t.id,
        root_msg_id: t.root_msg_id,
        title: t.title,
        icon_color: t.icon_color,
    }
}

/// Maps a core `ParticipantRow` onto its bridge duplicate.
fn participant_to_bridge(p: tg::model::ParticipantRow) -> ParticipantRow {
    let role = match p.role {
        tg::model::ParticipantRole::Creator => ParticipantRole::Creator,
        tg::model::ParticipantRole::Admin => ParticipantRole::Admin,
        tg::model::ParticipantRole::Member => ParticipantRole::Member,
    };
    ParticipantRow {
        id: p.id,
        name: p.name,
        username: p.username,
        role,
    }
}

/// Sends plain or topic text with the UI's random id so the server response
/// can replace the optimistic row instead of leaving a duplicate behind.
async fn send_text(
    tg: &Telegram,
    peer: PeerRef,
    text: &str,
    reply_to: Option<i32>,
    topic_root: Option<i32>,
    schedule_at: Option<i64>,
    random_id: i64,
) -> anyhow::Result<i32> {
    let reply_to = reply_to.map_or_else(
        || {
            topic_root.map(|root| {
                tl::enums::InputReplyTo::Message(tl::types::InputReplyToMessage {
                    reply_to_msg_id: 0,
                    top_msg_id: Some(root),
                    reply_to_peer_id: None,
                    quote_text: None,
                    quote_entities: None,
                    quote_offset: None,
                    quote_rich: None,
                    poll_option: None,
                    monoforum_peer_id: None,
                    todo_item_id: None,
                })
            })
        },
        |msg_id| {
            Some(tl::enums::InputReplyTo::Message(
                tl::types::InputReplyToMessage {
                    reply_to_msg_id: msg_id,
                    top_msg_id: None,
                    reply_to_peer_id: None,
                    quote_text: None,
                    quote_entities: None,
                    quote_offset: None,
                    quote_rich: None,
                    poll_option: None,
                    monoforum_peer_id: None,
                    todo_item_id: None,
                },
            ))
        },
    );
    let updates = tg
        .client()
        .invoke(&tl::functions::messages::SendMessage {
            no_webpage: false,
            silent: false,
            background: false,
            clear_draft: false,
            noforwards: false,
            update_stickersets_order: false,
            rich_message: None,
            invert_media: false,
            allow_paid_floodskip: false,
            peer: peer.into(),
            reply_to,
            message: text.to_string(),
            random_id,
            reply_markup: None,
            entities: None,
            schedule_date: schedule_at.map(|secs| secs as i32),
            schedule_repeat_period: None,
            send_as: None,
            quick_reply_shortcut: None,
            effect: None,
            allow_paid_stars: None,
            suggested_post: None,
        })
        .await?;
    sent_message_id(updates, random_id)
        .ok_or_else(|| anyhow::anyhow!("server returned no id for the sent message"))
}

fn sent_message_id(updates: tl::enums::Updates, random_id: i64) -> Option<i32> {
    fn from_updates(updates: &[tl::enums::Update], random_id: i64) -> Option<i32> {
        updates
            .iter()
            .find_map(|update| match update {
                tl::enums::Update::MessageId(u) if u.random_id == random_id => Some(u.id),
                _ => None,
            })
            .or_else(|| {
                updates.iter().find_map(|update| match update {
                    tl::enums::Update::NewMessage(u) => match &u.message {
                        tl::enums::Message::Message(m) => Some(m.id),
                        tl::enums::Message::Service(m) => Some(m.id),
                        tl::enums::Message::Empty(m) => Some(m.id),
                    },
                    tl::enums::Update::NewChannelMessage(u) => match &u.message {
                        tl::enums::Message::Message(m) => Some(m.id),
                        tl::enums::Message::Service(m) => Some(m.id),
                        tl::enums::Message::Empty(m) => Some(m.id),
                    },
                    _ => None,
                })
            })
    }

    match updates {
        tl::enums::Updates::UpdateShortSentMessage(u) => Some(u.id),
        tl::enums::Updates::Updates(u) => from_updates(&u.updates, random_id),
        tl::enums::Updates::Combined(u) => from_updates(&u.updates, random_id),
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
fn echo_sent(
    ui_tx: &AccountUiSender,
    chat_id: i64,
    id: i32,
    text: String,
    date: i32,
    reply_to: Option<i32>,
    reply_to_top: Option<i32>,
    random_id: Option<i64>,
    upload_token: Option<u64>,
) {
    let _ = ui_tx.send(UiMessage::NewMessage {
        chat_id,
        id,
        random_id,
        upload_token,
        text,
        code: vec![],
        custom_emoji: vec![],
        date,
        out: true,
        photo: None,
        doc: None,
        sticker: None,
        reply_to,
        reply_to_top,
        forwarded_from: None,
        sender_name: None,
        sender_id: None,
        reactions: vec![],
    });
}

async fn handle_request(
    tg: &Arc<Telegram>,
    ui_tx: &AccountUiSender,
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
                    let msgs: Vec<MsgRow> = messages
                        .into_iter()
                        .map(|m| msg_row_from_info(m, id, downloads, peers))
                        .collect();
                    let _ = ui_tx.send(UiMessage::Messages {
                        id,
                        title: title.clone(),
                        rows: msgs.clone(),
                    });
                    spawn_custom_emoji_downloads(
                        tg,
                        ui_tx,
                        downloads,
                        msgs.iter().flat_map(|message| {
                            message.custom_emoji.iter().map(|entity| entity.document_id)
                        }),
                    );
                    // Fetch photo thumbnails asynchronously: the conversation
                    // is shown immediately, thumbnails stream in as they come.
                    for m in &msgs {
                        if m.photo.is_some() {
                            spawn_photo(
                                tg.clone(),
                                ui_tx.clone(),
                                downloads.clone(),
                                id,
                                *peer_ref,
                                m.id,
                            );
                        }
                        if m.sticker.is_some() {
                            spawn_sticker_download(
                                tg.clone(),
                                ui_tx.clone(),
                                downloads.clone(),
                                id,
                                *peer_ref,
                                m.id,
                            );
                        }
                    }
                    // The chat's pinned message, if any (banner + jump target).
                    match tg.get_pinned_message(peer_ref).await {
                        Ok(Some(pinned)) => {
                            let _ = ui_tx.send(UiMessage::PinnedMessage {
                                chat_id: id,
                                msg_id: Some(pinned.id),
                            });
                        }
                        Ok(None) => {
                            let _ = ui_tx.send(UiMessage::PinnedMessage {
                                chat_id: id,
                                msg_id: None,
                            });
                        }
                        Err(_) => {}
                    }
                }
                Err(e) => {
                    let _ = ui_tx.error_scoped(
                        format!("Could not load messages: {e}"),
                        Some(id),
                        None,
                    );
                }
            },
            None => {
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(id), None);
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
        Request::SendMessage {
            id,
            text,
            reply_to,
            schedule_at,
            random_id,
        } => match peers.get(&id) {
            Some((_, peer_ref)) => {
                match send_text(
                    tg,
                    *peer_ref,
                    &text,
                    reply_to,
                    None,
                    schedule_at,
                    random_id,
                )
                .await
                {
                    Ok(msg_id) => {
                        let date = schedule_at.unwrap_or_else(|| {
                            std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap_or_default()
                                .as_secs() as i64
                        }) as i32;
                        echo_sent(
                            ui_tx,
                            id,
                            msg_id,
                            text,
                            date,
                            reply_to,
                            reply_to,
                            Some(random_id),
                            None,
                        );
                    }
                    Err(e) => {
                        let _ = ui_tx.error_scoped(format!("Send failed: {e}"), Some(id), None);
                    }
                }
            }
            None => {
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(id), None);
            }
        },
        Request::SendMedia {
            id,
            path,
            caption,
            is_photo: _,
            reply_to,
            token,
        } => match peers.get(&id) {
            Some((_, peer_ref)) => spawn_upload(
                tg.clone(),
                ui_tx.clone(),
                downloads.clone(),
                id,
                *peer_ref,
                std::path::PathBuf::from(path),
                caption,
                reply_to,
                token,
            ),
            None => {
                cleanup_clipboard_temp(&downloads.cache, std::path::Path::new(&path));
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(id), None);
            }
        },
        Request::ForwardMessage {
            from_chat,
            msg_id,
            to_chat,
        } => match (peers.get(&from_chat), peers.get(&to_chat)) {
            (Some((_, from_peer)), Some((_, to_peer))) => {
                if let Err(e) = tg.forward_message(from_peer, msg_id, to_peer).await {
                    let _ = ui_tx.error(format!("Forward failed: {e}"));
                }
            }
            _ => {
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(from_chat), None);
            }
        },
        Request::SendReaction { id, msg_id, emoji } => match peers.get(&id) {
            Some((_, peer_ref)) => {
                if let Err(e) = tg.send_reaction(peer_ref, msg_id, &emoji).await {
                    let _ = ui_tx.error_scoped(format!("Reaction failed: {e}"), Some(id), None);
                }
            }
            None => {
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(id), None);
            }
        },
        Request::DownloadDoc { chat_id, msg_id } => {
            if let Some((_, peer_ref)) = peers.get(&chat_id) {
                spawn_doc_download(
                    tg.clone(),
                    ui_tx.clone(),
                    downloads.clone(),
                    chat_id,
                    *peer_ref,
                    msg_id,
                );
            }
        }
        Request::DownloadSticker { chat_id, msg_id } => {
            if let Some((_, peer_ref)) = peers.get(&chat_id) {
                spawn_sticker_download(
                    tg.clone(),
                    ui_tx.clone(),
                    downloads.clone(),
                    chat_id,
                    *peer_ref,
                    msg_id,
                );
            }
        }
        Request::SendSticker {
            id,
            doc_id,
            access_hash,
            random_id,
        } => match peers.get(&id) {
            Some((_, peer_ref)) => {
                let file_reference = downloads
                    .sticker_refs
                    .lock()
                    .unwrap()
                    .get(&doc_id)
                    .map(|(_, r)| r.clone())
                    .unwrap_or_default();
                match tg
                    .send_sticker(peer_ref, doc_id, access_hash, file_reference, None)
                    .await
                {
                    Ok(msg_id) => {
                        let date = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_secs() as i32;
                        echo_sent(
                            ui_tx,
                            id,
                            msg_id,
                            String::new(),
                            date,
                            None,
                            None,
                            Some(random_id),
                            None,
                        );
                    }
                    Err(e) => {
                        let _ = ui_tx.error_scoped(format!("Send failed: {e}"), Some(id), None);
                    }
                }
            }
            None => {
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(id), None);
            }
        },
        Request::GetStickerSets => match tg.sticker_sets().await {
            Ok(sets) => {
                // Remember the document references so picker clicks can
                // re-send the exact sticker.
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
                // placeholder until `StickerThumbReady` streams in.
                for s in &sets {
                    for d in &s.docs {
                        spawn_thumb_download(tg.clone(), ui_tx.clone(), downloads.clone(), d.id);
                    }
                }
                let _ = ui_tx.send(UiMessage::StickerSets(bridge_sets));
            }
            Err(e) => {
                let _ = ui_tx.error(format!("Could not load sticker packs: {e}"));
            }
        },
        Request::GetMe => match tg.get_me().await {
            Ok(p) => {
                let _ = ui_tx.send(UiMessage::MyProfile(MyProfile {
                    name: p.name,
                    last_name: p.last_name,
                    username: p.username,
                    phone: p.phone,
                    bio: p.bio,
                }));
            }
            Err(e) => {
                let _ = ui_tx.error(format!("Could not load profile: {e}"));
            }
        },
        Request::UpdateProfile {
            first_name,
            last_name,
            bio,
        } => {
            if let Err(e) = tg.update_profile(first_name, last_name, bio).await {
                let _ = ui_tx.error(format!("Could not update profile: {e}"));
            }
            // Echo the refreshed profile either way (server state is the truth).
            match tg.get_me().await {
                Ok(p) => {
                    let _ = ui_tx.send(UiMessage::MyProfile(MyProfile {
                        name: p.name,
                        last_name: p.last_name,
                        username: p.username,
                        phone: p.phone,
                        bio: p.bio,
                    }));
                }
                Err(e) => {
                    let _ = ui_tx.error(format!("Could not load profile: {e}"));
                }
            }
        }
        Request::GetSessions => match tg.sessions().await {
            Ok(list) => {
                let sessions: Vec<SessionInfo> = list
                    .into_iter()
                    .map(|s| SessionInfo {
                        device: s.device,
                        platform: s.platform,
                        country: s.country,
                        current: s.current,
                        hash: s.hash,
                    })
                    .collect();
                let _ = ui_tx.send(UiMessage::Sessions(sessions));
            }
            Err(e) => {
                let _ = ui_tx.error(format!("Could not list sessions: {e}"));
            }
        },
        Request::RevokeSession { hash } => {
            if let Err(e) = tg.revoke_session(hash).await {
                let _ = ui_tx.error(format!("Could not revoke session: {e}"));
            } else {
                let _ = ui_tx.send(UiMessage::SessionRevoked { hash });
            }
        }
        Request::ClearCache => {
            downloads.clear().await;
            let _ = ui_tx.send(UiMessage::CacheCleared {
                bytes: cache_bytes_on_disk(&downloads.cache),
            });
        }
        // Logout is intercepted by `serve` so it can stop tasks and the runner.
        Request::LogOut => {}
        Request::Search {
            id,
            query,
            request_id,
        } => {
            if query.is_empty() {
                // Nothing typed: clear the results instead of listing "all".
                let _ = ui_tx.send(UiMessage::SearchResults {
                    id,
                    query: String::new(),
                    request_id,
                    hits: Vec::new(),
                });
                return;
            }
            let from = if let Some(chat_id) = id {
                peers
                    .get(&chat_id)
                    .map(|(title, peer_ref)| (chat_id, title.clone(), Some(*peer_ref)))
            } else {
                None
            };
            let hits: Vec<SearchHit> = match from {
                // In-chat search.
                Some((chat_id, title, Some(peer_ref))) => {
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
                            let _ = ui_tx.error_scoped(
                                format!("Search failed: {e}"),
                                Some(chat_id),
                                Some(request_id),
                            );
                            return;
                        }
                    }
                }
                // Global search.
                _ => match tg.search_global(&query, SEARCH_LIMIT).await {
                    Ok(hits) => hits
                        .into_iter()
                        .map(|g| {
                            let chat_title = peers
                                .get(&g.peer_id)
                                .map(|(t, _)| t.clone())
                                .unwrap_or_else(|| "Chat".to_string());
                            SearchHit {
                                chat_id: g.peer_id,
                                chat_title,
                                row: msg_row_from_info(g.msg, g.peer_id, downloads, peers),
                            }
                        })
                        .collect(),
                    Err(e) => {
                        let _ = ui_tx.error_scoped(
                            format!("Search failed: {e}"),
                            id,
                            Some(request_id),
                        );
                        return;
                    }
                },
            };
            spawn_custom_emoji_downloads(
                tg,
                ui_tx,
                downloads,
                hits.iter().flat_map(|hit| {
                    hit.row.custom_emoji.iter().map(|entity| entity.document_id)
                }),
            );
            let _ = ui_tx.send(UiMessage::SearchResults {
                id,
                query,
                request_id,
                hits,
            });
        }
        Request::EditMessage { id, msg_id, text } => match peers.get(&id) {
            Some((_, peer_ref)) => {
                if let Err(e) = tg.edit_message(peer_ref, msg_id, &text).await {
                    let _ = ui_tx.error_scoped(format!("Edit failed: {e}"), Some(id), None);
                }
            }
            None => {
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(id), None);
            }
        },
        Request::DeleteMessage { id, msg_id } => match peers.get(&id) {
            Some((_, peer_ref)) => {
                if let Err(e) = tg.delete_message(peer_ref, msg_id).await {
                    let _ = ui_tx.error_scoped(format!("Delete failed: {e}"), Some(id), None);
                }
            }
            None => {
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(id), None);
            }
        },
        Request::PinMessage { id, msg_id, pin } => match peers.get(&id) {
            Some((_, peer_ref)) => {
                let res = if pin {
                    tg.pin_message(peer_ref, msg_id).await
                } else {
                    tg.unpin_message(peer_ref, msg_id).await
                };
                match res {
                    Ok(()) => {
                        let _ = ui_tx.send(UiMessage::PinnedMessage {
                            chat_id: id,
                            msg_id: pin.then_some(msg_id),
                        });
                    }
                    Err(e) => {
                        let _ = ui_tx.error_scoped(format!("Pin failed: {e}"), Some(id), None);
                    }
                }
            }
            None => {
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(id), None);
            }
        },
        Request::CreateChannel {
            title,
            about,
            megagroup,
            members,
        } => {
            // Groups with picked members go through messages.createChat
            // (initial invites); everything else — and any failed invite —
            // creates a channel/supergroup via channels.createChannel.
            let result: anyhow::Result<i64> = if megagroup {
                let refs: Vec<PeerRef> = members
                    .iter()
                    .filter_map(|m| peers.get(m).map(|(_, p)| *p))
                    .collect();
                if refs.is_empty() {
                    tg.create_channel(&title, &about, true)
                        .await
                        .map_err(anyhow::Error::new)
                } else {
                    match tg.create_group(&title, &refs).await {
                        Ok(id) => Ok(id),
                        Err(_) => tg
                            .create_channel(&title, &about, true)
                            .await
                            .map_err(anyhow::Error::new),
                    }
                }
            } else {
                tg.create_channel(&title, &about, false)
                    .await
                    .map_err(anyhow::Error::new)
            };
            match result {
                Ok(id) => {
                    // Opening sends OpenChat immediately, so never announce the
                    // creation until the refreshed peer cache can resolve it.
                    match refresh_dialogs(tg, ui_tx, peers, &downloads.cache).await {
                        Ok(()) if peers.contains_key(&id) => {
                            let _ = ui_tx.send(UiMessage::ChatCreated { id });
                        }
                        Ok(()) => {
                            let _ = ui_tx.error("Chat was created, but is not available yet");
                        }
                        Err(error) => {
                            let _ = ui_tx.error(format!("Chat was created, but could not be loaded: {error}"));
                        }
                    }
                }
                Err(e) => {
                    let _ = ui_tx.error(format!("Could not create chat: {e}"));
                }
            }
        }
        Request::LeaveChat { id } | Request::DeleteChat { id } => {
            let result = match peers.get(&id) {
                Some((_, peer_ref)) => tg
                    .leave_chat(peer_ref)
                    .await
                    .map_err(anyhow::Error::new),
                None => Err(anyhow::anyhow!("unknown chat")),
            };
            match result {
                Ok(()) => {
                    peers.remove(&id);
                    // Keep the list in sync (subtitle/date of the gone chat).
                    let _ = refresh_dialogs(tg, ui_tx, peers, &downloads.cache).await;
                    let _ = ui_tx.send(UiMessage::ChatGone { id });
                }
                Err(e) => {
                    let _ = ui_tx.error_scoped(
                        format!("Could not remove the chat: {e}"),
                        Some(id),
                        None,
                    );
                }
            }
        }
        Request::EditChatTitle { id, title } => match peers.get(&id) {
            Some((_, peer_ref)) => match tg.edit_chat_title(peer_ref, &title).await {
                Ok(()) => {
                    // Refreshed list carries the new title.
                    let _ = refresh_dialogs(tg, ui_tx, peers, &downloads.cache).await;
                }
                Err(e) => {
                    let _ = ui_tx.error_scoped(format!("Rename failed: {e}"), Some(id), None);
                }
            },
            None => {
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(id), None);
            }
        },
        Request::GetChatInfo { id } => match peers.get(&id) {
            Some((_, peer_ref)) => match tg.get_chat_detail(peer_ref).await {
                Ok(detail) => {
                    let _ = ui_tx.send(UiMessage::ChatInfo(chat_detail_to_bridge(detail)));
                }
                Err(e) => {
                    let _ = ui_tx.error_scoped(format!("Could not load info: {e}"), Some(id), None);
                }
            },
            None => {
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(id), None);
            }
        },
        Request::SetMuted { id, muted } => {
            if let Some((_, peer_ref)) = peers.get(&id) {
                if let Err(e) = tg.set_muted(peer_ref, muted).await {
                    let _ = ui_tx.error_scoped(
                        format!("Could not update mute: {e}"),
                        Some(id),
                        None,
                    );
                }
            }
        }
        Request::SetBlocked { id, blocked } => {
            if let Some((_, peer_ref)) = peers.get(&id) {
                let res = if blocked {
                    tg.block_user(peer_ref).await
                } else {
                    tg.unblock_user(peer_ref).await
                };
                if let Err(e) = res {
                    let _ = ui_tx.error_scoped(
                        format!("Could not update block status: {e}"),
                        Some(id),
                        None,
                    );
                }
            }
        }
        Request::GetPrivacy { key } => {
            match tg.get_privacy(key).await {
                Ok(preset) => {
                    let _ = ui_tx.send(UiMessage::Privacy { key, preset });
                }
                Err(e) => {
                    let _ = ui_tx.error(format!("Could not read privacy setting: {e}"));
                }
            }
        }
        Request::SetPrivacy { key, preset } => {
            if let Err(e) = tg.set_privacy(key, preset).await {
                let _ = ui_tx.error(format!("Could not update privacy setting: {e}"));
            }
        }
        Request::GetParticipants { id } => match peers.get(&id) {
            Some((_, peer_ref)) => match tg.get_participants(peer_ref, 200).await {
                Ok(rows) => {
                    // The UI hides admin actions on yourself; resolve the
                    // self id once per session (best effort — without it the
                    // menu simply stays available on every row).
                    if self_id.is_none() {
                        *self_id = tg.self_user_id().await.ok();
                        if let Some(sid) = *self_id {
                            let _ = ui_tx.send(UiMessage::MemberSelfId { id: sid });
                        }
                    }
                    let _ = ui_tx.send(UiMessage::Participants {
                        chat_id: id,
                        rows: rows.into_iter().map(participant_to_bridge).collect(),
                    });
                }
                Err(e) => {
                    let _ = ui_tx.error_scoped(
                        format!("Could not load members: {e}"),
                        Some(id),
                        None,
                    );
                }
            },
            None => {
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(id), None);
            }
        },
        Request::KickParticipant { id, user_id } => match peers.get(&id) {
            Some((_, peer_ref)) => match tg.kick_participant(peer_ref, user_id).await {
                Ok(()) => {
                    let _ = ui_tx.send(UiMessage::ParticipantKicked {
                        chat_id: id,
                        user_id,
                    });
                }
                Err(e) => {
                    let _ = ui_tx.error_scoped(format!("Kick failed: {e}"), Some(id), None);
                }
            },
            None => {
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(id), None);
            }
        },
        Request::AdminPromote { id, user_id } | Request::AdminDemote { id, user_id } => {
            let promote = matches!(req, Request::AdminPromote { .. });
            let result = match peers.get(&id) {
                Some((_, peer_ref)) => {
                    if promote {
                        tg.promote_admin(peer_ref, user_id)
                            .await
                            .map_err(anyhow::Error::new)
                    } else {
                        tg.demote_admin(peer_ref, user_id)
                            .await
                            .map_err(anyhow::Error::new)
                    }
                }
                None => Err(anyhow::anyhow!("unknown chat")),
            };
            match result {
                Ok(()) => {
                    let _ = ui_tx.send(UiMessage::MemberUpdated {
                        chat_id: id,
                        user_id,
                    });
                }
                Err(e) => {
                    let _ = ui_tx.error_scoped(
                        if promote {
                            format!("Promote failed: {e}")
                        } else {
                            format!("Demote failed: {e}")
                        },
                        Some(id),
                        None,
                    );
                }
            }
        }
        Request::AdminBan {
            id,
            user_id,
            kick_only,
        } => match peers.get(&id) {
            Some((_, peer_ref)) => match tg.ban_member(peer_ref, user_id, kick_only).await {
                Ok(()) => {
                    let _ = ui_tx.send(UiMessage::MemberUpdated {
                        chat_id: id,
                        user_id,
                    });
                }
                Err(e) => {
                    let _ = ui_tx.error(if kick_only {
                        format!("Remove failed: {e}")
                    } else {
                        format!("Ban failed: {e}")
                    });
                }
            },
            None => {
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(id), None);
            }
        },
        Request::GetTopics { id } => match peers.get(&id) {
            Some((_, peer_ref)) => {
                let forum = tg.is_forum(peer_ref).await.unwrap_or(false);
                let topics = if forum {
                    tg.get_topics(peer_ref).await.unwrap_or_default()
                } else {
                    Vec::new()
                };
                let _ = ui_tx.send(UiMessage::Topics {
                    id,
                    is_forum: forum,
                    topics: topics.into_iter().map(topic_to_bridge).collect(),
                });
            }
            None => {
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(id), None);
            }
        },
        Request::GetTopicMessages { id, topic_root } => match peers.get(&id) {
            Some((_, peer_ref)) => {
                let msgs = tg
                    .get_topic_messages(peer_ref, topic_root, MESSAGE_LIMIT)
                    .await;
                match msgs {
                    Ok(msgs) => {
                        let rows: Vec<MsgRow> = msgs
                            .iter()
                            .map(|m| msg_row_from_info(m.clone(), id, downloads, peers))
                            .collect();
                        spawn_custom_emoji_downloads(
                            tg,
                            ui_tx,
                            downloads,
                            rows.iter().flat_map(|message| {
                                message.custom_emoji.iter().map(|entity| entity.document_id)
                            }),
                        );
                        let _ = ui_tx.send(UiMessage::TopicMessages {
                            id,
                            root: topic_root,
                            rows,
                        });
                    }
                    Err(e) => {
                        let _ = ui_tx.error_scoped(
                            format!("Could not load topic: {e}"),
                            Some(id),
                            None,
                        );
                    }
                }
            }
            None => {
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(id), None);
            }
        },
        Request::CreateTopic { id, title } => match peers.get(&id) {
            Some((_, peer_ref)) => match tg.create_topic(peer_ref, &title).await {
                Ok(parsed) => {
                    // The refreshed list is the server truth; the parsed
                    // service message (when present) selects the new chip.
                    let topics = tg
                        .get_topics(peer_ref)
                        .await
                        .unwrap_or_default()
                        .into_iter()
                        .map(topic_to_bridge)
                        .collect();
                    let _ = ui_tx.send(UiMessage::Topics {
                        id,
                        is_forum: true,
                        topics,
                    });
                    if let Some(t) = parsed {
                        let _ = ui_tx.send(UiMessage::TopicCreated {
                            chat_id: id,
                            topic: topic_to_bridge(t),
                        });
                    }
                }
                Err(e) => {
                    let _ = ui_tx.error_scoped(
                        format!("Could not create topic: {e}"),
                        Some(id),
                        None,
                    );
                }
            },
            None => {
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(id), None);
            }
        },
        Request::SendTopicMessage {
            id,
            text,
            topic_root,
            random_id,
        } => match peers.get(&id) {
            Some((_, peer_ref)) => {
                match send_text(
                    tg,
                    *peer_ref,
                    &text,
                    None,
                    Some(topic_root),
                    None,
                    random_id,
                )
                .await
                {
                    Ok(msg_id) => {
                        let date = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_secs() as i32;
                        echo_sent(
                            ui_tx,
                            id,
                            msg_id,
                            text,
                            date,
                            Some(topic_root),
                            Some(topic_root),
                            Some(random_id),
                            None,
                        );
                    }
                    Err(e) => {
                        let _ = ui_tx.error_scoped(format!("Send failed: {e}"), Some(id), None);
                    }
                }
            }
            None => {
                let _ = ui_tx.error_scoped("Unknown chat".to_string(), Some(id), None);
            }
        },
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
    ui_tx: AccountUiSender,
    downloads: Arc<Downloads>,
    chat_id: i64,
    peer_ref: PeerRef,
) {
    let tasks = downloads.clone();
    tasks.spawn(async move {
        let _permit = downloads
            .sem
            .clone()
            .acquire_owned()
            .await
            .expect("download semaphore");
        let dir = downloads.cache.join("avatars");
        let path = match tg.download_avatar(&peer_ref, &dir).await {
            Ok(p) => p.map(|p| p.to_string_lossy().into_owned()),
            Err(_) => None,
        };
        let _ = ui_tx.send(UiMessage::AvatarReady { chat_id, path });
    });
}

/// Spawns a background download of a message's photo thumbnail (cached), and
/// records the on-disk path so periodic refreshes keep showing it.
fn spawn_photo(
    tg: Arc<Telegram>,
    ui_tx: AccountUiSender,
    downloads: Arc<Downloads>,
    chat_id: i64,
    peer_ref: PeerRef,
    msg_id: i32,
) {
    if downloads
        .photos
        .lock()
        .unwrap()
        .contains_key(&(chat_id, msg_id))
    {
        return;
    }
    let tasks = downloads.clone();
    tasks.spawn(async move {
        let _permit = downloads
            .sem
            .clone()
            .acquire_owned()
            .await
            .expect("download semaphore");
        let dir = downloads.cache.join("media").join(chat_id.to_string());
        let path = match tg.download_photo(&peer_ref, msg_id, &dir).await {
            Ok(Some(p)) => {
                let p = p.to_string_lossy().into_owned();
                downloads.insert(chat_id, msg_id, p.clone());
                Some(p)
            }
            _ => None,
        };
        let _ = ui_tx.send(UiMessage::PhotoReady {
            chat_id,
            msg_id,
            path,
        });
    });
}

fn is_clipboard_temp_at(cache: &Path, path: &Path) -> bool {
    path.parent() == Some(cache.join("paste").as_path())
        && path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("paste-"))
}

fn cleanup_clipboard_temp(cache: &Path, path: &Path) {
    if is_clipboard_temp_at(cache, path) {
        if let Err(error) = std::fs::remove_file(path) {
            if error.kind() != std::io::ErrorKind::NotFound {
                eprintln!("could not remove clipboard upload {}: {error}", path.display());
            }
        }
    }
}

/// Spawns a background media upload + send, reporting progress to the UI
/// through the shared semaphore (uploads count as transfers like downloads).
#[allow(clippy::too_many_arguments)]
fn spawn_upload(
    tg: Arc<Telegram>,
    ui_tx: AccountUiSender,
    downloads: Arc<Downloads>,
    chat_id: i64,
    peer_ref: PeerRef,
    path: PathBuf,
    caption: String,
    reply_to: Option<i32>,
    token: u64,
) {
    let tasks = downloads.clone();
    tasks.spawn(async move {
        let _permit = downloads
            .sem
            .clone()
            .acquire_owned()
            .await
            .expect("download semaphore");
        let progress_ui = ui_tx.clone();
        let result = tg
            .send_media(&peer_ref, &path, &caption, reply_to, move |sent, total| {
                let progress = if total > 0 {
                    sent as f32 / total as f32
                } else {
                    1.0
                };
                let _ = progress_ui.send(UiMessage::UploadProgress {
                    chat_id,
                    token,
                    progress: progress.clamp(0.0, 1.0),
                });
            })
            .await;
        cleanup_clipboard_temp(&downloads.cache, &path);
        match result {
            Ok(msg_id) => {
                let date = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs() as i32;
                echo_sent(
                    &ui_tx,
                    chat_id,
                    msg_id,
                    caption,
                    date,
                    reply_to,
                    reply_to,
                    None,
                    Some(token),
                );
                let _ = ui_tx.send(UiMessage::UploadDone { chat_id, token });
            }
            Err(e) => {
                let _ = ui_tx.send(UiMessage::UploadFailed { chat_id, token });
                let _ = ui_tx.error_scoped(format!("Send failed: {e}"), Some(chat_id), None);
            }
        }
    });
}

/// Spawns a background document download (cached), reporting the on-disk path.
fn spawn_doc_download(
    tg: Arc<Telegram>,
    ui_tx: AccountUiSender,
    downloads: Arc<Downloads>,
    chat_id: i64,
    peer_ref: PeerRef,
    msg_id: i32,
) {
    if downloads
        .docs
        .lock()
        .unwrap()
        .contains_key(&(chat_id, msg_id))
    {
        return;
    }
    // User-initiated (a click on the voice/file card): use the fast budget
    // so it never queues behind the startup media backlog.
    let tasks = downloads.clone();
    tasks.spawn(async move {
        let _permit = downloads
            .thumb_sem
            .clone()
            .acquire_owned()
            .await
            .expect("download semaphore");
        let dir = downloads.cache.join("media").join(chat_id.to_string());
        let path = match tg.download_document(&peer_ref, msg_id, &dir).await {
            Ok(Some(p)) => {
                let p = p.to_string_lossy().into_owned();
                downloads.insert_doc(chat_id, msg_id, p.clone());
                Some(p)
            }
            Ok(None) => {
                eprintln!("doc download {chat_id}/{msg_id}: nothing to download");
                None
            }
            Err(e) => {
                eprintln!("doc download {chat_id}/{msg_id} failed: {e:#}");
                None
            }
        };
        let _ = ui_tx.send(UiMessage::DocReady {
            chat_id,
            msg_id,
            path,
        });
    });
}

/// Spawns a background sticker download for a message (cached), reporting the
/// on-disk path through [`UiMessage::StickerPathReady`].
fn spawn_sticker_download(
    tg: Arc<Telegram>,
    ui_tx: AccountUiSender,
    downloads: Arc<Downloads>,
    chat_id: i64,
    peer_ref: PeerRef,
    msg_id: i32,
) {
    if downloads
        .stickers
        .lock()
        .unwrap()
        .contains_key(&(chat_id, msg_id))
    {
        return;
    }
    let tasks = downloads.clone();
    tasks.spawn(async move {
        let _permit = downloads
            .sem
            .clone()
            .acquire_owned()
            .await
            .expect("download semaphore");
        let dir = downloads.cache.join("stickers").join(chat_id.to_string());
        let path = match tg.download_sticker(&peer_ref, msg_id, &dir).await {
            Ok(Some(p)) => {
                let p = p.to_string_lossy().into_owned();
                downloads.insert_sticker(chat_id, msg_id, p.clone());
                Some(p)
            }
            _ => None,
        };
        let _ = ui_tx.send(UiMessage::StickerPathReady {
            chat_id,
            msg_id,
            path,
        });
    });
}

/// Returns a non-empty, bounded custom emoji already present in this account's
/// cache. The document id is the only filename component accepted here.
fn cached_custom_emoji(dir: &Path, document_id: i64) -> Option<PathBuf> {
    ["tgs", "webm", "webp"].into_iter().find_map(|extension| {
        let path = dir.join(format!("{document_id}.{extension}"));
        std::fs::symlink_metadata(&path)
            .ok()
            .filter(|metadata| {
                metadata.is_file()
                    && metadata.len() > 0
                    && metadata.len() <= tg::custom_emoji::CUSTOM_EMOJI_MAX_BYTES
            })
            .map(|_| path)
    })
}

/// Resolves and downloads custom emoji off the UI thread. Document ids are
/// deduplicated while queued; failed ids become eligible for a later request.
fn spawn_custom_emoji_downloads(
    tg: &Arc<Telegram>,
    ui_tx: &AccountUiSender,
    downloads: &Arc<Downloads>,
    document_ids: impl IntoIterator<Item = i64>,
) {
    let mut requested = Vec::new();
    {
        let mut cache = downloads.custom_emoji.lock().unwrap();
        for document_id in document_ids {
            if cache.contains_key(&document_id) {
                continue;
            }
            cache.insert(document_id, None);
            requested.push(document_id);
        }
    }
    if requested.is_empty() {
        return;
    }

    let task = downloads.clone();
    let runner = downloads.clone();
    let tg = tg.clone();
    let ui_tx = ui_tx.clone();
    task.spawn(async move {
        let dir = runner.cache.join("custom-emoji");
        let mut unresolved = Vec::new();
        for &document_id in &requested {
            if let Some(path) = cached_custom_emoji(&dir, document_id) {
                runner
                    .custom_emoji
                    .lock()
                    .unwrap()
                    .insert(document_id, Some(path.clone()));
                let _ = ui_tx.send(UiMessage::CustomEmojiReady { document_id, path });
            } else {
                unresolved.push(document_id);
            }
        }

        if !unresolved.is_empty() {
            let _permit = runner
                .sem
                .clone()
                .acquire_owned()
                .await
                .expect("download semaphore");
            if let Ok(documents) = tg.custom_emoji_documents(&unresolved).await {
                for document in documents {
                    let document_id = document.document_id();
                    if let Ok(path) = tg.download_custom_emoji(&document, &dir).await {
                        runner
                            .custom_emoji
                            .lock()
                            .unwrap()
                            .insert(document_id, Some(path.clone()));
                        let _ = ui_tx.send(UiMessage::CustomEmojiReady { document_id, path });
                    }
                }
            }
        }

        let mut cache = runner.custom_emoji.lock().unwrap();
        for document_id in requested {
            if cache.get(&document_id).is_some_and(|path| path.is_none()) {
                cache.remove(&document_id);
            }
        }
    });
}

/// Spawns a background picker-thumbnail download by document reference
/// (cached), reporting the on-disk path via [`UiMessage::StickerThumbReady`].
fn spawn_thumb_download(
    tg: Arc<Telegram>,
    ui_tx: AccountUiSender,
    downloads: Arc<Downloads>,
    doc_id: i64,
) {
    if downloads.thumbs.lock().unwrap().contains_key(&doc_id) {
        return;
    }
    let (access_hash, file_reference) = match downloads.sticker_refs.lock().unwrap().get(&doc_id) {
        Some((h, r)) => (*h, r.clone()),
        None => {
            eprintln!("sticker thumb {doc_id}: no stored reference");
            return;
        }
    };
    let tasks = downloads.clone();
    tasks.spawn(async move {
        let _permit = downloads
            .thumb_sem
            .clone()
            .acquire_owned()
            .await
            .expect("download semaphore");
        let dir = downloads.cache.join("stickers").join("thumbs");
        let path = match tg
            .download_sticker_doc(doc_id, access_hash, file_reference, &dir)
            .await
        {
            Ok(Some(p)) => {
                let p = p.to_string_lossy().into_owned();
                downloads.thumbs.lock().unwrap().insert(doc_id, p.clone());
                Some(p)
            }
            Ok(None) => {
                eprintln!("sticker thumb {doc_id}: no decodable payload");
                None
            }
            Err(e) => {
                eprintln!("sticker thumb {doc_id}: download failed: {e:#}");
                None
            }
        };
        let _ = ui_tx.send(UiMessage::StickerThumbReady { doc_id, path });
    });
}

/// Sends a desktop notification for a new message unless it is visible in the
/// active account. Inactive accounts notify regardless of their last open chat.
/// Best-effort: any notify-rust error is silently ignored.
pub fn notify_new_message(
    account: AccountId,
    chat_id: i64,
    title: &str,
    preview: &str,
    view: Arc<NotificationView>,
) {
    notify_new_message_inner(account, chat_id, title, preview, view, None);
}

fn notify_new_message_guarded(
    account: AccountId,
    chat_id: i64,
    title: &str,
    preview: &str,
    view: Arc<NotificationView>,
    active: Arc<std::sync::atomic::AtomicBool>,
) {
    notify_new_message_inner(account, chat_id, title, preview, view, Some(active));
}

fn notify_new_message_inner(
    account: AccountId,
    chat_id: i64,
    title: &str,
    preview: &str,
    view: Arc<NotificationView>,
    active: Option<Arc<std::sync::atomic::AtomicBool>>,
) {
    if view.visible(account, chat_id)
        || active.as_ref().is_some_and(|active| {
            !active.load(std::sync::atomic::Ordering::SeqCst)
        })
    {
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
    let title = format!("{}: {}", view.label(account), title);
    let preview = preview.to_owned();
    std::thread::spawn(move || {
        if active.is_some_and(|active| {
            !active.load(std::sync::atomic::Ordering::SeqCst)
        }) {
            return;
        }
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
    fn sent_message_id_uses_the_request_random_id() {
        let updates = tl::enums::Updates::Updates(tl::types::Updates {
            updates: vec![
                tl::enums::Update::MessageId(tl::types::UpdateMessageId {
                    random_id: 8,
                    id: 99,
                }),
                tl::enums::Update::MessageId(tl::types::UpdateMessageId {
                    random_id: 7,
                    id: 42,
                }),
            ],
            users: vec![],
            chats: vec![],
            date: 0,
            seq: 0,
        });
        assert_eq!(sent_message_id(updates, 7), Some(42));
    }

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
            let account = AccountId::parse("1").unwrap();
            let view = Arc::new(NotificationView::default());
            view.set_active(Some(account));
            view.set_open_chat(Some(1));
            // A notification for a chat that is NOT the open one is the real trigger.
            notify_new_message(account, 2, "Sender", "New message", view);
        });

        // Still alive => we did not panic inside the runtime. Restore the env.
        if let Some(v) = saved {
            std::env::set_var("DBUS_SESSION_BUS_ADDRESS", v);
        }
    }

    #[test]
    fn notification_view_tracks_labels_and_account_visibility() {
        let first = AccountId::parse("1").unwrap();
        let second = AccountId::parse("2").unwrap();
        let view = NotificationView::default();
        assert_eq!(view.label(first), "Account 1");
        view.set_label(first, "");
        assert_eq!(view.label(first), "Account 1");
        view.set_label(first, "Work");
        assert_eq!(view.label(first), "Work");

        view.set_open_chat(Some(42));
        view.set_active(Some(second));
        assert!(!view.visible(first, 42), "inactive accounts still notify");
        view.set_active(Some(first));
        assert!(view.visible(first, 42));
        assert!(!view.visible(first, 43), "other active chats notify");
    }

    #[test]
    fn clipboard_cleanup_only_matches_generated_paste_files() {
        let cache = Path::new("/account/cache");
        assert!(is_clipboard_temp_at(
            cache,
            Path::new("/account/cache/paste/paste-1-2-3.png")
        ));
        assert!(!is_clipboard_temp_at(cache, Path::new("/home/user/picture.png")));
        assert!(!is_clipboard_temp_at(
            cache,
            Path::new("/account/cache/paste/user-picked.png")
        ));
        assert!(!is_clipboard_temp_at(
            cache,
            Path::new("/account/cache/paste/nested/paste-1.png")
        ));
    }

    #[test]
    fn clipboard_cleanup_does_not_cross_accounts() {
        let root = std::env::temp_dir().join(format!(
            "telegram-rs-clipboard-test-{}",
            std::process::id()
        ));
        let first = root.join("1");
        let second = root.join("2");
        let first_file = first.join("paste/paste-1.png");
        let second_file = second.join("paste/paste-1.png");
        std::fs::create_dir_all(first_file.parent().unwrap()).unwrap();
        std::fs::create_dir_all(second_file.parent().unwrap()).unwrap();
        std::fs::write(&first_file, b"").unwrap();
        std::fs::write(&second_file, b"").unwrap();

        cleanup_clipboard_temp(&first, &first_file);
        assert!(!first_file.exists());
        assert!(second_file.exists());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn demo_voice_wav_is_a_decodable_wave_file() {
        let dir = std::env::temp_dir().join("telegram-rs-wav-test");
        let _ = std::fs::create_dir_all(&dir);
        let p = demo_voice_wav(&dir);
        // The file exists, has a plausible RIFF header, and rodio can decode it.
        let bytes = std::fs::read(&p).expect("wav written");
        assert_eq!(&bytes[0..4], b"RIFF");
        assert_eq!(&bytes[8..12], b"WAVE");
        let file = std::fs::File::open(&p).unwrap();
        assert!(
            rodio::Decoder::new(std::io::BufReader::new(file)).is_ok(),
            "rodio must decode the generated demo voice note"
        );
    }

    #[test]
    fn history_signature_detects_same_length_and_non_text_changes() {
        let message = tg::model::MessageInfo {
            id: 7,
            text: "first".into(),
            code: vec![],
            custom_emoji: vec![],
            date: 1,
            out: false,
            media: None,
            reactions: vec![],
            reply_to: None,
            reply_to_top: None,
            forwarded: None,
            sender_name: None,
            sender_id: None,
            pinned: false,
        };
        let mut edited = message.clone();
        edited.text = "other".into();
        assert_ne!(
            messages_signature(&[message.clone()]),
            messages_signature(&[edited])
        );

        let mut reacted = message.clone();
        reacted.reactions.push(tg::model::ReactionInfo {
            emoji: "👍".into(),
            count: 1,
            mine: false,
        });
        assert_ne!(
            messages_signature(&[message.clone()]),
            messages_signature(&[reacted])
        );

        let mut media = message.clone();
        media.media = Some(tg::model::MediaKind::Photo {
            width: 640,
            height: 480,
        });
        assert_ne!(
            messages_signature(&[message]),
            messages_signature(&[media])
        );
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
    fn ensure_demo_stickers_generates_two_packs_of_pngs() {
        let cache = std::env::temp_dir().join(format!(
            "telegram-rs-stickers-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&cache);
        let sets = ensure_demo_stickers(&cache);
        assert_eq!(sets.len(), 2);
        for set in &sets {
            assert!(!set.title.is_empty());
            assert_eq!(set.docs.len(), 10);
            for d in &set.docs {
                let bytes = std::fs::read(&d.path).expect("sticker png written");
                assert!(bytes.starts_with(&[0x89, b'P', b'N', b'G']), "png magic");
                assert!(!d.alt.is_empty());
                assert_ne!(d.doc_id, 0);
            }
        }
        let _ = std::fs::remove_dir_all(&cache);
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
