use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::{FileTypeExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, SyncSender};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context};
use fs2::FileExt;
use grammers_client::sender::UpdatesConfiguration;
use grammers_client::update::Update;
use grammers_session::types::PeerId;
use tg::client::Telegram;
use tokio::io::AsyncReadExt;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{interval, sleep, timeout, MissedTickBehavior};

use crate::protocol::{read_frame, write_frame, Frame};

const SOCKET_FILE: &str = "notify.sock";
const DAEMON_LOCK_FILE: &str = "daemon.lock";
const ACCOUNT_LOCK_FILE: &str = "network.lock";
const SAVE_EVERY: Duration = Duration::from_secs(30);
const NETWORK_TIMEOUT: Duration = Duration::from_secs(20);
const IPC_TIMEOUT: Duration = Duration::from_secs(5);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(45);
const NOTIFY_QUEUE: usize = 64;
const MUTE_REFRESH_EVERY: Duration = Duration::from_secs(5 * 60);
const RETRY_MIN: Duration = Duration::from_secs(1);
const RETRY_MAX: Duration = Duration::from_secs(30);

pub fn data_dir() -> io::Result<PathBuf> {
    if let Some(path) = std::env::var_os("TG_DATA_DIR") {
        return Ok(PathBuf::from(path));
    }
    if let Some(path) = std::env::var_os("XDG_DATA_HOME") {
        return Ok(PathBuf::from(path).join("telegram-rs"));
    }
    std::env::var_os("HOME")
        .map(|home| PathBuf::from(home).join(".local/share/telegram-rs"))
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "HOME is not set"))
}

pub fn socket_path() -> io::Result<PathBuf> {
    Ok(runtime_dir()?.join(SOCKET_FILE))
}

fn runtime_dir() -> io::Result<PathBuf> {
    let base = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "XDG_RUNTIME_DIR is not set"))?;
    if !base.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "XDG_RUNTIME_DIR must be absolute",
        ));
    }
    Ok(base.join("telegram-rs"))
}

fn prepare_runtime_dir(path: &Path) -> io::Result<()> {
    if let Ok(meta) = fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("{} is not a real directory", path.display()),
            ));
        }
    }
    fs::create_dir_all(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

#[derive(Debug)]
struct FileLock(File);

impl FileLock {
    fn acquire(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .mode(0o600)
            .open(path)?;
        file.try_lock_exclusive()?;
        Ok(Self(file))
    }
}

impl Drop for FileLock {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.0);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Account {
    id: String,
    directory: PathBuf,
}

impl Account {
    fn session(&self) -> PathBuf {
        self.directory.join("session.bin")
    }

    fn notifications(&self) -> PathBuf {
        self.directory.join("notifications")
    }
}

fn discover_accounts_in(data_root: &Path) -> io::Result<Vec<Account>> {
    let root = data_root.join("accounts");
    let registry = match fs::read_to_string(root.join("registry")) {
        Ok(registry) => registry,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut seen = HashSet::new();
    let mut accounts = Vec::new();
    for line in registry.lines() {
        let id = line.trim();
        let Some(number) = id.parse::<u64>().ok().filter(|id| *id != 0) else {
            continue;
        };
        if !seen.insert(number) {
            continue;
        }
        let directory = root.join(id);
        if directory.is_dir() && directory.join("session.bin").is_file() {
            accounts.push(Account { id: id.to_owned(), directory });
        }
    }
    accounts.sort_by(|a, b| {
        a.id.parse::<u64>()
            .unwrap_or(0)
            .cmp(&b.id.parse::<u64>().unwrap_or(0))
    });
    Ok(accounts)
}

fn notifications_enabled(path: &Path) -> bool {
    fs::read_to_string(path)
        .map(|value| value.trim() != "off")
        .unwrap_or(true)
}

fn should_notify(outgoing: bool, muted: bool, enabled: bool) -> bool {
    !outgoing && !muted && enabled
}

fn bounded_text(text: &str, max_chars: usize) -> String {
    text.chars().take(max_chars).collect()
}

fn notification_title(chat: &str, identity: Option<&str>, account_id: &str) -> String {
    match identity.filter(|value| !value.trim().is_empty()) {
        Some(identity) => format!("{chat} — {identity}"),
        None => format!("{chat} — Account {account_id}"),
    }
}

struct NotificationJob {
    title: String,
    body: String,
}

fn notification_worker() -> io::Result<SyncSender<NotificationJob>> {
    let (tx, rx) = mpsc::sync_channel::<NotificationJob>(NOTIFY_QUEUE);
    std::thread::Builder::new()
        .name("desktop-notifications".into())
        .spawn(move || {
            while let Ok(job) = rx.recv() {
                let _ = notify_rust::Notification::new()
                    .summary(&job.title)
                    .body(&job.body)
                    .appname("telegram-rs")
                    .show();
            }
        })?;
    Ok(tx)
}

fn api_id(data_root: &Path) -> anyhow::Result<i32> {
    let file = fs::read_to_string(data_root.join(".env")).unwrap_or_default();
    let from_file = file.lines().find_map(|line| {
        let (key, value) = line.trim().split_once('=')?;
        (key.trim() == "API_ID").then(|| value.trim().to_owned())
    });
    let value = std::env::var("API_ID")
        .ok()
        .or(from_file)
        .or_else(|| option_env!("TG_API_ID").map(str::to_owned))
        .context("API_ID is missing — embed TG_API_ID or set API_ID")?;
    value.parse().context("API_ID must be a number")
}

async fn muted_chats(tg: &Telegram) -> anyhow::Result<HashSet<PeerId>> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs().min(i32::MAX as u64) as i32)
        .unwrap_or(0);
    let mut muted = HashSet::new();
    let mut dialogs = tg.client().iter_dialogs();
    while let Some(dialog) = timeout(NETWORK_TIMEOUT, dialogs.next())
        .await
        .context("timed out loading dialog notification settings")??
    {
        if let grammers_client::tl::enums::Dialog::Dialog(raw) = &dialog.raw {
            let grammers_client::tl::enums::PeerNotifySettings::Settings(settings) =
                &raw.notify_settings;
            if settings
                .mute_until
                .is_some_and(|until| until == i32::MAX || until > now)
            {
                muted.insert(dialog.peer_id());
            }
        }
    }
    Ok(muted)
}

async fn load_muted_chats(tg: &Telegram) -> anyhow::Result<HashSet<PeerId>> {
    timeout(NETWORK_TIMEOUT, muted_chats(tg))
        .await
        .context("timed out loading muted chats")?
}

fn is_mute_update(update: &Update) -> bool {
    matches!(
        update.raw(),
        grammers_client::tl::enums::Update::NotifySettings(_)
    )
}

async fn account_updates(
    tg: &mut Telegram,
    account: &Account,
    notifications: &SyncSender<NotificationJob>,
    mut stop: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let profile = timeout(NETWORK_TIMEOUT, tg.get_me())
        .await
        .ok()
        .and_then(Result::ok);
    let identity = profile.and_then(|profile| {
        profile
            .username
            .map(|name| format!("@{name}"))
            .or_else(|| (!profile.name.trim().is_empty()).then_some(profile.name))
    });

    let titles: HashMap<PeerId, String> = timeout(NETWORK_TIMEOUT, tg.get_dialogs())
        .await
        .context("timed out loading dialog titles")??
        .into_iter()
        .map(|dialog| (dialog.id, dialog.title))
        .collect();
    let mut muted = load_muted_chats(tg).await?;

    let updates_rx = tg.take_updates();
    let mut updates = timeout(
        NETWORK_TIMEOUT,
        tg.client().stream_updates(
            updates_rx,
            UpdatesConfiguration { catch_up: true },
        ),
    )
    .await
    .context("timed out initializing updates")?
    .map_err(|error| anyhow::anyhow!("initializing updates: {error}"))?;

    let mut save = interval(SAVE_EVERY);
    save.set_missed_tick_behavior(MissedTickBehavior::Delay);
    save.tick().await;
    let mut mute_refresh = interval(MUTE_REFRESH_EVERY);
    mute_refresh.set_missed_tick_behavior(MissedTickBehavior::Delay);
    mute_refresh.tick().await;
    let result = async {
        loop {
            tokio::select! {
                changed = stop.changed() => {
                    if changed.is_err() || *stop.borrow() {
                        break;
                    }
                }
                _ = save.tick() => {
                    updates.sync_update_state().await.map_err(|error| {
                        anyhow::anyhow!("synchronizing update state: {error}")
                    })?;
                    tg::session::save_secure(tg.session(), &account.session(), &account.id)
                        .with_context(|| format!("saving session for account {}", account.id))?;
                }
                _ = mute_refresh.tick() => {
                    muted = load_muted_chats(tg).await?;
                }
                update = updates.next() => {
                    let update = match update {
                        Ok(update) => update,
                        Err(error) => return Err(error).context("receiving account updates"),
                    };
                    if is_mute_update(&update) {
                        muted = load_muted_chats(tg).await?;
                    }
                    let Update::NewMessage(message) = update else {
                        continue;
                    };
                    let peer_id = message.peer_id();
                    if should_notify(
                        message.outgoing(),
                        muted.contains(&peer_id),
                        notifications_enabled(&account.notifications()),
                    ) {
                        let chat_title = titles.get(&peer_id).map(String::as_str)
                            .or_else(|| message.peer().and_then(|peer| peer.name()))
                            .unwrap_or("Message");
                        let title = bounded_text(
                            &notification_title(chat_title, identity.as_deref(), &account.id),
                            180,
                        );
                        let job = NotificationJob {
                            title,
                            body: bounded_text(message.text(), 300),
                        };
                        // A slow/absent notification service must never accumulate
                        // unbounded work or stall MTProto updates.
                        let _ = notifications.try_send(job);
                    }
                }
            }
        }
        Ok(())
    }
    .await;

    // Persist update state before the final session save even on an error, or
    // reconnect would repeat catch-up events. Never save if synchronization
    // failed, since that could commit a stale update position.
    let saved = match updates.sync_update_state().await {
        Ok(()) => tg::session::save_secure(tg.session(), &account.session(), &account.id)
            .with_context(|| format!("saving final session for account {}", account.id)),
        Err(error) => Err(anyhow::anyhow!("synchronizing final update state: {error}")),
    };
    result?;
    saved
}

async fn wait_for_retry(stop: &mut watch::Receiver<bool>, delay: Duration) -> bool {
    if *stop.borrow() {
        return false;
    }
    tokio::select! {
        _ = sleep(delay) => true,
        changed = stop.changed() => changed.is_ok() && !*stop.borrow(),
    }
}

fn next_retry(delay: Duration) -> Duration {
    (delay * 2).min(RETRY_MAX)
}

async fn run_account(
    account: Account,
    api_id: i32,
    notifications: SyncSender<NotificationJob>,
    mut stop: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    // The GUI and daemon use the same lock. It is held before touching session
    // bytes and retained across reconnect backoff until the runner has stopped.
    let _lock = match FileLock::acquire(&account.directory.join(ACCOUNT_LOCK_FILE)) {
        Ok(lock) => lock,
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
        Err(error) => return Err(error).context("locking account"),
    };
    let mut retry = RETRY_MIN;
    loop {
        if *stop.borrow() {
            return Ok(());
        }
        match run_account_once(&account, api_id, &notifications, stop.clone()).await {
            Ok(()) => return Ok(()),
            Err(error) => {
                eprintln!("account {} worker failed: {error:#}", account.id);
                if !wait_for_retry(&mut stop, retry).await {
                    return Ok(());
                }
                retry = next_retry(retry);
            }
        }
    }
}

async fn run_account_once(
    account: &Account,
    api_id: i32,
    notifications: &SyncSender<NotificationJob>,
    stop: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let Some(session) = tg::session::load_secure(&account.session(), &account.id)
        .with_context(|| format!("loading session for account {}", account.id))?
    else {
        return Ok(());
    };
    let session = Arc::new(session);
    let mut tg = timeout(NETWORK_TIMEOUT, Telegram::connect(session.clone(), api_id))
        .await
        .context("timed out connecting")??;

    let result = async {
        if !timeout(NETWORK_TIMEOUT, tg.is_authorized())
            .await
            .context("timed out checking authorization")??
        {
            return Ok(());
        }
        account_updates(&mut tg, account, notifications, stop).await
    }
    .await;

    tg.shutdown().await;
    result
}

struct Workers {
    tasks: JoinSet<()>,
    stop: watch::Sender<bool>,
}

impl Workers {
    fn idle() -> Self {
        let (stop, _) = watch::channel(false);
        Self {
            tasks: JoinSet::new(),
            stop,
        }
    }

    fn start(data_root: &Path, api_id: i32, notifications: &SyncSender<NotificationJob>) -> Self {
        let (stop, stop_rx) = watch::channel(false);
        let mut tasks = JoinSet::new();
        match discover_accounts_in(data_root) {
            Ok(accounts) => {
                for account in accounts {
                    let notifications = notifications.clone();
                    let stop = stop_rx.clone();
                    tasks.spawn(async move {
                        if let Err(error) = run_account(account, api_id, notifications, stop).await {
                            eprintln!("notify worker: {error:#}");
                        }
                    });
                }
            }
            Err(error) => eprintln!("account discovery failed: {error}"),
        }
        Self { tasks, stop }
    }

    async fn stop_all(mut self) {
        let _ = self.stop.send(true);
        let drain = async {
            while self.tasks.join_next().await.is_some() {}
        };
        if timeout(SHUTDOWN_TIMEOUT, drain).await.is_err() {
            eprintln!("timed out stopping account workers; aborting remaining tasks");
            self.tasks.abort_all();
            while self.tasks.join_next().await.is_some() {}
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HandoffState {
    Running,
    HandingOff,
    GuiHeld,
}

impl HandoffState {
    fn may_acquire(self) -> bool {
        self == Self::Running
    }
}

fn bind_socket(path: &Path, _daemon_lock: &FileLock) -> anyhow::Result<UnixListener> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if !meta.file_type().is_socket() {
                bail!("{} exists and is not a socket", path.display());
            }
            match std::os::unix::net::UnixStream::connect(path) {
                Ok(_) => bail!("another live daemon owns {}", path.display()),
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
                    ) =>
                {
                    fs::remove_file(path)?;
                }
                Err(error) => return Err(error).context("probing existing daemon socket"),
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let listener = UnixListener::bind(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(listener)
}

async fn wait_lease_closed(stream: &mut UnixStream) {
    let mut byte = [0u8; 1];
    // Any unexpected client write is also a protocol violation; resuming is
    // safer than keeping Telegram stopped indefinitely.
    let _ = stream.read(&mut byte).await;
}

pub async fn run() -> anyhow::Result<()> {
    let runtime = runtime_dir()?;
    prepare_runtime_dir(&runtime)?;
    let daemon_lock = FileLock::acquire(&runtime.join(DAEMON_LOCK_FILE))
        .context("another telegram-rs-notifyd instance is already running")?;
    let listener = bind_socket(&runtime.join(SOCKET_FILE), &daemon_lock)?;
    let data_root = data_dir()?;
    let api_id = api_id(&data_root)?;
    let notifications = notification_worker()?;
    let mut workers = Workers::start(&data_root, api_id, &notifications);
    let mut state = HandoffState::Running;
    let mut handoff: Option<JoinHandle<()>> = None;
    let mut pending_lease: Option<UnixStream> = None;
    let mut gui_lease: Option<UnixStream> = None;

    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (mut stream, _) = match accepted {
                    Ok(connection) => connection,
                    Err(error) => {
                        eprintln!("socket accept failed: {error}");
                        continue;
                    }
                };
                let frame = timeout(IPC_TIMEOUT, read_frame(&mut stream)).await;
                match frame {
                    Ok(Ok(Some(Frame::AcquireGui))) if state.may_acquire() => {
                        state = HandoffState::HandingOff;
                        pending_lease = Some(stream);
                        let old = std::mem::replace(&mut workers, Workers::idle());
                        handoff = Some(tokio::spawn(old.stop_all()));
                    }
                    Ok(Ok(Some(Frame::AcquireGui))) => {
                        let _ = timeout(IPC_TIMEOUT, write_frame(&mut stream, Frame::Busy)).await;
                    }
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => eprintln!("GUI IPC error: {error}"),
                    Err(_) => eprintln!("GUI IPC read timed out"),
                }
            }
            joined = async { handoff.as_mut().unwrap().await }, if handoff.is_some() => {
                if let Err(error) = joined {
                    eprintln!("worker shutdown task failed: {error}");
                }
                handoff = None;
                let mut stream = pending_lease.take().expect("handoff has a GUI stream");
                match timeout(IPC_TIMEOUT, write_frame(&mut stream, Frame::Ack)).await {
                    Ok(Ok(())) => {
                        gui_lease = Some(stream);
                        state = HandoffState::GuiHeld;
                    }
                    _ => {
                        state = HandoffState::Running;
                        workers = Workers::start(&data_root, api_id, &notifications);
                    }
                }
            }
            _ = wait_lease_closed(gui_lease.as_mut().unwrap()), if gui_lease.is_some() => {
                gui_lease = None;
                state = HandoffState::Running;
                workers = Workers::start(&data_root, api_id, &notifications);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notification_policy_filters_outgoing_muted_and_disabled() {
        assert!(should_notify(false, false, true));
        assert!(!should_notify(true, false, true));
        assert!(!should_notify(false, true, true));
        assert!(!should_notify(false, false, false));
        assert!(!should_notify(true, true, false));
    }

    #[test]
    fn notification_title_identifies_the_account_and_is_bounded() {
        assert_eq!(notification_title("Chat", Some("@alice"), "7"), "Chat — @alice");
        assert_eq!(notification_title("Chat", None, "7"), "Chat — Account 7");
        assert_eq!(bounded_text("abcdef", 3), "abc");
        assert_eq!(bounded_text("a🦀b", 2), "a🦀");
    }

    #[test]
    fn handoff_rejects_a_second_gui_until_the_lease_closes() {
        let mut state = HandoffState::Running;
        assert!(state.may_acquire());
        state = HandoffState::HandingOff;
        assert!(!state.may_acquire());
        state = HandoffState::GuiHeld;
        assert!(!state.may_acquire());
        state = HandoffState::Running;
        assert!(state.may_acquire());
    }

    #[test]
    fn account_lock_excludes_another_opener_and_releases_on_drop() {
        let dir = std::env::temp_dir().join(format!(
            "telegram-rs-notifyd-lock-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(ACCOUNT_LOCK_FILE);
        let first = FileLock::acquire(&path).unwrap();
        assert_eq!(
            FileLock::acquire(&path).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        drop(first);
        let second = FileLock::acquire(&path).unwrap();
        drop(second);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn discovery_only_returns_registered_accounts_with_sessions() {
        let root = std::env::temp_dir().join(format!(
            "telegram-rs-notifyd-discovery-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let accounts = root.join("accounts");
        fs::create_dir_all(accounts.join("2")).unwrap();
        fs::create_dir_all(accounts.join("10")).unwrap();
        fs::create_dir_all(accounts.join("not-an-account")).unwrap();
        fs::create_dir_all(accounts.join("3")).unwrap();
        fs::write(accounts.join("registry"), b"2\n10\n2\ninvalid\n").unwrap();
        fs::write(accounts.join("2/session.bin"), b"session").unwrap();
        fs::write(accounts.join("10/session.bin"), b"session").unwrap();
        fs::write(accounts.join("3/session.bin"), b"removed").unwrap();
        fs::write(accounts.join("not-an-account/session.bin"), b"session").unwrap();
        let found = discover_accounts_in(&root).unwrap();
        assert_eq!(
            found.into_iter().map(|account| account.id).collect::<Vec<_>>(),
            vec!["2".to_string(), "10".to_string()]
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn retry_backoff_is_bounded() {
        assert_eq!(next_retry(RETRY_MIN), Duration::from_secs(2));
        assert_eq!(next_retry(Duration::from_secs(16)), RETRY_MAX);
        assert_eq!(next_retry(RETRY_MAX), RETRY_MAX);
    }

    #[tokio::test]
    async fn retry_backoff_wakes_on_stop() {
        let (stop, mut stopped) = watch::channel(false);
        let waiting = tokio::spawn(async move {
            wait_for_retry(&mut stopped, Duration::from_secs(60)).await
        });
        stop.send(true).unwrap();
        assert!(!waiting.await.unwrap());

        let (_stop, mut stopped) = watch::channel(true);
        assert!(!wait_for_retry(&mut stopped, Duration::ZERO).await);
    }
}
