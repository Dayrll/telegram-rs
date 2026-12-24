//! Lazy, bounded animated-sticker decoding.
//!
//! The UI only ever receives handles owned by this module: decoding and RGBA
//! allocation happen on two worker threads, never while building a view.

use flate2::read::GzDecoder;
use iced::widget::image;
use rlottie::{Animation, Size, Surface};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

const SIZE: usize = 180;
const FRAME_BYTES: usize = SIZE * SIZE * 4;
const CACHE_BYTES: usize = 64 * 1024 * 1024;
const MAX_JSON_BYTES: usize = 16 * 1024 * 1024;
const MAX_TGS_FRAMES: usize = 180;
const WEBM_FPS: usize = 30;
const MAX_SECONDS: f64 = 3.0;
const MAX_WEBM_FRAMES: usize = WEBM_FPS * MAX_SECONDS as usize;
const MAX_WEBM_BYTES: usize = MAX_WEBM_FRAMES * FRAME_BYTES;
const QUEUE_LEN: usize = 64;
const FFMPEG_TIMEOUT: Duration = Duration::from_secs(15);

static MANAGER: LazyLock<Option<Manager>> = LazyLock::new(Manager::new);

/// Whether `path` names an animated-sticker format supported by this module.
pub fn is_animated(path: &Path) -> bool {
    path.extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| {
            extension.eq_ignore_ascii_case("tgs") || extension.eq_ignore_ascii_case("webm")
        })
}

/// Starts a new UI view. Only animations requested after this call keep the
/// frame subscription alive, so off-screen cached animations do not redraw.
pub fn begin_view() {
    if let Some(manager) = MANAGER.as_ref() {
        lock(&manager.state).visible.clear();
    }
}

/// Returns the current cached frame, lazily starting a decode on the first call.
///
/// `None` means the static thumbnail should remain visible. Every frame handle
/// is created once by a worker and then reused until its animation is evicted.
pub fn animated_frame(path: &Path) -> Option<image::Handle> {
    if !is_animated(path) {
        return None;
    }
    MANAGER.as_ref().and_then(|manager| manager.frame(path))
}

/// Drops decoded and negative entries after the on-disk media cache is wiped.
/// Pending decodes carry a generation so their stale results cannot refill it.
pub fn clear_cache() {
    if let Some(manager) = MANAGER.as_ref() {
        lock(&manager.state).clear();
    }
}

/// Subscription hint: true while a current-view decode is pending or decoded.
pub fn has_animations() -> bool {
    MANAGER
        .as_ref()
        .is_some_and(|manager| lock(&manager.state).has_animations())
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct AnimationKey {
    path: PathBuf,
    len: u64,
    modified: Option<std::time::SystemTime>,
}

impl AnimationKey {
    fn new(path: &Path) -> Option<Self> {
        let metadata = std::fs::metadata(path).ok()?;
        Some(Self {
            path: path.to_path_buf(),
            len: metadata.len(),
            modified: metadata.modified().ok(),
        })
    }
}

struct AnimationJob {
    key: AnimationKey,
    generation: u64,
}

struct Manager {
    state: Arc<Mutex<State>>,
    jobs: SyncSender<AnimationJob>,
}

impl Manager {
    fn new() -> Option<Self> {
        let (jobs, receiver) = mpsc::sync_channel(QUEUE_LEN);
        let state = Arc::new(Mutex::new(State::default()));
        let receiver = Arc::new(Mutex::new(receiver));
        let mut workers = 0;

        for id in 0..2 {
            let worker_state = Arc::clone(&state);
            let worker_receiver = Arc::clone(&receiver);
            if thread::Builder::new()
                .name(format!("sticker-decode-{id}"))
                .spawn(move || worker(worker_receiver, worker_state))
                .is_ok()
            {
                workers += 1;
            }
        }

        (workers != 0).then_some(Self { state, jobs })
    }

    fn frame(&self, path: &Path) -> Option<image::Handle> {
        let key = AnimationKey::new(path)?;
        let job = {
            let mut state = lock(&self.state);
            state.visible.insert(key.clone());
            if let Some(handle) = state.cached_frame(&key) {
                return Some(handle);
            }
            if state.failed.contains_key(&key) || state.pending.contains(&key) {
                return None;
            }
            state.pending.insert(key.clone());
            AnimationJob { key, generation: state.generation }
        };

        if let Err(error) = self.jobs.try_send(job) {
            let (job, disconnected) = match error {
                TrySendError::Full(job) => (job, false),
                TrySendError::Disconnected(job) => (job, true),
            };
            let mut state = lock(&self.state);
            state.pending.remove(&job.key);
            if disconnected {
                state.note_failed(job.key);
            }
        }
        None
    }
}

fn worker(receiver: Arc<Mutex<Receiver<AnimationJob>>>, state: Arc<Mutex<State>>) {
    loop {
        // Hold the receiver lock only while accepting a job, not while decoding.
        let job = lock(&receiver).recv();
        let Ok(job) = job else {
            return;
        };
        let decoded = std::panic::catch_unwind(|| decode(&job.key.path))
            .ok()
            .flatten();
        lock(&state).finish(job, decoded);
    }
}

#[derive(Default)]
struct State {
    cache: HashMap<AnimationKey, DecodedAnimation>,
    pending: HashSet<AnimationKey>,
    visible: HashSet<AnimationKey>,
    // Negative entries use the same file identity and are bounded separately.
    failed: HashMap<AnimationKey, u64>,
    decoded_bytes: usize,
    use_clock: u64,
    generation: u64,
}

impl State {
    fn has_animations(&self) -> bool {
        self.visible
            .iter()
            .any(|path| self.pending.contains(path) || self.cache.contains_key(path))
    }

    fn cached_frame(&mut self, key: &AnimationKey) -> Option<image::Handle> {
        self.use_clock = self.use_clock.wrapping_add(1);
        let use_clock = self.use_clock;
        let animation = self.cache.get_mut(key)?;
        animation.last_used = use_clock;
        let index = frame_index(
            animation.frames.len(),
            animation.frame_duration,
            animation.started.elapsed(),
        )?;
        animation.frames.get(index).cloned()
    }

    fn note_failed(&mut self, key: AnimationKey) {
        const FAILED_CAPACITY: usize = 256;
        self.use_clock = self.use_clock.wrapping_add(1);
        self.failed.insert(key, self.use_clock);
        while self.failed.len() > FAILED_CAPACITY {
            let Some(oldest) = self
                .failed
                .iter()
                .min_by_key(|(_, used)| **used)
                .map(|(key, _)| key.clone())
            else {
                break;
            };
            self.failed.remove(&oldest);
        }
    }

    fn clear(&mut self) {
        self.cache.clear();
        self.failed.clear();
        self.visible.clear();
        self.decoded_bytes = 0;
        self.generation = self.generation.wrapping_add(1);
    }

    fn finish(&mut self, job: AnimationJob, decoded: Option<DecodedAnimation>) {
        self.pending.remove(&job.key);
        if job.generation != self.generation {
            return;
        }
        let Some(decoded) = decoded else {
            self.note_failed(job.key);
            return;
        };

        self.use_clock = self.use_clock.wrapping_add(1);
        let mut decoded = decoded;
        decoded.last_used = self.use_clock;
        self.decoded_bytes = self.decoded_bytes.saturating_add(decoded.bytes);
        if let Some(previous) = self.cache.insert(job.key, decoded) {
            self.decoded_bytes = self.decoded_bytes.saturating_sub(previous.bytes);
        }

        while self.decoded_bytes > CACHE_BYTES {
            let Some(oldest) = self
                .cache
                .iter()
                .min_by_key(|(_, animation)| animation.last_used)
                .map(|(path, _)| path.clone())
            else {
                self.decoded_bytes = 0;
                break;
            };
            if let Some(removed) = self.cache.remove(&oldest) {
                self.decoded_bytes = self.decoded_bytes.saturating_sub(removed.bytes);
            }
        }
    }
}

struct DecodedAnimation {
    frames: Vec<image::Handle>,
    frame_duration: Duration,
    started: Instant,
    last_used: u64,
    bytes: usize,
}

impl DecodedAnimation {
    fn new(frames: Vec<image::Handle>, frame_duration: Duration) -> Option<Self> {
        if frames.is_empty() || frame_duration.is_zero() {
            return None;
        }
        let bytes = frames.len().checked_mul(FRAME_BYTES)?;
        Some(Self {
            frames,
            frame_duration,
            started: Instant::now(),
            last_used: 0,
            bytes,
        })
    }
}

fn decode(path: &Path) -> Option<DecodedAnimation> {
    match path.extension()?.to_str()?.to_ascii_lowercase().as_str() {
        "tgs" => decode_tgs(path),
        "webm" => decode_webm(path),
        _ => None,
    }
}

fn decode_tgs(path: &Path) -> Option<DecodedAnimation> {
    let file = File::open(path).ok()?;
    let json = bounded_gunzip(file, MAX_JSON_BYTES)?;
    // rlottie's from_data uses CString internally and panics on embedded NULs.
    if json.contains(&0) {
        return None;
    }

    let cache_key = path.to_string_lossy().replace('\0', "").into_bytes();
    let resource_path = path.parent().unwrap_or_else(|| Path::new(""));
    let mut animation = Animation::from_data(json, cache_key, resource_path)?;
    let total_frames = animation.totalframe();
    let source_fps = animation.framerate();
    if total_frames == 0 || !source_fps.is_finite() || source_fps <= 0.0 {
        return None;
    }

    let fps = source_fps.clamp(1.0, 60.0);
    let duration_cap = (MAX_SECONDS * fps).floor().max(1.0) as usize;
    let frame_count = total_frames.min(MAX_TGS_FRAMES).min(duration_cap);
    let frame_duration = Duration::from_secs_f64(1.0 / fps);
    let mut surface = Surface::new(Size::new(SIZE, SIZE));
    let mut frames = Vec::with_capacity(frame_count);

    for frame in 0..frame_count {
        animation.render(frame, &mut surface);
        let bgra = surface.data_as_bytes();
        if bgra.len() != FRAME_BYTES {
            return None;
        }
        frames.push(image::Handle::from_rgba(
            SIZE as u32,
            SIZE as u32,
            bgra_to_rgba(bgra),
        ));
    }
    DecodedAnimation::new(frames, frame_duration)
}

fn bounded_gunzip(reader: impl Read, limit: usize) -> Option<Vec<u8>> {
    let decoder = GzDecoder::new(reader);
    let mut json = Vec::new();
    decoder
        .take(limit.checked_add(1)? as u64)
        .read_to_end(&mut json)
        .ok()?;
    (!json.is_empty() && json.len() <= limit).then_some(json)
}

fn bgra_to_rgba(bgra: &[u8]) -> Vec<u8> {
    let mut rgba = Vec::with_capacity(bgra.len());
    for pixel in bgra.chunks_exact(4) {
        let alpha = u32::from(pixel[3]);
        if alpha == 0 {
            rgba.extend_from_slice(&[0, 0, 0, 0]);
            continue;
        }
        // rlottie surfaces are premultiplied BGRA; iced expects straight RGBA.
        for &channel in &[pixel[2], pixel[1], pixel[0]] {
            let channel = u32::from(channel);
            let straight = if alpha == 255 {
                channel
            } else {
                ((channel * 255 + alpha / 2) / alpha).min(255)
            };
            rgba.push(straight as u8);
        }
        rgba.push(alpha as u8);
    }
    rgba
}

fn decode_webm(path: &Path) -> Option<DecodedAnimation> {
    let mut child = Command::new("ffmpeg")
        .args(["-hide_banner", "-loglevel", "error"])
        // libvpx preserves VP9 alpha; ffmpeg's native VP9 decoder may drop it.
        .args(["-an", "-sn", "-dn", "-c:v", "libvpx-vp9", "-i"])
        .arg(path)
        .args(["-map", "0:v:0", "-t", "3"])
        .args([
            "-vf",
            "fps=30,scale=180:180:force_original_aspect_ratio=decrease,pad=180:180:(ow-iw)/2:(oh-ih)/2:color=black@0",
            "-pix_fmt",
            "rgba",
            "-frames:v",
            "90",
            "-f",
            "rawvideo",
            "-",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let mut stdout = child.stdout.take()?;
    let deadline = Instant::now() + FFMPEG_TIMEOUT;
    let (sender, receiver) = mpsc::sync_channel(1);

    // A separate pipe reader lets the decode worker enforce a timeout even
    // when ffmpeg produces no output. Killing ffmpeg closes the pipe, so the
    // scoped reader is always joined before this function returns.
    let raw = thread::scope(|scope| {
        scope.spawn(move || {
            let mut bytes = Vec::new();
            let result = read_limited(&mut stdout, MAX_WEBM_BYTES, &mut bytes);
            let _ = sender.send((result, bytes));
        });

        let remaining = deadline.saturating_duration_since(Instant::now());
        let (result, bytes) = match receiver.recv_timeout(remaining) {
            Ok(received) => received,
            Err(_) => {
                stop_child(&mut child);
                return None;
            }
        };
        if result.is_err() || raw_frame_count(bytes.len()).is_none() {
            stop_child(&mut child);
            return None;
        }
        let status = wait_for_child(&mut child, deadline)?;
        status.success().then_some(bytes)
    })?;

    let frames = raw
        .chunks_exact(FRAME_BYTES)
        .map(|rgba| image::Handle::from_rgba(SIZE as u32, SIZE as u32, rgba.to_vec()))
        .collect();
    DecodedAnimation::new(frames, Duration::from_secs(1) / WEBM_FPS as u32)
}

fn read_limited(reader: &mut impl Read, limit: usize, output: &mut Vec<u8>) -> io::Result<usize> {
    reader.take(limit.saturating_add(1) as u64).read_to_end(output)
}

fn raw_frame_count(bytes: usize) -> Option<usize> {
    if bytes == 0 || bytes > MAX_WEBM_BYTES || bytes % FRAME_BYTES != 0 {
        return None;
    }
    let frames = bytes / FRAME_BYTES;
    (frames <= MAX_WEBM_FRAMES).then_some(frames)
}

fn wait_for_child(child: &mut Child, deadline: Instant) -> Option<ExitStatus> {
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Some(status),
            Ok(None) => {}
            Err(_) => {
                stop_child(child);
                return None;
            }
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            stop_child(child);
            return None;
        }
        thread::sleep(remaining.min(Duration::from_millis(10)));
    }
}

fn stop_child(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}

fn frame_index(frames: usize, duration: Duration, elapsed: Duration) -> Option<usize> {
    if frames == 0 || duration.is_zero() {
        return None;
    }
    Some(((elapsed.as_nanos() / duration.as_nanos()) % frames as u128) as usize)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    #[test]
    fn detects_only_supported_extensions() {
        assert!(is_animated(Path::new("sticker.tgs")));
        assert!(is_animated(Path::new("sticker.TGS")));
        assert!(is_animated(Path::new("sticker.webm")));
        assert!(is_animated(Path::new("sticker.WebM")));
        assert!(!is_animated(Path::new("sticker.webp")));
        assert!(!is_animated(Path::new("tgs")));
    }

    #[test]
    fn gunzip_rejects_malformed_and_over_limit_input() {
        assert!(bounded_gunzip(io::Cursor::new(b"not gzip"), 32).is_none());

        let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(&[b'x'; 33]).unwrap();
        let compressed = encoder.finish().unwrap();
        assert!(bounded_gunzip(io::Cursor::new(compressed), 32).is_none());

        let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(br#"{"v":"5.0"}"#).unwrap();
        let compressed = encoder.finish().unwrap();
        assert!(bounded_gunzip(io::Cursor::new(compressed), 32).is_some());
    }

    #[test]
    fn converts_premultiplied_bgra_to_straight_rgba() {
        assert_eq!(
            bgra_to_rgba(&[128, 64, 32, 128, 1, 2, 3, 0, 4, 5, 6, 255]),
            vec![64, 128, 255, 128, 0, 0, 0, 0, 6, 5, 4, 255]
        );
    }

    #[test]
    fn frame_selection_uses_absolute_time_and_wraps() {
        let duration = Duration::from_millis(100);
        assert_eq!(frame_index(3, duration, Duration::ZERO), Some(0));
        assert_eq!(frame_index(3, duration, Duration::from_millis(199)), Some(1));
        assert_eq!(frame_index(3, duration, Duration::from_millis(300)), Some(0));
        assert_eq!(frame_index(0, duration, Duration::ZERO), None);
        assert_eq!(frame_index(3, Duration::ZERO, Duration::ZERO), None);
    }

    #[test]
    fn raw_webm_output_is_nonempty_aligned_and_capped() {
        assert_eq!(raw_frame_count(0), None);
        assert_eq!(raw_frame_count(1), None);
        assert_eq!(raw_frame_count(MAX_WEBM_BYTES + FRAME_BYTES), None);
        assert_eq!(raw_frame_count(FRAME_BYTES), Some(1));
        assert_eq!(raw_frame_count(MAX_WEBM_BYTES), Some(MAX_WEBM_FRAMES));
    }

    #[test]
    fn cache_is_lru_and_byte_bounded() {
        let mut state = State::default();
        let a = test_key("a.tgs", 1);
        let b = test_key("b.tgs", 1);
        let c = test_key("c.tgs", 1);
        state.finish(test_job(a.clone()), Some(test_animation(CACHE_BYTES / 2)));
        state.finish(test_job(b.clone()), Some(test_animation(CACHE_BYTES / 2)));
        assert!(state.cache.contains_key(&a));
        assert!(state.cached_frame(&b).is_some());
        state.cached_frame(&a);

        state.finish(test_job(c), Some(test_animation(CACHE_BYTES / 2)));
        assert!(state.decoded_bytes <= CACHE_BYTES);
        assert!(state.cache.contains_key(&a));
        assert!(!state.cache.contains_key(&b));
    }

    #[test]
    fn failed_decodes_are_negative_cached_without_rgba_bytes() {
        let mut state = State::default();
        let key = test_key("bad.tgs", 1);
        state.pending.insert(key.clone());
        state.finish(test_job(key.clone()), None);
        assert!(state.failed.contains_key(&key));
        assert!(!state.pending.contains(&key));
        assert_eq!(state.decoded_bytes, 0);
        assert!(state.cached_frame(&key).is_none());

        let replacement = test_key("bad.tgs", 2);
        assert!(!state.failed.contains_key(&replacement));
    }

    #[test]
    fn only_current_view_animations_request_redraws() {
        let (jobs, _receiver) = mpsc::sync_channel(1);
        let manager = Manager {
            state: Arc::new(Mutex::new(State::default())),
            jobs,
        };
        let visible = std::env::temp_dir().join(format!(
            "telegram-rs-animation-visible-{}.tgs",
            std::process::id()
        ));
        let off_screen = PathBuf::from("off-screen.tgs");
        lock(&manager.state).finish(
            test_job(test_key(off_screen.to_str().unwrap(), 1)),
            Some(test_animation(FRAME_BYTES)),
        );
        assert!(!lock(&manager.state).has_animations());

        std::fs::write(&visible, b"sticker").unwrap();
        assert!(manager.frame(&visible).is_none());
        assert!(lock(&manager.state).has_animations());
        lock(&manager.state).visible.clear();
        assert!(!lock(&manager.state).has_animations());
        lock(&manager.state).visible.insert(test_key(off_screen.to_str().unwrap(), 1));
        assert!(lock(&manager.state).has_animations());
        let _ = std::fs::remove_file(visible);
    }

    #[test]
    fn clear_rejects_pending_results_from_the_old_generation() {
        let mut state = State::default();
        let key = test_key("sticker.tgs", 1);
        state.pending.insert(key.clone());
        state.clear();
        state.finish(test_job(key), Some(test_animation(FRAME_BYTES)));
        assert!(state.cache.is_empty());
        assert_eq!(state.decoded_bytes, 0);
    }

    fn test_key(path: &str, len: u64) -> AnimationKey {
        AnimationKey {
            path: PathBuf::from(path),
            len,
            modified: None,
        }
    }

    fn test_job(key: AnimationKey) -> AnimationJob {
        AnimationJob { key, generation: 0 }
    }

    fn test_animation(bytes: usize) -> DecodedAnimation {
        DecodedAnimation {
            frames: vec![image::Handle::from_rgba(1, 1, vec![0, 0, 0, 0])],
            frame_duration: Duration::from_millis(33),
            started: Instant::now(),
            last_used: 0,
            bytes,
        }
    }
}
