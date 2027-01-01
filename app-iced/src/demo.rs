//! Canned offline backend for `--demo`: replays dialogs/messages, echoes
//! edits/deletes, and generates demo photos/stickers so the full image
//! pipeline is exercised.

use std::collections::HashMap;
use std::path::Path;

use tokio::sync::mpsc;

use crate::bridge::{
    AdminAction, ChatDetail, ChatKind, ChatRow, CodeSpan, DocKind, DocMeta, DownloadTarget, MsgRow,
    MyProfile, ParticipantRole, ParticipantRow, Request, SearchHit, SessionInfo, StickerMeta,
    StickerSetBridge, TopicRow, UiMessage,
};
use crate::network::{
    SEARCH_LIMIT, cache_bytes_on_disk, cache_dir, clear_cache_dirs, purge_session_file, short_hash,
};
use crate::qr_png::{login_payload, qr_png_bytes};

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
fn ensure_demo_assets(chats: &[DemoChat]) -> DemoAssets {
    use tiny_skia::{Color, Paint, Transform};

    let base = cache_dir().join("demo");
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
fn ensure_demo_stickers() -> Vec<DemoStickerSet> {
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
            let path = cache_dir()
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
pub(crate) async fn serve_demo(
    ui_tx: &mpsc::UnboundedSender<UiMessage>,
    req_rx: &mut mpsc::UnboundedReceiver<Request>,
    big: bool,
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

    let assets = ensure_demo_assets(&chats.borrow());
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
    let demo_stickers = ensure_demo_stickers();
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
    // Set once `Request::LogOut` is handled: stops the simulated peer
    // activity so nothing keeps arriving while the UI shows sign-in.
    let mut logged_out = false;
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
                Request::SendMessage { id, text, reply_to, schedule_at: _ } => {
                    let nid = next_id;
                    next_id += 1;
                    // The server would echo the outgoing message back through
                    // an update; reply with it so the optimistic flow works.
                    let _ = ui_tx.send(UiMessage::NewMessage {
                        chat_id: id,
                        row: MsgRow {
                            reply_to,
                            reply_to_top: reply_to,
                            ..MsgRow::text(nid, text, now, true)
                        },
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
                        let (doc_path, photo_path) = if is_photo {
                            (None, photo)
                        } else {
                            (Some(path), None)
                        };
                        let _ = ui_tx.send(UiMessage::NewMessage {
                            chat_id: id,
                            row: MsgRow {
                                photo: is_photo.then_some((640, 480)),
                                photo_path,
                                doc: (!is_photo).then_some(DocMeta {
                                    name,
                                    size,
                                    kind: DocKind::File,
                                    duration: None,
                                }),
                                doc_path,
                                reply_to,
                                reply_to_top: reply_to,
                                ..MsgRow::text(nid, caption, now, true)
                            },
                        });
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
                    let photo_path = origin.photo_path;
                    let doc_path = origin.doc_path;
                    let _ = ui_tx.send(UiMessage::NewMessage {
                        chat_id: to_chat,
                        row: MsgRow {
                            photo: origin.photo,
                            photo_path,
                            doc: origin.doc,
                            doc_path,
                            forwarded_from: Some(from_title),
                            ..MsgRow::text(nid, origin.text, now, true)
                        },
                    });
                }
                Request::DownloadMedia(DownloadTarget::Doc { chat_id, msg_id }) => {
                    // Demo docs resolve to a real generated WAV for voice notes
                    // (so playback works) and a stand-in text file otherwise.
                    let dir = cache_dir().join("demo");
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
                        demo_voice_wav(&dir)
                    } else {
                        let f = dir.join("doc.txt");
                        let _ = std::fs::create_dir_all(&dir);
                        let _ = std::fs::write(&f, b"demo document");
                        f.to_string_lossy().into_owned()
                    };
                    let _ = ui_tx.send(UiMessage::Downloaded {
                        target: DownloadTarget::Doc { chat_id, msg_id },
                        path: Some(file),
                    });
                }
                Request::Search { id, query } => {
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
                    let _ = ui_tx.send(UiMessage::SearchResults { id, query, hits });
                }
                Request::EditMessage { id, msg_id, text } => {
                    edits.insert(msg_id, text.clone());
                    let _ = ui_tx.send(UiMessage::MessageEdited {
                        chat_id: id,
                        id: msg_id,
                        text,
                        code: vec![],
                        date: now,
                    });
                }
                Request::DeleteMessage { id: _, msg_id } => {
                    edits.remove(&msg_id);
                    let _ = ui_tx.send(UiMessage::MessageDeleted { ids: vec![msg_id] });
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
                    let _ = ui_tx.send(UiMessage::Participants(rows));
                }
                Request::AdminMember { id, user_id, action } => {
                    match action {
                        AdminAction::Promote | AdminAction::Demote => {
                            if let Some(p) = parts
                                .borrow_mut()
                                .get_mut(&id)
                                .and_then(|rows| rows.iter_mut().find(|p| p.id == user_id))
                            {
                                if p.role != ParticipantRole::Creator {
                                    p.role = if action == AdminAction::Promote {
                                        ParticipantRole::Admin
                                    } else {
                                        ParticipantRole::Member
                                    };
                                }
                            }
                        }
                        AdminAction::Ban | AdminAction::Remove => {
                            if let Some(rows) = parts.borrow_mut().get_mut(&id) {
                                rows.retain(|p| p.id != user_id);
                            }
                        }
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
                    let _ = ui_tx.send(UiMessage::MemberUpdated { chat_id: id, user_id });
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
                        row: MsgRow::text(nid, format!("Topic \u{201c}{title}\u{201d} created"), now, false),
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
                } => {
                    let nid = next_id;
                    next_id += 1;
                    // The server tags thread messages with a reply header
                    // pointing at the topic root; the echo mirrors that so
                    // the optimistic row merges and stays in the thread view.
                    let _ = ui_tx.send(UiMessage::NewMessage {
                        chat_id: id,
                        row: MsgRow {
                            reply_to: Some(topic_root),
                            reply_to_top: Some(topic_root),
                            ..MsgRow::text(nid, text, now, true)
                        },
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
                Request::KickParticipant { user_id, .. } => {
                    // The server would confirm through an update; echo it.
                    let _ = ui_tx.send(UiMessage::ParticipantKicked { user_id });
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
                            let _ = ui_tx.send(UiMessage::Downloaded {
                                target: DownloadTarget::StickerThumb { doc_id: d.doc_id },
                                path: Some(d.path.clone()),
                            });
                        }
                    }
                }
                Request::SendSticker {
                    id,
                    doc_id,
                    access_hash: _,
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
                        row: MsgRow {
                            sticker: Some(StickerMeta { alt: doc.alt.clone() }),
                            sticker_path: Some(doc.path.clone()),
                            ..MsgRow::text(nid, "", now, true)
                        },
                    });
                }
                Request::DownloadMedia(DownloadTarget::Sticker { chat_id, msg_id }) => {
                    let path = msgs_for(chat_id)
                        .into_iter()
                        .find(|m| m.id == msg_id)
                        .and_then(|m| m.sticker_path);
                    if let Some(p) = path {
                        let _ = ui_tx.send(UiMessage::Downloaded {
                            target: DownloadTarget::Sticker { chat_id, msg_id },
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
                    clear_cache_dirs();
                    let _ = ui_tx.send(UiMessage::CacheCleared {
                        bytes: cache_bytes_on_disk(),
                    });
                }
                Request::LogOut => {
                    // Same local cleanup as the real path, minus the server
                    // call (the demo has no session to tear down).
                    purge_session_file();
                    logged_out = true;
                    let _ = ui_tx.send(UiMessage::LoggedOut);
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
                        let dir = cache_dir().join("demo");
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
                                let _ = ui_tx2.send(UiMessage::QrScanConfirmed);
                            }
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
        if !logged_out {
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
                    row: MsgRow::text(next_id, text, date, false),
                });
                next_id += 1;
                next_incoming = now_inst + std::time::Duration::from_secs(45);
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn demo_voice_wav_is_a_decodable_wave_file() {
        let dir = std::env::temp_dir().join("telegram-rs-wav-test");
        let _ = std::fs::create_dir_all(&dir);
        let p = demo_voice_wav(&dir);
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
    fn ensure_demo_stickers_generates_two_packs_of_pngs() {
        let sets = ensure_demo_stickers();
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
    }
}
