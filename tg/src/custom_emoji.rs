//! Custom-emoji entities, document resolution, picker sets, and bounded caching.

use std::collections::HashMap;
use std::fs;
use std::io::{self, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::error::{Context, Error, Request, Result};
use grammers_client::media::Downloadable;
use grammers_client::message::InputMessage;
use grammers_client::tl;

use crate::client::Telegram;
use crate::model::uv16_span_to_bytes;
use crate::secure_fs::{create_private_file, ensure_private_dir};

/// Largest custom-emoji document accepted by the cache.
pub const CUSTOM_EMOJI_MAX_BYTES: u64 = 4 * 1024 * 1024;
/// Maximum document ids sent in one `messages.getCustomEmojiDocuments` call.
pub const CUSTOM_EMOJI_BATCH_SIZE: usize = 100;
const CACHE_EXTENSIONS: [&str; 3] = ["tgs", "webm", "webp"];

/// A custom-emoji entity with a half-open UTF-8 byte range into its message text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CustomEmojiEntity {
    pub range: Range<usize>,
    pub document_id: i64,
}

/// A resolved custom emoji. `input` retains the id, access hash, and file
/// reference required to download or re-send the original document.
#[derive(Debug, Clone)]
pub struct CustomEmojiDocument {
    pub input: tl::types::InputDocument,
    pub mime_type: String,
    pub size: i64,
    pub alt: String,
    pub stickerset: tl::enums::InputStickerSet,
    pub thumbs: Vec<tl::enums::PhotoSize>,
}

impl CustomEmojiDocument {
    pub fn document_id(&self) -> i64 {
        self.input.id
    }
}

/// One installed custom-emoji pack and its documents, ready for a picker.
#[derive(Debug, Clone)]
pub struct CustomEmojiSetInfo {
    pub id: i64,
    pub access_hash: i64,
    pub title: String,
    pub short_name: String,
    pub documents: Vec<CustomEmojiDocument>,
}

/// Converts Telegram's UTF-16 custom-emoji entities to UTF-8 byte spans.
/// Negative, empty, out-of-bounds, and surrogate-splitting spans are skipped.
pub fn extract_custom_emoji(
    text: &str,
    entities: &[tl::enums::MessageEntity],
) -> Vec<CustomEmojiEntity> {
    entities
        .iter()
        .filter_map(|entity| match entity {
            tl::enums::MessageEntity::CustomEmoji(raw) if raw.offset >= 0 && raw.length > 0 => {
                let (start, end) = uv16_span_to_bytes(
                    text,
                    raw.offset as usize,
                    raw.length as usize,
                )?;
                (start < end).then_some(CustomEmojiEntity {
                    range: start..end,
                    document_id: raw.document_id,
                })
            }
            _ => None,
        })
        .collect()
}

/// Unique document ids in first-use order, suitable for batched resolution.
pub fn custom_emoji_document_ids(entities: &[CustomEmojiEntity]) -> Vec<i64> {
    let mut seen = std::collections::HashSet::new();
    entities
        .iter()
        .map(|entity| entity.document_id)
        .filter(|id| seen.insert(*id))
        .collect()
}

/// Converts UTF-8 byte spans back to Telegram UTF-16 entities. Invalid or
/// non-character-boundary ranges and values exceeding TL's `int` are skipped.
pub fn outgoing_custom_emoji_entities(
    text: &str,
    emojis: &[CustomEmojiEntity],
) -> Vec<tl::enums::MessageEntity> {
    emojis
        .iter()
        .filter_map(|emoji| {
            let range = emoji.range.clone();
            if range.start >= range.end || text.get(range.clone()).is_none() {
                return None;
            }
            let offset = i32::try_from(text[..range.start].encode_utf16().count()).ok()?;
            let length = i32::try_from(text[range].encode_utf16().count()).ok()?;
            Some(tl::enums::MessageEntity::CustomEmoji(
                tl::types::MessageEntityCustomEmoji {
                    offset,
                    length,
                    document_id: emoji.document_id,
                },
            ))
        })
        .collect()
}

/// Builds an outgoing message with custom-emoji `fmt_entities`. Use
/// [`outgoing_custom_emoji_entities`] instead when combining with other formatting.
pub fn input_message_with_custom_emoji(text: &str, emojis: &[CustomEmojiEntity]) -> InputMessage {
    InputMessage::new()
        .text(text)
        .fmt_entities(outgoing_custom_emoji_entities(text, emojis))
}

fn custom_emoji_document(document: tl::enums::Document) -> Option<CustomEmojiDocument> {
    let tl::enums::Document::Document(raw) = document else {
        return None;
    };
    let attribute = raw.attributes.iter().find_map(|attribute| match attribute {
        tl::enums::DocumentAttribute::CustomEmoji(custom) => Some(custom),
        _ => None,
    })?;
    Some(CustomEmojiDocument {
        input: tl::types::InputDocument {
            id: raw.id,
            access_hash: raw.access_hash,
            file_reference: raw.file_reference,
        },
        mime_type: raw.mime_type,
        size: raw.size,
        alt: attribute.alt.clone(),
        stickerset: attribute.stickerset.clone(),
        thumbs: raw.thumbs.unwrap_or_default(),
    })
}

impl Telegram {
    /// Resolves custom-emoji document ids in stable first-use order. Ids are
    /// deduplicated and requested in batches; documents missing from Telegram's
    /// response are omitted. Each result retains its complete input reference,
    /// MIME type, thumbnails, alt emoji, and source set.
    pub async fn custom_emoji_documents(
        &self,
        document_ids: &[i64],
    ) -> Result<Vec<CustomEmojiDocument>> {
        let mut seen = std::collections::HashSet::new();
        let ids: Vec<i64> = document_ids
            .iter()
            .copied()
            .filter(|id| seen.insert(*id))
            .collect();
        let mut resolved = HashMap::new();
        for batch in ids.chunks(CUSTOM_EMOJI_BATCH_SIZE) {
            let documents = self
                .client()
                .invoke(&tl::functions::messages::GetCustomEmojiDocuments {
                    document_id: batch.to_vec(),
                })
                .await
                .context("resolving custom emoji documents")?;
            for document in documents.into_iter().filter_map(custom_emoji_document) {
                resolved.insert(document.document_id(), document);
            }
        }
        Ok(ids
            .into_iter()
            .filter_map(|id| resolved.remove(&id))
            .collect())
    }

    /// Lists installed custom-emoji packs and their documents for the picker.
    /// Pack metadata comes from `messages.getEmojiStickers`; each pack's full
    /// document list is fetched by id/access hash with `messages.getStickerSet`.
    /// A pack that cannot be loaded is skipped so the remaining packs stay usable.
    pub async fn custom_emoji_sets(&self) -> Result<Vec<CustomEmojiSetInfo>> {
        let all = self
            .client()
            .invoke(&tl::functions::messages::GetEmojiStickers { hash: 0 })
            .await
            .context("listing custom emoji sets")?;
        let sets = match all {
            tl::enums::messages::AllStickers::Stickers(all) => all.sets,
            tl::enums::messages::AllStickers::NotModified => return Ok(Vec::new()),
        };
        let mut output = Vec::new();
        for set in sets {
            let tl::enums::StickerSet::Set(meta) = set;
            let response = self
                .client()
                .invoke(&tl::functions::messages::GetStickerSet {
                    stickerset: tl::enums::InputStickerSet::Id(tl::types::InputStickerSetId {
                        id: meta.id,
                        access_hash: meta.access_hash,
                    }),
                    hash: 0,
                })
                .await;
            let Ok(tl::enums::messages::StickerSet::Set(full)) = response else {
                continue;
            };
            output.push(CustomEmojiSetInfo {
                id: meta.id,
                access_hash: meta.access_hash,
                title: meta.title,
                short_name: meta.short_name,
                documents: full
                    .documents
                    .into_iter()
                    .filter_map(custom_emoji_document)
                    .collect(),
            });
        }
        Ok(output)
    }

    /// Streams a custom emoji into a private cache, returning `<id>.tgs`,
    /// `<id>.webm`, or `<id>.webp` according to its MIME type. Downloads and
    /// cached files larger than 4 MiB are rejected; partial files are removed.
    pub async fn download_custom_emoji(
        &self,
        document: &CustomEmojiDocument,
        cache_dir: &Path,
    ) -> Result<PathBuf> {
        let extension = extension_for_mime(&document.mime_type)
            .ok_or_else(|| Error::invalid_input("unsupported custom emoji MIME type"))?;
        ensure_private_dir(cache_dir).context("creating custom emoji cache")?;
        let cached = cache_dir.join(format!("{}.{extension}", document.document_id()));
        if cached.exists() {
            let metadata = fs::symlink_metadata(&cached)?;
            if metadata.is_file()
                && metadata.len() > 0
                && metadata.len() <= CUSTOM_EMOJI_MAX_BYTES
            {
                return Ok(cached);
            }
            fs::remove_file(&cached)?;
        }
        if document.size <= 0 || document.size as u64 > CUSTOM_EMOJI_MAX_BYTES {
            return Err(Error::invalid_input(
                "custom emoji size is invalid or exceeds 4 MiB",
            ));
        }

        let downloadable = CustomEmojiDownload {
            input: document.input.clone(),
            size: usize::try_from(document.size).ok(),
        };
        let mut download = self.client().iter_download(&downloadable);
        let (temporary, mut file) = create_cache_temp(cache_dir, document.document_id())?;
        let result = async {
            let mut written = 0u64;
            while let Some(chunk) = download.next().await.request()? {
                written = written
                    .checked_add(chunk.len() as u64)
                    .ok_or_else(|| Error::invalid_input("custom emoji size overflow"))?;
                if written > CUSTOM_EMOJI_MAX_BYTES {
                    return Err(Error::invalid_input("custom emoji exceeds 4 MiB"));
                }
                file.write_all(&chunk)?;
            }
            if written == 0 {
                return Err(Error::telegram("custom emoji document is empty"));
            }
            file.sync_all()?;
            fs::rename(&temporary, &cached)?;
            Ok(())
        }
        .await;
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result.map(|_| cached)
    }
}

struct CustomEmojiDownload {
    input: tl::types::InputDocument,
    size: Option<usize>,
}

impl Downloadable for CustomEmojiDownload {
    fn to_raw_input_location(&self) -> Option<tl::enums::InputFileLocation> {
        Some(tl::enums::InputFileLocation::InputDocumentFileLocation(
            tl::types::InputDocumentFileLocation {
                id: self.input.id,
                access_hash: self.input.access_hash,
                file_reference: self.input.file_reference.clone(),
                thumb_size: String::new(),
            },
        ))
    }

    fn size(&self) -> Option<usize> {
        self.size
    }
}

fn extension_for_mime(mime: &str) -> Option<&'static str> {
    let mime = mime.split(';').next()?.trim();
    if mime.eq_ignore_ascii_case("application/x-tgsticker") {
        Some(CACHE_EXTENSIONS[0])
    } else if mime.eq_ignore_ascii_case("video/webm") {
        Some(CACHE_EXTENSIONS[1])
    } else if mime.eq_ignore_ascii_case("image/webp") {
        Some(CACHE_EXTENSIONS[2])
    } else {
        None
    }
}

fn create_cache_temp(dir: &Path, document_id: i64) -> io::Result<(PathBuf, fs::File)> {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut collision = None;
    for _ in 0..128 {
        let serial = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = dir.join(format!(".{document_id}.{}.{serial}.tmp", std::process::id()));
        match create_private_file(&path) {
            Ok(file) => return Ok((path, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => collision = Some(error),
            Err(error) => return Err(error),
        }
    }
    Err(collision.unwrap_or_else(|| io::Error::new(io::ErrorKind::AlreadyExists, "cache temp collision")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entity(offset: i32, length: i32, document_id: i64) -> tl::enums::MessageEntity {
        tl::enums::MessageEntity::CustomEmoji(tl::types::MessageEntityCustomEmoji {
            offset,
            length,
            document_id,
        })
    }

    #[test]
    fn entity_offsets_round_trip_utf16() {
        let text = "a😀b🇺🇳c";
        let input = vec![entity(1, 2, 7), entity(4, 4, 9)];
        let extracted = extract_custom_emoji(text, &input);
        assert_eq!(extracted[0].range, 1..5);
        assert_eq!(extracted[1].range, 6..14);
        let outgoing = outgoing_custom_emoji_entities(text, &extracted);
        assert_eq!(outgoing, input);
    }

    #[test]
    fn invalid_entity_ranges_are_skipped() {
        let text = "x😀y";
        let invalid = [
            entity(-1, 2, 1),
            entity(1, -2, 2),
            entity(1, 0, 3),
            entity(1, 1, 4),
            entity(2, 2, 5),
            entity(4, 2, 6),
        ];
        assert!(extract_custom_emoji(text, &invalid).is_empty());
        let outgoing = [
            CustomEmojiEntity { range: 2..2, document_id: 1 },
            CustomEmojiEntity { range: 2..1, document_id: 2 },
            CustomEmojiEntity { range: 2..3, document_id: 3 },
            CustomEmojiEntity { range: 1..99, document_id: 4 },
        ];
        assert!(outgoing_custom_emoji_entities(text, &outgoing).is_empty());
    }

    #[test]
    fn document_ids_deduplicate_in_first_use_order() {
        let emojis = [8, 3, 8, 5, 3]
            .into_iter()
            .map(|document_id| CustomEmojiEntity { range: 0..1, document_id })
            .collect::<Vec<_>>();
        assert_eq!(custom_emoji_document_ids(&emojis), vec![8, 3, 5]);
    }

    #[test]
    fn mime_types_select_only_supported_extensions() {
        assert_eq!(extension_for_mime("application/x-tgsticker"), Some("tgs"));
        assert_eq!(extension_for_mime("VIDEO/WEBM; codecs=vp9"), Some("webm"));
        assert_eq!(extension_for_mime(" image/webp "), Some("webp"));
        assert_eq!(extension_for_mime("image/png"), None);
        assert_eq!(extension_for_mime("../../webp"), None);
    }
}
