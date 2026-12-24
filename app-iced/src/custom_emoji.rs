//! Mixed stock-text/custom-emoji rendering for message bodies and captions.
//!
//! Iced's `rich_text` cannot contain images, so explicit newlines delimit
//! wrapping rows of text and 22 px images. Wrapping therefore happens between
//! these chunks (and inside each text widget), not in one glyph-accurate flow;
//! baseline alignment and inline link/code styling are left to the integrator.
//! Missing images retain the entity's original text. Animated images start
//! decoding lazily and use their static file handle until a frame is available.

use std::path::PathBuf;

use iced::widget::{image, row, text, Column, Row};
use iced::{Alignment, Element, Length};
use tg::custom_emoji::CustomEmojiEntity;

use crate::animated;

pub const CUSTOM_EMOJI_SIZE: f32 = 22.0;

/// A borrowed piece of message text. Invalid and overlapping entities remain
/// ordinary text; at the same start offset, the shortest valid entity wins.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InlineSegment<'a> {
    Text(&'a str),
    CustomEmoji { document_id: i64, alt: &'a str },
    Newline,
}

/// Splits text without ever slicing outside UTF-8 character boundaries.
///
/// Entities may be unsorted, adjacent, repeated, malformed, or overlapping.
/// Empty input produces no segments; newlines (including blank lines) are
/// explicit so the renderer does not rely on newlines inside a wrapping row.
pub fn segment_custom_emoji<'a>(
    value: &'a str,
    entities: &[CustomEmojiEntity],
) -> Vec<InlineSegment<'a>> {
    let mut valid: Vec<_> = entities
        .iter()
        .filter(|entity| {
            entity.range.start < entity.range.end
                && value.get(entity.range.clone()).is_some()
        })
        .collect();
    valid.sort_unstable_by_key(|entity| (entity.range.start, entity.range.end));

    let mut segments = Vec::new();
    let mut cursor = 0;
    for entity in valid {
        if entity.range.start < cursor {
            continue;
        }
        push_text(&mut segments, &value[cursor..entity.range.start]);
        segments.push(InlineSegment::CustomEmoji {
            document_id: entity.document_id,
            alt: &value[entity.range.clone()],
        });
        cursor = entity.range.end;
    }
    push_text(&mut segments, &value[cursor..]);
    segments
}

fn push_text<'a>(segments: &mut Vec<InlineSegment<'a>>, value: &'a str) {
    let mut lines = value.split('\n').peekable();
    while let Some(line) = lines.next() {
        if !line.is_empty() {
            segments.push(InlineSegment::Text(line));
        }
        if lines.peek().is_some() {
            segments.push(InlineSegment::Newline);
        }
    }
}

/// Renders custom emoji resolved synchronously from a caller-owned cache.
/// This performs no downloads or other state changes.
pub fn render<'a, Message: 'a>(
    value: &'a str,
    entities: &[CustomEmojiEntity],
    resolve: impl Fn(i64) -> Option<PathBuf>,
) -> Element<'a, Message> {
    let segments = segment_custom_emoji(value, entities);
    if !segments
        .iter()
        .any(|segment| matches!(segment, InlineSegment::CustomEmoji { .. }))
    {
        return text(value)
            .wrapping(text::Wrapping::WordOrGlyph)
            .into();
    }

    let mut output = Column::new();
    let mut line = new_line();
    for segment in segments {
        match segment {
            InlineSegment::Text(chunk) => {
                line = line.push(text(chunk).wrapping(text::Wrapping::WordOrGlyph));
            }
            InlineSegment::CustomEmoji { document_id, alt } => {
                line = if let Some(path) = resolve(document_id) {
                    let handle = animated::animated_frame(&path)
                        .unwrap_or_else(|| image::Handle::from_path(path));
                    line.push(
                        image(handle)
                            .width(Length::Fixed(CUSTOM_EMOJI_SIZE))
                            .height(Length::Fixed(CUSTOM_EMOJI_SIZE)),
                    )
                } else {
                    line.push(text(alt).wrapping(text::Wrapping::WordOrGlyph))
                };
            }
            InlineSegment::Newline => {
                output = output.push(line.width(Length::Fill).wrap());
                line = new_line();
            }
        }
    }
    output.push(line.width(Length::Fill).wrap()).into()
}

fn new_line<'a, Message: 'a>() -> Row<'a, Message> {
    // Keep empty and trailing lines at normal text height.
    row![text("")].align_y(Alignment::Center)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn emoji(start: usize, end: usize, document_id: i64) -> CustomEmojiEntity {
        CustomEmojiEntity {
            range: start..end,
            document_id,
        }
    }

    #[test]
    fn preserves_utf8_adjacent_and_repeated_emoji() {
        let value = "hey 😀😀!";
        assert_eq!(
            segment_custom_emoji(value, &[emoji(4, 8, 7), emoji(8, 12, 7)]),
            vec![
                InlineSegment::Text("hey "),
                InlineSegment::CustomEmoji {
                    document_id: 7,
                    alt: "😀"
                },
                InlineSegment::CustomEmoji {
                    document_id: 7,
                    alt: "😀"
                },
                InlineSegment::Text("!"),
            ]
        );
    }

    #[test]
    fn skips_invalid_and_overlapping_spans() {
        let value = "a😀bc";
        let segments = segment_custom_emoji(
            value,
            &[
                emoji(2, 3, 1),       // splits a character
                emoji(1, 1, 2),       // empty
                emoji(1, 99, 3),      // out of bounds
                emoji(3, 6, 4),       // overlaps the valid emoji
                emoji(1, 5, 5),       // valid, unsorted input
            ],
        );
        assert_eq!(
            segments,
            vec![
                InlineSegment::Text("a"),
                InlineSegment::CustomEmoji {
                    document_id: 5,
                    alt: "😀"
                },
                InlineSegment::Text("bc"),
            ]
        );
    }

    #[test]
    fn retains_newlines_and_blank_lines() {
        assert_eq!(
            segment_custom_emoji("a\n\n😀\n", &[emoji(3, 7, 9)]),
            vec![
                InlineSegment::Text("a"),
                InlineSegment::Newline,
                InlineSegment::Newline,
                InlineSegment::CustomEmoji {
                    document_id: 9,
                    alt: "😀"
                },
                InlineSegment::Newline,
            ]
        );
    }

    #[test]
    fn plain_and_empty_text_stay_text() {
        assert_eq!(segment_custom_emoji("", &[]), vec![]);
        assert_eq!(
            segment_custom_emoji("plain", &[]),
            vec![InlineSegment::Text("plain")]
        );
    }
}
