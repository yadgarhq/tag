//! Tag-name normalisation, in `tag`, before any lookup (plans/the-tag-module.md,
//! "Normalisation").
//!
//! 1. Unicode NFC, then trim, then lowercase.
//! 2. Refuse a name that is empty after the trim, has a character outside
//!    `[a-z0-9.:-]`, or is longer than 64 characters after normalisation.
//! 3. Refuse a request with more than 32 entries, counted before step 4.
//! 4. Collapse entries that normalise to the same name: one entry per distinct
//!    name, in first-occurrence order, carrying the first spelling sent.
//!
//! **NO UNDERSCORE.** ADR-1624: "No underscore is allowed." `tag.proto` and
//! `tagapi.proto` state `[a-z0-9.:-]` since proto v4.0.0, and `tag-db`'s CHECK
//! constraint and its backstop check refuse the same set. The plan's bracket
//! text `[a-z0-9._:-]` still lists one; the ruling's sentence wins.
//!
//! `tag-db` does not normalise. It refuses a name that is not already
//! normalised, so this module is the only place a spelling becomes a name.

use unicode_normalization::UnicodeNormalization as _;

/// The most entries a request may carry, counted before duplicates collapse.
pub const MAX_TAGS: usize = 32; // ADR-0569-EXCEPTION(CB): contract bound, not a knob — tagapi.proto states it.

/// The longest name, in characters, after normalisation.
pub const MAX_LEN: usize = 64; // ADR-0569-EXCEPTION(CB): contract bound, not a knob — ADR-1624 states it.

/// Why a request's names were refused. Each refusal is `INVALID_ARGUMENT` at
/// the RPC boundary, and each names the entry as the caller submitted it, cut
/// at [`ECHOED`] characters.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    #[error("at most {MAX_TAGS} tags may be sent in one request, counted before duplicates collapse, not {0}")]
    TooMany(usize),
    #[error("the tag {0:?} is empty after its white space is trimmed")]
    Empty(String),
    #[error("the tag {0:?} has a character outside [a-z0-9.:-] after normalisation (NFC, trim, lowercase); no underscore is allowed (ADR-1624)")]
    Charset(String),
    #[error("the tag {0:?} is longer than {MAX_LEN} characters after normalisation")]
    TooLong(String),
}

/// One distinct name of a request, with the first spelling that produced it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// The normalised name: what `tag-db` receives.
    pub name: String,
    /// The first spelling sent that normalises to `name`.
    pub submitted: String,
}

/// The most characters of a spelling a refusal echoes. A longer spelling is cut
/// and ends in `…`, so a huge tag cannot produce an oversized `grpc-message`.
pub const ECHOED: usize = MAX_LEN; // ADR-0569-EXCEPTION(CB): message bound, not a knob.

/// The spelling as a refusal shows it: whole when short, else cut at
/// [`ECHOED`] characters and marked with `…`.
fn shown(submitted: &str) -> String {
    match submitted.char_indices().nth(ECHOED) {
        None => submitted.to_string(),
        Some((cut, _)) => format!("{}…", &submitted[..cut]),
    }
}

/// Normalise one submitted spelling into a name, or refuse it.
pub fn normalise(submitted: &str) -> Result<String, Refusal> {
    let composed: String = submitted.nfc().collect();
    // `str::trim` removes every character with the Unicode White_Space
    // property, so a no-break space or a tab goes as well as an ASCII space.
    let name = composed.trim().to_lowercase();
    if name.is_empty() {
        return Err(Refusal::Empty(shown(submitted)));
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '.' | ':' | '-'))
    {
        return Err(Refusal::Charset(shown(submitted)));
    }
    if name.chars().count() > MAX_LEN {
        return Err(Refusal::TooLong(shown(submitted)));
    }
    Ok(name)
}

/// Normalise a request's list: the count first, then every entry, then the
/// collapse. One invalid entry refuses the whole request.
pub fn normalise_all(submitted: &[String]) -> Result<Vec<Entry>, Refusal> {
    if submitted.len() > MAX_TAGS {
        return Err(Refusal::TooMany(submitted.len()));
    }
    let mut entries: Vec<Entry> = Vec::with_capacity(submitted.len());
    for spelling in submitted {
        let name = normalise(spelling)?;
        if entries.iter().all(|e| e.name != name) {
            entries.push(Entry {
                name,
                submitted: spelling.clone(),
            });
        }
    }
    Ok(entries)
}
