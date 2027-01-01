//! Deterministic path encryption (RFC-015): each segment through the user's
//! [`PathCipher`] (AES-SIV, hex), held by hopnet-crypto (RFC-028).

use crate::error::FileError;
use hopnet_crypto::PathCipher;

/// Encrypt a whole path segment by segment: `/a/b` becomes `/<hex>/<hex>`;
/// a path with no `/` is the root, `/`.
pub async fn encrypt_path(path: String, paths: &PathCipher) -> Result<String, FileError> {
    let mut output_path = String::new();

    let split_path = path.split('/').collect::<Vec<&str>>();
    if split_path.len() > 1 {
        for part in split_path {
            if !part.is_empty() {
                output_path += &encrypt_part(part, paths).await?;
            }
        }
    } else {
        output_path += "/";
    }

    tracing::debug!("Encrypted path: {}", output_path);

    Ok(output_path)
}

/// Encrypt one segment, with its leading `/`.
pub async fn encrypt_part(part: &str, paths: &PathCipher) -> Result<String, FileError> {
    // Hex, not base64, so a segment never contains `/`.
    let hex = paths
        .encrypt_segment(part)
        .map_err(|_| FileError::EncryptionError)?;
    Ok(format!("/{hex}"))
}

/// Decrypt a path made by [`encrypt_path`].
pub fn decrypt_path(enc_path: String, paths: &PathCipher) -> Result<String, FileError> {
    let mut output_path = String::new();

    let split_path = enc_path.split('/').collect::<Vec<&str>>();
    if split_path.len() > 1 {
        for part in split_path {
            if !part.is_empty() {
                output_path = output_path + "/" + &decrypt_part(part, paths)?;
            }
        }
    } else {
        output_path += "/"
    }

    Ok(output_path)
}

/// Decrypt one hex segment (without its leading `/`).
pub fn decrypt_part(part: &str, paths: &PathCipher) -> Result<String, FileError> {
    paths
        .decrypt_segment(part)
        .map_err(|_| FileError::EncryptionError)
}

/// Construct an encrypted path from parent path and filename segment.
///
/// Handles the edge cases around slash separators:
/// - encrypt_part() returns segments with leading "/" (e.g., "/abc123")
/// - Extracted segments from existing paths don't have leading "/" (e.g., "abc123")
/// - Root level paths need a leading "/"
///
/// # Arguments
/// * `parent_path` - The encrypted parent directory path (empty string for root)
/// * `filename_segment` - The encrypted filename (may or may not have leading "/")
pub fn build_encrypted_path(parent_path: &str, filename_segment: &str) -> String {
    if parent_path.is_empty() {
        // Root level - ensure leading slash
        if filename_segment.starts_with('/') {
            filename_segment.to_string()
        } else {
            format!("/{}", filename_segment)
        }
    } else if filename_segment.starts_with('/') {
        // Segment from encrypt_part already has slash - concatenate directly
        format!("{}{}", parent_path, filename_segment)
    } else {
        // Extracted segment without slash - add separator
        format!("{}/{}", parent_path, filename_segment)
    }
}

/// Longest name a client may give an item, in UTF-8 bytes: Linux's
/// NAME_MAX, and within the 255 UTF-16 units Windows and APFS allow.
pub const NAME_MAX: usize = 255;

/// Bytes AES-SIV adds to every encrypted segment (its synthetic IV).
const SIV_TAG_LEN: usize = 16;

/// Whether moving an item from `old_path` (None: a new item) to
/// `new_path` gives it a name over [`NAME_MAX`]. Judged on encrypted
/// paths so consensus can apply it: a segment is hex(tag ‖ name), so its
/// length fixes the name's. SIV is deterministic, so an unchanged name is
/// an unchanged segment, and an item keeping a long name made before the
/// limit (moved, or its content updated) is not refused.
pub fn sets_long_name(old_path: Option<&str>, new_path: &str) -> bool {
    let new_name = last_segment(new_path);
    new_name.len() > 2 * (NAME_MAX + SIV_TAG_LEN)
        && old_path.is_none_or(|old| last_segment(old) != new_name)
}

fn last_segment(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

#[cfg(test)]
mod name_limit_tests {
    use super::*;
    use hopnet_crypto::{Custody, UserCustody};

    fn cipher() -> PathCipher {
        UserCustody::from_keychain(&[7u8; 32])
            .path_cipher()
            .expect("a user custody has a path cipher")
    }

    async fn seg(name: &str, paths: &PathCipher) -> String {
        encrypt_part(name, paths).await.unwrap()
    }

    // Impact: consensus only ever sees encrypted paths, so the limit is
    // read off the ciphertext; an off-by-one in the tag arithmetic would
    // refuse legal names or admit illegal ones on every node at once.
    // Should: allow a new name of exactly NAME_MAX bytes and refuse one
    // byte more, counting UTF-8 bytes rather than characters.
    #[tokio::test]
    async fn new_names_are_limited_to_name_max_bytes() {
        let paths = cipher();
        let dir = seg("dir", &paths).await;
        let at_max = seg(&"a".repeat(NAME_MAX), &paths).await;
        let over = seg(&"a".repeat(NAME_MAX + 1), &paths).await;
        // 128 two-byte characters: 128 chars, 256 bytes.
        let wide = seg(&"é".repeat(128), &paths).await;

        assert!(!sets_long_name(None, &format!("{dir}{at_max}")));
        assert!(sets_long_name(None, &format!("{dir}{over}")));
        assert!(sets_long_name(None, &format!("{dir}{wide}")));
    }

    // Should: refuse renaming an item to a long name.
    // Should not: refuse moving or updating an item that keeps a long name
    // it already had, nor judge its parent folders' names.
    #[tokio::test]
    async fn only_a_changed_name_is_judged() {
        let paths = cipher();
        let dir = seg("dir", &paths).await;
        let short = seg("short", &paths).await;
        let long = seg(&"b".repeat(NAME_MAX + 10), &paths).await;

        assert!(sets_long_name(Some(&short), &long));
        assert!(!sets_long_name(Some(&long), &format!("{dir}{long}")));
        assert!(!sets_long_name(Some(&long), &long));
        assert!(!sets_long_name(None, &format!("{long}{short}")));
    }
}
