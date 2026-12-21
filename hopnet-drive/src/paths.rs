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
