//! Files: the encrypted form their content travels and is stored in, and file name rules.
//!
//! A file is encrypted under a fresh random 32-byte key (one key per file, never reused) with
//! the STREAM construction (Hoang, Reyhanitabar, Rogaway, Vizár 2015) over ChaCha20-Poly1305:
//! the plaintext is cut into [`SEGMENT`]-byte segments (the last one shorter, possibly empty),
//! and segment `i` is sealed under the nonce `0⁷ ‖ i (32-bit big-endian) ‖ last`, where `last`
//! is 1 only for the final segment. Every segment thus authenticates its position and whether
//! it ends the file, so reordering, truncation (also at a segment boundary) and appended data are
//! all detected. An empty file is one empty final segment.
//!
//! Encryption and decryption stream (one segment in memory at a time). The ciphertext is a blob
//! (see [`crate::blobs`]); the key and the plaintext size travel only inside the encrypted room
//! message that offers the file.

use std::io;

use bytes::Bytes;
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use futures::Stream;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Plaintext bytes per segment.
pub const SEGMENT: usize = 64 * 1024;

/// Largest file: segment indexes are 32 bits in the nonce (about 256 TiB; it also keeps sizes
/// well inside SQLite's signed 64-bit integers).
pub const MAX_SIZE: u64 = u32::MAX as u64 * SEGMENT as u64;

/// Authentication tag bytes per segment.
const TAG: usize = 16;

/// Associated data of every segment.
const AAD: &[u8] = b"atch 2026-12 file v1";

/// Longest file name kept, in bytes.
const MAX_NAME_LEN: usize = 200;

/// File content could not be encrypted or decrypted.
#[derive(Debug, Error)]
pub enum FileError {
    #[error("file is too large")]
    TooLarge,
    #[error("file changed while it was being read")]
    Changed,
    #[error("file content ends early")]
    Truncated,
    #[error("file content does not authenticate (corrupted, or not the offered file)")]
    Corrupt,
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// Length of the ciphertext of a `size`-byte file; [`FileError::TooLarge`] beyond [`MAX_SIZE`].
pub fn ciphertext_len(size: u64) -> Result<u64, FileError> {
    if size > MAX_SIZE {
        return Err(FileError::TooLarge);
    }
    segments(size)
        .checked_mul(TAG as u64)
        .and_then(|tags| tags.checked_add(size))
        .ok_or(FileError::TooLarge)
}

fn segments(size: u64) -> u64 {
    size.div_ceil(SEGMENT as u64).max(1)
}

/// Encrypts the `size` bytes `plaintext` yields, as a stream of ciphertext segments. The stream
/// fails with [`FileError::Changed`] (as an I/O error) if `plaintext` is shorter or longer.
pub fn encrypt(
    key: [u8; 32],
    size: u64,
    plaintext: impl AsyncRead + Send + Unpin + 'static,
) -> Result<impl Stream<Item = io::Result<Bytes>> + Send + 'static, FileError> {
    ciphertext_len(size)?;
    let count = segments(size);
    let state = (cipher(&key), plaintext, 0u64);
    Ok(futures::stream::try_unfold(
        state,
        move |(cipher, mut plaintext, index)| async move {
            if index == count {
                // Anything left means the file grew while we read it.
                return match plaintext.read(&mut [0; 1]).await? {
                    0 => Ok(None),
                    _ => Err(io::Error::other(FileError::Changed)),
                };
            }
            let mut segment = vec![0; segment_len(size, index)];
            plaintext
                .read_exact(&mut segment)
                .await
                .map_err(|err| match err.kind() {
                    io::ErrorKind::UnexpectedEof => io::Error::other(FileError::Changed),
                    _ => err,
                })?;
            let sealed = cipher
                .encrypt(&nonce(index, index + 1 == count), payload(&segment))
                .map_err(|_| io::Error::other("cannot encrypt a file segment"))?;
            Ok(Some((Bytes::from(sealed), (cipher, plaintext, index + 1))))
        },
    ))
}

/// Decrypts the ciphertext of a `size`-byte file from `ciphertext` into `plaintext`. Fails
/// without writing the offending segment if anything does not authenticate; the caller must
/// discard what was written.
pub async fn decrypt(
    key: [u8; 32],
    size: u64,
    mut ciphertext: impl AsyncRead + Unpin,
    mut plaintext: impl AsyncWrite + Unpin,
) -> Result<(), FileError> {
    ciphertext_len(size)?;
    let count = segments(size);
    let cipher = cipher(&key);
    let mut sealed = Vec::with_capacity(SEGMENT + TAG);
    for index in 0..count {
        sealed.resize(segment_len(size, index) + TAG, 0);
        ciphertext
            .read_exact(&mut sealed)
            .await
            .map_err(|err| match err.kind() {
                io::ErrorKind::UnexpectedEof => FileError::Truncated,
                _ => FileError::Io(err),
            })?;
        let segment = cipher
            .decrypt(&nonce(index, index + 1 == count), payload(&sealed))
            .map_err(|_| FileError::Corrupt)?;
        plaintext.write_all(&segment).await?;
    }
    if ciphertext.read(&mut [0; 1]).await? != 0 {
        return Err(FileError::Corrupt);
    }
    plaintext.flush().await?;
    Ok(())
}

/// Plaintext length of segment `index` of a `size`-byte file.
fn segment_len(size: u64, index: u64) -> usize {
    let start = index * SEGMENT as u64;
    size.saturating_sub(start).min(SEGMENT as u64) as usize
}

fn cipher(key: &[u8; 32]) -> ChaCha20Poly1305 {
    ChaCha20Poly1305::new(&Key::from(*key))
}

fn nonce(index: u64, last: bool) -> Nonce {
    let mut nonce = [0; 12];
    // `index` fits: callers check the size against `MAX_SIZE`.
    nonce[7..11].copy_from_slice(&(index as u32).to_be_bytes());
    nonce[11] = u8::from(last);
    Nonce::from(nonce)
}

fn payload(msg: &[u8]) -> Payload<'_, '_> {
    Payload { msg, aad: AAD }
}

/// Reduces a sender-supplied name to one safe path component.
///
/// Senders are untrusted: strip directories, refuse `.`/`..`, and replace control characters,
/// so `file save` into a directory can never write outside it.
pub fn sanitize_name(name: &str) -> String {
    let base = name.rsplit(['/', '\\']).next().unwrap_or_default();
    let mut clean: String = base
        .chars()
        .map(|c| if c.is_control() { '_' } else { c })
        .collect();
    if clean.len() > MAX_NAME_LEN {
        let mut cut = MAX_NAME_LEN;
        while !clean.is_char_boundary(cut) {
            cut -= 1;
        }
        clean.truncate(cut);
    }
    if clean.is_empty() || clean == "." || clean == ".." {
        return "file".to_owned();
    }
    clean
}

#[cfg(test)]
mod tests {
    use futures::TryStreamExt;

    use super::*;

    const KEY: [u8; 32] = [7; 32];

    fn content(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i * 31 % 251) as u8).collect()
    }

    async fn seal(key: [u8; 32], data: &[u8]) -> Vec<u8> {
        let stream = encrypt(key, data.len() as u64, io::Cursor::new(data.to_vec())).unwrap();
        let parts: Vec<Bytes> = stream.try_collect().await.unwrap();
        parts.concat()
    }

    async fn open(key: [u8; 32], size: u64, ciphertext: &[u8]) -> Result<Vec<u8>, FileError> {
        let mut out = Vec::new();
        decrypt(key, size, ciphertext, &mut out).await?;
        Ok(out)
    }

    #[tokio::test]
    async fn round_trips_at_every_interesting_size() {
        for len in [
            0,
            1,
            SEGMENT - 1,
            SEGMENT,
            SEGMENT + 1,
            3 * SEGMENT,
            3 * SEGMENT + 17,
        ] {
            let data = content(len);
            let sealed = seal(KEY, &data).await;
            let expected = ciphertext_len(len as u64).unwrap();
            assert_eq!(sealed.len() as u64, expected, "len {len}");
            assert_eq!(open(KEY, len as u64, &sealed).await.unwrap(), data);
        }
        assert_eq!(
            ciphertext_len(0).unwrap(),
            TAG as u64,
            "an empty file is one empty segment"
        );
        assert_eq!(
            ciphertext_len(SEGMENT as u64).unwrap(),
            (SEGMENT + TAG) as u64
        );
    }

    #[test]
    fn sizes_beyond_the_segment_counter_are_refused() {
        let largest = ciphertext_len(MAX_SIZE).unwrap();
        assert_eq!(largest, MAX_SIZE + u64::from(u32::MAX) * TAG as u64);
        assert!(i64::try_from(largest).is_ok());
        for size in [MAX_SIZE + 1, u64::MAX] {
            assert!(matches!(ciphertext_len(size), Err(FileError::TooLarge)));
            assert!(matches!(
                encrypt(KEY, size, io::Cursor::new(Vec::new())),
                Err(FileError::TooLarge)
            ));
        }
    }

    #[tokio::test]
    async fn truncation_is_detected_also_at_a_segment_boundary() {
        let data = content(3 * SEGMENT);
        let sealed = seal(KEY, &data).await;
        let two_segments = 2 * (SEGMENT + TAG);
        assert!(matches!(
            open(KEY, data.len() as u64, &sealed[..two_segments]).await,
            Err(FileError::Truncated)
        ));
        assert!(matches!(
            open(KEY, data.len() as u64, &sealed[..sealed.len() - 1]).await,
            Err(FileError::Truncated)
        ));
        // Claiming the file ends after two segments does not work either: the second segment
        // was not sealed as the last one.
        assert!(matches!(
            open(KEY, 2 * SEGMENT as u64, &sealed[..two_segments]).await,
            Err(FileError::Corrupt)
        ));
        // Nor does appending data.
        let mut extended = sealed.clone();
        extended.push(0);
        assert!(matches!(
            open(KEY, data.len() as u64, &extended).await,
            Err(FileError::Corrupt)
        ));
    }

    #[tokio::test]
    async fn tampering_and_reordering_are_detected() {
        let data = content(2 * SEGMENT);
        let sealed = seal(KEY, &data).await;
        let mut flipped = sealed.clone();
        flipped[SEGMENT + TAG + 5] ^= 1;
        assert!(matches!(
            open(KEY, data.len() as u64, &flipped).await,
            Err(FileError::Corrupt)
        ));
        let (first, second) = sealed.split_at(SEGMENT + TAG);
        let swapped = [second, first].concat();
        assert!(matches!(
            open(KEY, data.len() as u64, &swapped).await,
            Err(FileError::Corrupt)
        ));
    }

    #[tokio::test]
    async fn the_wrong_key_opens_nothing() {
        let sealed = seal(KEY, &content(10)).await;
        assert!(matches!(
            open([8; 32], 10, &sealed).await,
            Err(FileError::Corrupt)
        ));
        let empty = seal(KEY, &[]).await;
        assert!(matches!(
            open([8; 32], 0, &empty).await,
            Err(FileError::Corrupt)
        ));
    }

    #[tokio::test]
    async fn a_file_that_changes_while_read_fails_the_stream() {
        for (claimed, actual) in [(10, 5), (10, 11)] {
            let stream = encrypt(KEY, claimed, io::Cursor::new(content(actual))).unwrap();
            let result: io::Result<Vec<Bytes>> = stream.try_collect().await;
            assert!(result.is_err(), "claimed {claimed}, actual {actual}");
        }
    }

    #[test]
    fn sanitizes_names() {
        assert_eq!(sanitize_name("report.pdf"), "report.pdf");
        assert_eq!(sanitize_name("../../etc/passwd"), "passwd");
        assert_eq!(sanitize_name("C:\\x\\y.txt"), "y.txt");
        assert_eq!(sanitize_name(".."), "file");
        assert_eq!(sanitize_name("dir/"), "file");
        assert_eq!(sanitize_name("a\nb"), "a_b");
        assert_eq!(sanitize_name(&"é".repeat(300)).len(), 200);
    }
}
