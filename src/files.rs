//! Chunking and reassembly rules for files sent inside rooms.
//!
//! A file of `size` bytes is split into `ceil(size / CHUNK_SIZE)` chunks (at least one, so an
//! empty file is a single empty chunk). Each chunk becomes one p2panda operation. The
//! receiver stores chunks as they arrive and only delivers the message once every chunk is
//! present and the BLAKE3 hash of the concatenation matches the hash announced in the first
//! chunk, so a message never refers to a partial or corrupted file.
//!
//! Senders are untrusted room members, so the receiver checks every part on arrival (the
//! announcement is consistent and within the size limit, each chunk has exactly the length its
//! index implies) and bounds what it buffers per sender: at most [`MAX_PENDING_TRANSFERS`]
//! unfinished files and [`MAX_PENDING_BYTES`] of chunks, dropped after [`INCOMPLETE_TTL_MS`].

use thiserror::Error;

/// Bytes of file content per operation.
///
/// 256 KiB keeps each operation small enough to process and sync quickly (see the size
/// measurements in the README) while keeping per-operation overhead negligible.
pub const CHUNK_SIZE: usize = 256 * 1024;

/// Largest file atch will send.
///
/// Deliberately small: p2panda 0.8.2 keeps every encrypted message of a room inside one
/// serialized state blob that is rewritten on each operation (see README, "p2panda sharp
/// edges"), so every byte sent makes all later operations in that room slower.
pub const MAX_FILE_SIZE: u64 = 4 * 1024 * 1024;

/// Most chunks a file can have.
pub const MAX_CHUNKS: u32 = MAX_FILE_SIZE.div_ceil(CHUNK_SIZE as u64) as u32;

/// Unfinished files one sender may have buffered in one room.
pub const MAX_PENDING_TRANSFERS: u32 = 4;

/// Bytes of chunks one sender may have buffered in one room (enough for
/// [`MAX_PENDING_TRANSFERS`] files of maximum size).
pub const MAX_PENDING_BYTES: u64 = MAX_PENDING_TRANSFERS as u64 * MAX_FILE_SIZE;

/// Unfinished files (and chunks whose start never arrived) are dropped this long after their
/// last part arrived. A sender's log is synced in order, so a gap this long means the sender
/// stopped mid-file or the parts were never meant to form a file.
pub const INCOMPLETE_TTL_MS: u64 = 24 * 3600 * 1000;

/// Longest file name kept, in bytes.
const MAX_NAME_LEN: usize = 200;

/// A file was rejected.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum FileError {
    #[error("file is {size} bytes; the limit is {MAX_FILE_SIZE}")]
    TooLarge { size: u64 },
    #[error("file announces {expected} chunks but {actual} arrived")]
    ChunkCount { expected: u32, actual: usize },
    #[error("file announces {expected} bytes but chunks add up to {actual}")]
    Size { expected: u64, actual: u64 },
    #[error("file content does not match its announced BLAKE3 hash")]
    Hash,
    #[error("file announces {chunks} chunks for {size} bytes")]
    Inconsistent { size: u64, chunks: u32 },
    #[error("chunk {index} has {len} bytes, expected {expected:?}")]
    BadChunk {
        index: u32,
        len: usize,
        /// The length the index implies, if the index is valid at all.
        expected: Option<usize>,
    },
}

/// Number of chunks a file of `size` bytes is split into.
pub fn chunk_count(size: u64) -> u64 {
    size.div_ceil(CHUNK_SIZE as u64).max(1)
}

/// Checks the size limit and splits `data` into chunks (an empty file yields one empty chunk).
pub fn split(data: &[u8]) -> Result<Vec<&[u8]>, FileError> {
    let size = data.len() as u64;
    if size > MAX_FILE_SIZE {
        return Err(FileError::TooLarge { size });
    }
    if data.is_empty() {
        return Ok(vec![data]);
    }
    Ok(data.chunks(CHUNK_SIZE).collect())
}

/// What the first chunk announced about the whole file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Announced {
    pub size: u64,
    pub chunks: u32,
    pub blake3: [u8; 32],
}

impl Announced {
    /// Checks the size limit and that the chunk count matches the size.
    pub fn check(&self) -> Result<(), FileError> {
        if self.size > MAX_FILE_SIZE {
            return Err(FileError::TooLarge { size: self.size });
        }
        if u64::from(self.chunks) != chunk_count(self.size) {
            return Err(FileError::Inconsistent {
                size: self.size,
                chunks: self.chunks,
            });
        }
        Ok(())
    }

    /// The exact length of chunk `index`, or `None` if the file has no such chunk.
    pub fn chunk_len(&self, index: u32) -> Option<usize> {
        if index >= self.chunks {
            return None;
        }
        let start = u64::from(index) * CHUNK_SIZE as u64;
        let len = self.size.saturating_sub(start).min(CHUNK_SIZE as u64);
        usize::try_from(len).ok()
    }

    /// Checks that chunk `index` exists and has exactly the length it must have.
    pub fn check_chunk(&self, index: u32, len: usize) -> Result<(), FileError> {
        let expected = self.chunk_len(index);
        if expected == Some(len) {
            Ok(())
        } else {
            Err(FileError::BadChunk {
                index,
                len,
                expected,
            })
        }
    }
}

/// Checks a continuation chunk (sent as its own operation) before its file's start is known:
/// index 0 travels inside the start, so continuations have an index of at least 1, below
/// [`MAX_CHUNKS`], and are never empty or longer than [`CHUNK_SIZE`].
pub fn check_continuation(index: u32, len: usize) -> Result<(), FileError> {
    if (1..MAX_CHUNKS).contains(&index) && (1..=CHUNK_SIZE).contains(&len) {
        Ok(())
    } else {
        Err(FileError::BadChunk {
            index,
            len,
            expected: None,
        })
    }
}

/// Concatenates chunks (ordered by index) and verifies them against the announcement.
pub fn assemble(announced: &Announced, chunks: Vec<Vec<u8>>) -> Result<Vec<u8>, FileError> {
    announced.check()?;
    if chunks.len() != announced.chunks as usize {
        return Err(FileError::ChunkCount {
            expected: announced.chunks,
            actual: chunks.len(),
        });
    }
    let data = chunks.concat();
    if data.len() as u64 != announced.size {
        return Err(FileError::Size {
            expected: announced.size,
            actual: data.len() as u64,
        });
    }
    if *blake3::hash(&data).as_bytes() != announced.blake3 {
        return Err(FileError::Hash);
    }
    Ok(data)
}

/// Reduces a sender-supplied name to one safe path component.
///
/// Senders are untrusted: strip directories, refuse `.`/`..`, and replace control characters,
/// so `file save` without `--out` can never write outside the chosen directory.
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
    use super::*;

    fn announce(data: &[u8]) -> Announced {
        Announced {
            size: data.len() as u64,
            chunks: split(data).unwrap().len() as u32,
            blake3: *blake3::hash(data).as_bytes(),
        }
    }

    #[test]
    fn split_and_assemble_round_trip() {
        let data: Vec<u8> = (0..(CHUNK_SIZE * 2 + 17)).map(|i| i as u8).collect();
        let chunks = split(&data).unwrap();
        assert_eq!(chunks.len(), 3);
        let owned = chunks.iter().map(|c| c.to_vec()).collect();
        assert_eq!(assemble(&announce(&data), owned).unwrap(), data);
    }

    #[test]
    fn empty_file_is_one_empty_chunk() {
        let chunks = split(&[]).unwrap();
        assert_eq!(chunks, vec![&[] as &[u8]]);
        assert_eq!(
            assemble(&announce(&[]), vec![vec![]]).unwrap(),
            Vec::<u8>::new()
        );
    }

    #[test]
    fn rejects_oversized_files() {
        let data = vec![0u8; MAX_FILE_SIZE as usize + 1];
        assert!(matches!(split(&data), Err(FileError::TooLarge { .. })));
    }

    #[test]
    fn detects_missing_chunks_and_tampering() {
        let data = vec![1u8; CHUNK_SIZE + 5];
        let announced = announce(&data);
        let chunks: Vec<Vec<u8>> = split(&data).unwrap().iter().map(|c| c.to_vec()).collect();

        assert!(matches!(
            assemble(&announced, chunks[..1].to_vec()),
            Err(FileError::ChunkCount { .. })
        ));

        let mut tampered = chunks.clone();
        tampered[1][0] ^= 0xff;
        assert_eq!(assemble(&announced, tampered), Err(FileError::Hash));

        let mut short = chunks;
        short[1].pop();
        assert!(matches!(
            assemble(&announced, short),
            Err(FileError::Size { .. })
        ));
    }

    #[test]
    fn announcements_must_be_consistent_and_within_limits() {
        let data = vec![1u8; CHUNK_SIZE * 2 + 1];
        assert_eq!(announce(&data).check(), Ok(()));
        assert_eq!(announce(&[]).check(), Ok(()));
        let lying = Announced {
            chunks: 2,
            ..announce(&data)
        };
        assert!(matches!(lying.check(), Err(FileError::Inconsistent { .. })));
        let huge = Announced {
            size: MAX_FILE_SIZE + 1,
            chunks: MAX_CHUNKS + 1,
            blake3: [0; 32],
        };
        assert!(matches!(huge.check(), Err(FileError::TooLarge { .. })));
        assert_eq!(MAX_CHUNKS, 16);
    }

    #[test]
    fn chunks_must_have_the_exact_length_of_their_index() {
        let announced = announce(&vec![1u8; CHUNK_SIZE * 2 + 1]);
        assert_eq!(announced.check_chunk(0, CHUNK_SIZE), Ok(()));
        assert_eq!(announced.check_chunk(2, 1), Ok(()));
        assert!(
            announced.check_chunk(2, 2).is_err(),
            "longer than announced"
        );
        assert!(
            announced.check_chunk(1, 1).is_err(),
            "middle chunks are full"
        );
        assert!(
            announced.check_chunk(3, 1).is_err(),
            "beyond the last chunk"
        );
        assert_eq!(announce(&[]).check_chunk(0, 0), Ok(()));

        assert_eq!(check_continuation(1, CHUNK_SIZE), Ok(()));
        assert!(check_continuation(0, 10).is_err(), "index 0 is the start");
        assert!(check_continuation(MAX_CHUNKS, 10).is_err());
        assert!(check_continuation(1, 0).is_err());
        assert!(check_continuation(1, CHUNK_SIZE + 1).is_err());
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
