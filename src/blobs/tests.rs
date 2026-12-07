//! Two blobs endpoints on localhost, no relay: one offers files, the other fetches them.

use std::time::Instant as StdInstant;

use super::*;

const MARKER: &[u8] = b"atch-blobs-test-marker";

async fn blobs(dir: &tempfile::TempDir) -> Blobs {
    Blobs::spawn(
        &dir.path().join("blobs"),
        &dir.path().join("blobs.key"),
        &[],
    )
    .await
    .unwrap()
}

/// Content that contains [`MARKER`] in every 16 KiB chunk group, so any stored chunk shows.
fn content(len: usize) -> Vec<u8> {
    let mut data: Vec<u8> = (0..len).map(|i| (i * 31 % 251) as u8).collect();
    for start in (0..len.saturating_sub(MARKER.len())).step_by(8 * 1024) {
        data[start..start + MARKER.len()].copy_from_slice(MARKER);
    }
    data
}

fn file_with(dir: &tempfile::TempDir, data: &[u8]) -> PathBuf {
    let path = dir.path().join("report.bin");
    std::fs::write(&path, data).unwrap();
    path
}

fn soon() -> Instant {
    Instant::now() + Duration::from_secs(30)
}

/// Whether any file under `dir` contains `needle`.
fn contains(dir: &Path, needle: &[u8]) -> bool {
    std::fs::read_dir(dir).unwrap().any(|entry| {
        let path = entry.unwrap().path();
        if path.is_dir() {
            return contains(&path, needle);
        }
        let data = std::fs::read(&path).unwrap_or_default();
        data.windows(needle.len()).any(|window| window == needle)
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_is_served_from_where_it_is_and_fetched_into_a_writer() {
    let (dir_a, dir_b, files) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let (a, b) = (blobs(&dir_a).await, blobs(&dir_b).await);
    for len in [0, 1, 1024, 300_000, 3 << 20] {
        let data = content(len);
        let (blob, size) = a.offer(&file_with(&files, &data)).await.unwrap();
        assert_eq!(blob.as_bytes(), blake3::hash(&data).as_bytes());
        assert_eq!(size, len as u64);

        let mut fetched = Vec::new();
        b.fetch(blob, size, &a.provider(), &mut fetched, soon())
            .await
            .unwrap();
        assert!(fetched == data, "{len} bytes");
    }
    // Only references: neither side stored any of the content, and the receiver no store.
    assert!(!contains(dir_a.path(), MARKER));
    assert!(!contains(dir_b.path(), MARKER));
    assert!(!dir_b.path().join("blobs").exists());

    // An offer whose size is not the file's is refused before anything is written.
    let data = content(100_000);
    let (blob, size) = a.offer(&file_with(&files, &data)).await.unwrap();
    let mut fetched = Vec::new();
    let err = b
        .fetch(blob, size - 1, &a.provider(), &mut fetched, soon())
        .await
        .unwrap_err();
    assert!(matches!(err, BlobsError::WrongSize { .. }), "{err}");
    assert!(fetched.is_empty());
}

/// A file changed or deleted after it was offered cannot be fetched as offered.
#[tokio::test(flavor = "multi_thread")]
async fn a_changed_or_deleted_file_fails_the_fetch() {
    let (dir_a, dir_b, files) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let (a, b) = (blobs(&dir_a).await, blobs(&dir_b).await);
    let data = content(200_000);
    let path = file_with(&files, &data);
    let (blob, size) = a.offer(&path).await.unwrap();

    let mut changed = data.clone();
    changed[150_000] ^= 1;
    std::fs::write(&path, &changed).unwrap();
    let mut fetched = Vec::new();
    let err = b
        .fetch(blob, size, &a.provider(), &mut fetched, soon())
        .await
        .unwrap_err();
    assert!(matches!(err, BlobsError::Transfer(_)), "{err}");
    assert!(
        fetched.len() < data.len() && data.starts_with(&fetched),
        "only a verified prefix was written"
    );

    // Deleted, also after it was served once.
    std::fs::write(&path, &data).unwrap();
    let (blob, size) = a.offer(&path).await.unwrap();
    b.fetch(blob, size, &a.provider(), &mut Vec::new(), soon())
        .await
        .unwrap();
    std::fs::remove_file(&path).unwrap();
    let err = b
        .fetch(blob, size, &a.provider(), &mut Vec::new(), soon())
        .await
        .unwrap_err();
    assert!(matches!(err, BlobsError::Transfer(_)), "{err}");
}

/// Offers survive a restart of the provider; a provider that is gone is unreachable quickly,
/// and never later than the caller's deadline.
#[tokio::test(flavor = "multi_thread")]
async fn offers_survive_a_restart_and_a_missing_provider_fails_fast() {
    let (dir_a, dir_b, files) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let b = blobs(&dir_b).await;
    let data = content(50_000);
    let a = blobs(&dir_a).await;
    let (blob, size) = a.offer(&file_with(&files, &data)).await.unwrap();
    let provider = a.provider();
    a.shutdown().await;
    drop(a);

    let started = StdInstant::now();
    let err = b
        .fetch(blob, size, &provider, &mut Vec::new(), soon())
        .await
        .unwrap_err();
    assert!(matches!(err, BlobsError::Unreachable(_)), "{err}");
    assert!(started.elapsed() <= CONNECT_TIMEOUT + Duration::from_secs(2));
    let started = StdInstant::now();
    let deadline = Instant::now() + Duration::from_secs(1);
    let err = b
        .fetch(blob, size, &provider, &mut Vec::new(), deadline)
        .await
        .unwrap_err();
    assert!(matches!(err, BlobsError::Unreachable(_)), "{err}");
    assert!(started.elapsed() <= Duration::from_secs(3));

    let a = blobs(&dir_a).await;
    let mut fetched = Vec::new();
    b.fetch(blob, size, &provider, &mut fetched, soon())
        .await
        .unwrap();
    assert!(fetched == data);
    a.shutdown().await;
}
