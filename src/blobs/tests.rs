//! Two blob stores with their endpoints on localhost, no relay.

use std::time::Instant;

use super::*;

async fn blobs(dir: &tempfile::TempDir) -> Blobs {
    Blobs::spawn(
        &dir.path().join("blobs"),
        &dir.path().join("blobs.key"),
        &[],
    )
    .await
    .unwrap()
}

async fn read_all(blobs: &Blobs, blob: BlobId) -> Vec<u8> {
    use tokio::io::AsyncReadExt;
    let mut data = Vec::new();
    blobs.reader(blob).read_to_end(&mut data).await.unwrap();
    data
}

fn chunks(data: &[u8]) -> impl Stream<Item = io::Result<Bytes>> + Send + 'static {
    let parts: Vec<_> = data
        .chunks(10_000)
        .map(|c| Ok(Bytes::copy_from_slice(c)))
        .collect();
    futures::stream::iter(parts)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_blob_is_fetched_directly_from_its_provider() {
    let (dir_a, dir_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = (blobs(&dir_a).await, blobs(&dir_b).await);
    let data: Vec<u8> = (0..300_000u32).map(|i| i as u8).collect();
    let blob = a.add(chunks(&data)).await.unwrap();
    assert_eq!(blob.as_bytes(), blake3::hash(&data).as_bytes());
    assert!(a.has(blob).await.unwrap() && !b.has(blob).await.unwrap());

    let provider = a.provider();
    assert!(!provider.addrs.is_empty(), "{provider:?}");
    assert!(matches!(
        b.fetch(blob, data.len() as u64 - 1, &provider).await,
        Err(BlobsError::WrongSize { .. })
    ));
    b.fetch(blob, data.len() as u64, &provider).await.unwrap();
    assert_eq!(read_all(&b, blob).await, data);

    // A provider that went away is unreachable (quickly, not after a long transfer timeout).
    a.shutdown().await;
    let other = BlobId::from_bytes(*blake3::hash(b"other").as_bytes());
    let started = Instant::now();
    let err = b.fetch(other, 5, &provider).await.unwrap_err();
    assert!(matches!(err, BlobsError::Unreachable(_)), "{err}");
    assert!(started.elapsed() <= CONNECT_TIMEOUT + Duration::from_secs(2));
}

/// A blob larger than offered is refused, and retrying never stores more than the offered size
/// of it (rounded up to a chunk).
#[tokio::test(flavor = "multi_thread")]
async fn a_blob_larger_than_offered_is_never_stored_beyond_the_offer() {
    let (dir_a, dir_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = (blobs(&dir_a).await, blobs(&dir_b).await);
    let data: Vec<u8> = (0..300_000u32).map(|i| i as u8).collect();
    let blob = a.add(chunks(&data)).await.unwrap();
    let offered = 10_000;
    for _ in 0..3 {
        assert!(b.fetch(blob, offered, &a.provider()).await.is_err());
    }
    let stored = b.store.observe(hash(blob)).await.unwrap().ranges;
    assert!(!stored.is_empty());
    assert!(
        (stored.clone() - &ChunkRanges::bytes(..offered)).is_empty(),
        "{stored:?}"
    );
    assert!(!b.has(blob).await.unwrap());
}
