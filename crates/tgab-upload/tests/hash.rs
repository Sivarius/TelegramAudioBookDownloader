use std::fs;
use std::io;

use tgab_upload::hash::{HASH_CHUNK_SIZE, sha256_file};

#[test]
fn hash_known_vector_abc() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("abc.txt");
    fs::write(&path, b"abc").unwrap();

    let digest = sha256_file(&path, |_, _| {}).unwrap();

    assert_eq!(
        digest,
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

#[test]
fn hash_empty_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("empty.bin");
    fs::write(&path, b"").unwrap();

    let digest = sha256_file(&path, |_, _| {}).unwrap();

    assert_eq!(
        digest,
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
}

#[test]
fn hash_five_mib_in_chunks() {
    assert_eq!(HASH_CHUNK_SIZE, 1024 * 1024);
    let len = 5 * 1024 * 1024;
    let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("five.bin");
    fs::write(&path, &data).unwrap();

    let mut calls: Vec<(u64, u64)> = Vec::new();
    let digest = sha256_file(&path, |done, total| calls.push((done, total))).unwrap();

    // Lowercase hex, 64 chars — same format as `sha256sum`.
    assert_eq!(digest.len(), 64);
    assert!(
        digest
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    );
    assert_eq!(
        digest,
        "16b632f11cf950dda67dc4c184a3f9e0aa1ffa4c18927bb8977e7da97ca25bca"
    );

    // Progress is reported as (bytes hashed so far, total size).
    assert_eq!(calls.last().copied(), Some((len as u64, len as u64)));
    assert!(
        calls.len() >= 5,
        "expected per-chunk progress, got {calls:?}"
    );
    assert!(calls.windows(2).all(|w| w[0].0 < w[1].0));
    assert!(calls.iter().all(|&(_, total)| total == len as u64));
}

#[test]
fn hash_missing_file_errors() {
    let dir = tempfile::tempdir().unwrap();
    let err = sha256_file(dir.path().join("nope.bin"), |_, _| {}).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotFound);
}
