use std::fs::File;
use std::io::{self, Read};
use std::path::Path;

use sha2::{Digest, Sha256};

/// Size of the streaming read buffer: 1 MiB.
pub const HASH_CHUNK_SIZE: usize = 1024 * 1024;

/// Compute the SHA-256 of a local file as lowercase hex, reading in 1 MiB chunks.
///
/// `progress` is called after each chunk with `(bytes_hashed, total_size)`.
pub fn sha256_file(
    path: impl AsRef<Path>,
    mut progress: impl FnMut(u64, u64),
) -> io::Result<String> {
    let mut file = File::open(path)?;
    let total = file.metadata()?.len();
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; HASH_CHUNK_SIZE];
    let mut done: u64 = 0;

    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        done += read as u64;
        progress(done, total);
    }

    if done == 0 {
        progress(0, total);
    }

    Ok(format!("{:x}", hasher.finalize()))
}
