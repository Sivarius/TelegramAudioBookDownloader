//! Repository tests for the `remote_listing_cache` table (`ListingCacheRepo`).

use tgab_store::listing_cache_repo::{CacheEntry, ListingCacheRepo};
use tgab_store::test_support::TestDb;

fn entry(name: &str, path: &str, item_type: &str, size: &str) -> CacheEntry {
    CacheEntry {
        name: name.to_owned(),
        path: path.to_owned(),
        item_type: Some(item_type.to_owned()),
        item_size: Some(size.to_owned()),
    }
}

#[tokio::test]
async fn replace_removes_stale_names_and_keeps_new_ones() {
    let test_db = TestDb::new().await;
    let repo = ListingCacheRepo::new(test_db.db());

    repo.replace_for(
        "@test",
        "FTPS",
        &[
            entry("a.mp3", "/remote/a.mp3", "file", "100"),
            entry("b.mp3", "/remote/b.mp3", "file", "200"),
        ],
    )
    .await
    .expect("initial replace_for");

    let first = repo.list("@test", "FTPS").await.expect("initial list");
    let names: Vec<&str> = first.iter().map(|row| row.file_name.as_str()).collect();
    assert_eq!(names, vec!["a.mp3", "b.mp3"]);

    // Second replace drops b.mp3 (stale) and adds c.mp3.
    repo.replace_for(
        "@test",
        "FTPS",
        &[
            entry("a.mp3", "/remote/a-updated.mp3", "file", "101"),
            entry("c.mp3", "/remote/c.mp3", "file", "300"),
        ],
    )
    .await
    .expect("second replace_for");

    let rows = repo
        .list("@test", "FTPS")
        .await
        .expect("list after replace");
    let names: Vec<&str> = rows.iter().map(|row| row.file_name.as_str()).collect();
    assert_eq!(names, vec!["a.mp3", "c.mp3"], "stale name b.mp3 removed");
    assert_eq!(
        rows[0].remote_path, "/remote/a-updated.mp3",
        "existing name is refreshed"
    );
    assert_eq!(rows[0].item_size.as_deref(), Some("101"));
    assert_eq!(rows[1].remote_path, "/remote/c.mp3");

    // Replacing with an empty listing clears the transport's cache.
    repo.replace_for("@test", "FTPS", &[])
        .await
        .expect("empty replace_for");
    assert!(
        repo.list("@test", "FTPS")
            .await
            .expect("empty list")
            .is_empty()
    );
}

#[tokio::test]
async fn replace_does_not_touch_other_transports_or_channels() {
    let test_db = TestDb::new().await;
    let repo = ListingCacheRepo::new(test_db.db());

    repo.replace_for(
        "@test",
        "FTPS",
        &[entry("a.mp3", "/ftps/a.mp3", "file", "1")],
    )
    .await
    .expect("ftps replace");
    repo.replace_for(
        "@test",
        "SFTP",
        &[entry("b.mp3", "/sftp/b.mp3", "file", "2")],
    )
    .await
    .expect("sftp replace");
    repo.replace_for("@other", "FTPS", &[entry("c.mp3", "/o/c.mp3", "file", "3")])
        .await
        .expect("other channel replace");

    // Replacing FTPS for @test must leave SFTP and @other intact.
    repo.replace_for(
        "@test",
        "FTPS",
        &[entry("d.mp3", "/ftps/d.mp3", "file", "4")],
    )
    .await
    .expect("second ftps replace");

    let ftps = repo.list("@test", "FTPS").await.expect("ftps list");
    let names: Vec<&str> = ftps.iter().map(|row| row.file_name.as_str()).collect();
    assert_eq!(names, vec!["d.mp3"]);

    let sftp = repo.list("@test", "SFTP").await.expect("sftp list");
    let names: Vec<&str> = sftp.iter().map(|row| row.file_name.as_str()).collect();
    assert_eq!(names, vec!["b.mp3"], "other transport untouched");

    let other = repo.list("@other", "FTPS").await.expect("other list");
    let names: Vec<&str> = other.iter().map(|row| row.file_name.as_str()).collect();
    assert_eq!(names, vec!["c.mp3"], "other channel untouched");
}

#[tokio::test]
async fn replace_normalizes_transport_and_skips_incomplete_entries() {
    let test_db = TestDb::new().await;
    let repo = ListingCacheRepo::new(test_db.db());

    repo.replace_for(
        "  @test  ",
        " ftps ",
        &[
            entry("ok.mp3", "/r/ok.mp3", "file", "5"),
            entry("", "/r/no-name.mp3", "file", "5"),
            entry("no-path.mp3", "   ", "file", "5"),
        ],
    )
    .await
    .expect("replace_for with incomplete entries");

    let rows = repo.list("@test", "FTPS").await.expect("canonical list");
    let names: Vec<&str> = rows.iter().map(|row| row.file_name.as_str()).collect();
    assert_eq!(
        names,
        vec!["ok.mp3"],
        "entries without name or path are skipped"
    );
    assert_eq!(rows[0].channel_ref, "@test");
    assert_eq!(rows[0].transport, "FTPS");

    assert!(
        repo.list("", "FTPS")
            .await
            .expect("blank ref list")
            .is_empty(),
        "blank channel_ref lists nothing"
    );
}
