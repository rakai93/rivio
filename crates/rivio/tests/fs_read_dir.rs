use std::{collections::HashSet, fs, os::unix::fs as unix_fs};

use futures_util::StreamExt;
use rivio::fs::{self as async_fs, FileType};

#[rivio::test(test = test_log::test)]
async fn test_read_dir_lists_files() {
    let dir = tempfile::tempdir().unwrap();
    fs::File::create(dir.path().join("alpha.txt")).unwrap();
    fs::File::create(dir.path().join("beta.txt")).unwrap();
    fs::create_dir(dir.path().join("subdir")).unwrap();

    let mut entries = async_fs::read_dir(dir.path()).await.unwrap();
    let mut names: HashSet<String> = HashSet::new();
    while let Some(entry) = entries.next().await {
        let entry = entry.unwrap();
        names.insert(entry.file_name().to_string_lossy().into_owned());
    }

    assert!(names.contains("alpha.txt"), "missing alpha.txt: {names:?}");
    assert!(names.contains("beta.txt"), "missing beta.txt: {names:?}");
    assert!(names.contains("subdir"), "missing subdir: {names:?}");
}

#[rivio::test(test = test_log::test)]
async fn test_read_dir_skips_dot_entries() {
    let dir = tempfile::tempdir().unwrap();
    fs::File::create(dir.path().join("file")).unwrap();

    let mut entries = async_fs::read_dir(dir.path()).await.unwrap();
    while let Some(entry) = entries.next().await {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().into_owned();
        assert_ne!(name, ".", "`.` should be skipped");
        assert_ne!(name, "..", "`..` should be skipped");
    }
}

#[rivio::test(test = test_log::test)]
async fn test_read_dir_file_types() {
    let dir = tempfile::tempdir().unwrap();
    fs::File::create(dir.path().join("regular")).unwrap();
    fs::create_dir(dir.path().join("directory")).unwrap();
    unix_fs::symlink("regular", dir.path().join("link")).unwrap();

    let mut entries = async_fs::read_dir(dir.path()).await.unwrap();
    let mut types: Vec<(String, FileType)> = Vec::new();
    while let Some(entry) = entries.next().await {
        let entry = entry.unwrap();
        types.push((
            entry.file_name().to_string_lossy().into_owned(),
            entry.file_type(),
        ));
    }

    let find_type = |name: &str| types.iter().find(|(n, _)| n == name).map(|(_, t)| *t);
    assert_eq!(find_type("regular"), Some(FileType::Regular));
    assert_eq!(find_type("directory"), Some(FileType::Directory));
    assert_eq!(find_type("link"), Some(FileType::Symlink));
}

#[rivio::test(test = test_log::test)]
async fn test_read_dir_empty_directory() {
    let dir = tempfile::tempdir().unwrap();

    let mut entries = async_fs::read_dir(dir.path()).await.unwrap();
    let next = entries.next().await;
    assert!(next.is_none(), "empty directory should yield no entries");
}

#[rivio::test(test = test_log::test)]
async fn test_read_dir_nonexistent_path_returns_error() {
    let result = async_fs::read_dir("/nonexistent/path/that/does/not/exist").await;
    assert!(result.is_err(), "nonexistent path should return an error");
}

#[rivio::test(test = test_log::test)]
async fn test_read_dir_entry_path() {
    let dir = tempfile::tempdir().unwrap();
    fs::File::create(dir.path().join("example")).unwrap();

    let mut entries = async_fs::read_dir(dir.path()).await.unwrap();
    let entry = entries.next().await.unwrap().unwrap();
    assert_eq!(entry.path(), dir.path().join("example"));
}

#[rivio::test(test = test_log::test)]
async fn test_read_dir_entry_inode_nonzero() {
    let dir = tempfile::tempdir().unwrap();
    fs::File::create(dir.path().join("file")).unwrap();

    let mut entries = async_fs::read_dir(dir.path()).await.unwrap();
    let entry = entries.next().await.unwrap().unwrap();
    assert_ne!(entry.inode(), 0, "inode should be a real nonzero value");
}
