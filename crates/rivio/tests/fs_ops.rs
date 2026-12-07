use std::{fs, io::Write, os::unix::fs::MetadataExt};

use rivio::fs as async_fs;

#[rivio::test(test = test_log::test)]
async fn test_rename() {
    let dir = tempfile::tempdir().unwrap();
    let old_path = dir.path().join("old_file");
    let new_path = dir.path().join("new_file");
    fs::File::create(&old_path)
        .unwrap()
        .write_all(b"content")
        .unwrap();

    async_fs::rename(&old_path, &new_path).await.unwrap();

    assert!(!old_path.exists());
    assert!(new_path.exists());
    assert_eq!(fs::read(&new_path).unwrap(), b"content");
}

#[rivio::test(test = test_log::test)]
async fn test_remove_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("file_to_delete");
    fs::File::create(&path).unwrap().write_all(b"data").unwrap();

    async_fs::remove_file(&path).await.unwrap();

    assert!(!path.exists());
}

#[rivio::test(test = test_log::test)]
async fn test_remove_dir() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dir_to_remove");
    fs::create_dir(&path).unwrap();

    async_fs::remove_dir(&path).await.unwrap();

    assert!(!path.exists());
}

#[rivio::test(test = test_log::test)]
async fn test_create_dir() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("new_directory");

    async_fs::create_dir(&path).await.unwrap();

    assert!(path.exists());
    assert!(fs::metadata(&path).unwrap().is_dir());
}

#[rivio::test(test = test_log::test)]
async fn test_create_dir_all() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a/b/c/d");

    async_fs::create_dir_all(&path).await.unwrap();

    assert!(path.exists());
    assert!(fs::metadata(&path).unwrap().is_dir());
}

#[rivio::test(test = test_log::test)]
async fn test_create_dir_all_existing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("existing");
    fs::create_dir(&path).unwrap();

    async_fs::create_dir_all(&path).await.unwrap();

    assert!(path.exists());
}

#[rivio::test(test = test_log::test)]
async fn test_symlink() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("target_file");
    let link = dir.path().join("symlink");
    fs::File::create(&target).unwrap();

    async_fs::symlink(&target, &link).await.unwrap();

    assert!(link.exists());
    assert!(fs::symlink_metadata(&link).unwrap().is_symlink());
    assert_eq!(fs::read_link(&link).unwrap(), target);
}

#[rivio::test(test = test_log::test)]
async fn test_hard_link() {
    let dir = tempfile::tempdir().unwrap();
    let original = dir.path().join("original");
    let link = dir.path().join("hardlink");
    fs::File::create(&original).unwrap();

    async_fs::hard_link(&original, &link).await.unwrap();

    assert!(link.exists());
    assert_eq!(
        fs::metadata(&original).unwrap().ino(),
        fs::metadata(&link).unwrap().ino()
    );
}

#[rivio::test(test = test_log::test)]
async fn test_exists_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("existing_file");
    fs::File::create(&path).unwrap();

    let result = async_fs::exists(&path).await.unwrap();

    assert!(result);
}

#[rivio::test(test = test_log::test)]
async fn test_exists_nonexistent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nonexistent");

    let result = async_fs::exists(&path).await.unwrap();

    assert!(!result);
}

#[rivio::test(test = test_log::test)]
async fn test_canonicalize_resolves_symlink() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("target_file");
    let link = dir.path().join("symlink");
    fs::File::create(&target).unwrap();
    std::os::unix::fs::symlink(&target, &link).unwrap();

    let result = async_fs::canonicalize(&link).unwrap();

    assert_eq!(result, fs::canonicalize(&target).unwrap());
}

#[rivio::test(test = test_log::test)]
async fn test_canonicalize_normalizes_dot_dot() {
    let dir = tempfile::tempdir().unwrap();
    let subdir = dir.path().join("a");
    fs::create_dir(&subdir).unwrap();
    let path_with_dotdot = subdir.join("../a");

    let result = async_fs::canonicalize(&path_with_dotdot).unwrap();

    assert_eq!(result, fs::canonicalize(&subdir).unwrap());
}

#[rivio::test(test = test_log::test)]
async fn test_canonicalize_error_on_nonexistent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nonexistent");

    let result = async_fs::canonicalize(&path);

    assert!(result.is_err());
}
