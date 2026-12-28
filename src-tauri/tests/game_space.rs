use tia_launcher::game::space;
#[test]
fn disk_preflight_checks_the_destination_volume_without_writing_files() {
 let root=tempfile::tempdir().unwrap();
 let missing=root.path().join("not-created/child");
 let free=space::available(&missing).unwrap();assert!(free>0);
 assert!(space::ensure_available(&missing,1).is_ok());
 assert!(space::ensure_available(&missing,u64::MAX).unwrap_err().to_string().contains("Not enough free space"));
 assert!(!root.path().join("not-created").exists());
}
#[test]
fn installation_budget_accounts_for_existing_files_and_partial_downloads() {
 use tia_launcher::{manifest::ManifestFile,game::model::Package};
 let root=tempfile::tempdir().unwrap();std::fs::create_dir_all(root.path().join(".csore_download_tmp/parts")).unwrap();
 let hash="0123456789abcdef0123456789abcdef";
 std::fs::write(root.path().join(".csore_download_tmp/parts").join(format!("part-{hash}")),[0;4]).unwrap();
 let package=Package{url:"https://example.com/file".into(),md5:hash.into(),size:10,decompressed_size:0};
 let target=ManifestFile{path:"client".into(),md5:hash.into(),size:20,url:None};
 assert_eq!(space::installation_budget(root.path(),&[target.clone()],&[package.clone()]).unwrap(),26);
 std::fs::write(root.path().join("client"),[0;12]).unwrap();
 assert_eq!(space::installation_budget(root.path(),&[target],&[package]).unwrap(),26);
}

// Windows' GetDiskFreeSpaceExW only accepts a directory: given the path of an existing file (a half-downloaded part
// after a pause) it fails with ERROR_DIRECTORY, "The directory name is invalid" (os error 267), so a resume could
// never start. The volume must always be asked about a directory.
#[test]
fn the_free_space_query_always_targets_a_directory() {
    let root = tempfile::tempdir().unwrap();
    let parts = root.path().join(".csore_download_tmp/parts");
    std::fs::create_dir_all(&parts).unwrap();
    let partial = parts.join("part-0123456789abcdef0123456789abcdef");
    std::fs::write(&partial, [0; 4]).unwrap();

    assert_eq!(space::volume_directory(&partial).unwrap(), parts, "an existing file is asked through its folder");
    assert_eq!(space::volume_directory(&parts).unwrap(), parts, "a folder stays itself");
    assert_eq!(space::volume_directory(&parts.join("missing-part")).unwrap(), parts, "a part not created yet uses its folder");
    assert_eq!(space::volume_directory(&root.path().join("a/b/c.bin")).unwrap(), root.path(), "the nearest folder that exists");
    assert_eq!(space::volume_directory(&partial.join("below-a-file")).unwrap(), parts, "a path below a file never picks the file");
    // The public checks accept a partial file's path too.
    assert!(space::available(&partial).unwrap() > 0);
    assert!(space::ensure_available(&partial, 1).is_ok());
}
