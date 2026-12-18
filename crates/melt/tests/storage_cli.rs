#![cfg(target_os = "linux")]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Output};

use serde_json::Value;

fn melt(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_melt"))
        .env_clear()
        .args(args)
        .output()
        .expect("run melt")
}

fn success(output: Output) -> Vec<u8> {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

fn path(path: &Path) -> &str {
    path.to_str().expect("fixture path is UTF-8")
}

#[test]
fn offline_commands_refuse_remote_config_and_marked_paths() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("data");
    let dest = temp.path().join("destination");
    let cfg = temp.path().join("s3.toml");
    fs::create_dir(&root).unwrap();
    fs::write(root.join(".lfs-s3"), b"fixture marker").unwrap();
    fs::write(
        &cfg,
        "[lfs_s3]\nbucket = 'melt-test'\nregion = 'us-east-1'\n",
    )
    .unwrap();
    let dir = path(&root);
    let to = path(&dest);
    for args in [
        vec!["fsck", "--data-dir", dir, "--json"],
        vec!["gc", "--offline", "--data-dir", dir, "--json"],
        vec!["backup", "--data-dir", dir, "--to", to, "--json"],
        vec!["restore", "--from", dir, "--data-dir", to, "--json"],
    ] {
        let out = melt(&args);
        assert!(!out.status.success());
        assert!(out.stdout.is_empty());
        assert!(String::from_utf8_lossy(&out.stderr).contains("does not support S3 LFS stores"));
        assert!(!dest.exists());
    }
    fs::remove_file(root.join(".lfs-s3")).unwrap();
    let cfg = path(&cfg);
    for args in [
        vec!["fsck", "--config", cfg, "--data-dir", dir],
        vec!["gc", "--config", cfg, "--offline", "--data-dir", dir],
        vec!["backup", "--config", cfg, "--data-dir", dir, "--to", to],
        vec!["restore", "--config", cfg, "--from", dir, "--data-dir", to],
    ] {
        let out = melt(&args);
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("does not support S3 LFS stores"));
        assert!(!dest.exists());
    }
}

#[test]
fn offline_backup_and_restore_cli_preserve_database_secrets_and_hashes() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let snapshot = temp.path().join("snapshot");
    let restored = temp.path().join("restored");
    success(melt(&[
        "admin",
        "user",
        "add",
        "--data-dir",
        path(&source),
        "--username",
        "fixture",
        "--password",
        "fixture-password-only",
        "--admin",
    ]));
    let blob =
        "blobs/sha256/ba/78/ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    let stored = source.join(blob);
    fs::create_dir_all(stored.parent().unwrap()).unwrap();
    fs::write(&stored, b"abc").unwrap();
    fs::set_permissions(stored, fs::Permissions::from_mode(0o444)).unwrap();

    let backup: Value = serde_json::from_slice(&success(melt(&[
        "backup",
        "--data-dir",
        path(&source),
        "--to",
        path(&snapshot),
        "--json",
    ])))
    .unwrap();
    let restore: Value = serde_json::from_slice(&success(melt(&[
        "restore",
        "--from",
        path(&snapshot),
        "--data-dir",
        path(&restored),
        "--json",
    ])))
    .unwrap();
    assert_eq!(backup["areas"]["blobs"]["files"], 1);
    assert_eq!(restore["db_verified"], true);
    assert_eq!(restore["secret_verified"], true);
    assert_eq!(restore["blobs_verified"], 1);

    for (name, mode) in [
        (blob, 0o444),
        ("secret.key", 0o600),
        ("meltingface.db", 0o600),
    ] {
        let original = if name == "meltingface.db" {
            &snapshot
        } else {
            &source
        };
        let result = restored.join(name);
        assert_eq!(
            fs::read(original.join(name)).unwrap(),
            fs::read(&result).unwrap()
        );
        assert_eq!(
            fs::metadata(result).unwrap().permissions().mode() & 0o777,
            mode
        );
    }
    let report: Value = serde_json::from_slice(&success(melt(&[
        "fsck",
        "--data-dir",
        path(&restored),
        "--verify",
        "all",
        "--json",
    ])))
    .unwrap();
    assert_eq!(report["blobs"]["hash_checked"], 1);
    assert_eq!(report["blobs"]["hash_mismatches"], 0);
    let gc: Value = serde_json::from_slice(&success(melt(&[
        "gc",
        "--data-dir",
        path(&restored),
        "--dry-run",
        "--offline",
        "--json",
    ])))
    .unwrap();
    assert_eq!(gc["dry_run"], true);
    assert_eq!(gc["lfs_candidates"], serde_json::json!([]));
    assert!(!restored.join("tmp").exists());
    assert!(!restored.join("meltingface.db-wal").exists());
    assert!(!restored.join("meltingface.db-shm").exists());
    assert_eq!(fs::read(restored.join(blob)).unwrap(), b"abc");
    let users = success(melt(&[
        "admin",
        "user",
        "list",
        "--data-dir",
        path(&restored),
    ]));
    assert!(String::from_utf8(users).unwrap().contains("fixture"));
}
