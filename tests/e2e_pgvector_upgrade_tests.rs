//! Real pgvector binary and catalog upgrade on the same PostgreSQL data volume.
//! Run only with both version-specific candidate images built.

#[test]
#[ignore = "requires the pinned 0.8.7 and 1.0.0 candidate images"]
fn test_pgvector_upgrade_087_to_100() {
    let status = std::process::Command::new("python3")
        .arg("tests/fixtures/pgvector_upgrade.py")
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .status()
        .expect("run the pgvector binary upgrade witness");
    assert!(status.success(), "pgvector upgrade failed: {status}");
}
