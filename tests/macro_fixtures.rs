use std::path::PathBuf;

#[test]
fn test_renamed_dependency() {
    let root_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    
    let manifest_path = root_dir
        .join("tests/fixtures/renamed_dependency/Cargo.toml");

    let target_dir = root_dir
        .join("target/fixture-tests/renamed_dependency");


    let output = std::process::Command::new("cargo")
        .arg("run")
        .arg("--quiet")
        .arg("--manifest-path")
        .arg(&manifest_path)
        .arg("--target-dir")
        .arg(&target_dir)
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "Fixture failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Hello, world!"));
}

#[test]
fn test_renamed_dependency_test_macro() {
    let root_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    
    let manifest_path = root_dir
        .join("tests/fixtures/renamed_dependency/Cargo.toml");

    let target_dir = root_dir
        .join("target/fixture-tests/renamed_dependency");


    let output = std::process::Command::new("cargo")
        .arg("test")
        .arg("--quiet")
        .arg("--manifest-path")
        .arg(&manifest_path)
        .arg("--target-dir")
        .arg(&target_dir)
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "Fixture failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("1 passed"),
        "Expected one passing test, got: {}",
        stdout
    );
}

#[test]
fn test_result_error_fixture() {
    let root_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    
    let manifest_path = root_dir
        .join("tests/fixtures/result_error/Cargo.toml");

    let target_dir = root_dir
        .join("target/fixture-tests/result_error");


    let output = std::process::Command::new("cargo")
        .arg("test")
        .arg("--quiet")
        .arg("--manifest-path")
        .arg(&manifest_path)
        .arg("--target-dir")
        .arg(&target_dir)
        .output()
        .unwrap();

    assert!(
        !output.status.success(),
        "Fixture failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);


    assert!(
        stdout.contains("tests::test_async_macro_result_error"),
        "Expected test function not found: {}",
        stdout
    );

    assert!(
        stdout.contains("Error: \"Failed\""),
        "Expected error message not found: {}",
        stdout
    );

    assert!(
        stdout.contains("test result: FAILED. 0 passed; 1 failed"),
        "Unexpected test result: {}",
        stdout
    );
}