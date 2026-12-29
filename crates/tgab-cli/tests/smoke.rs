#[test]
fn binary_runs() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_tgab"))
        .arg("--version")
        .output()
        .unwrap();
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("2.0.0"));
}
