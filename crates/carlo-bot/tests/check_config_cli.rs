use carlo_bot::load_config_for_run_with_diagnostics;
use carlo_core::config::ShadowMode;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_carlo-bot")
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn write_temp(name: &str, ext: &str, contents: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    let p = std::env::temp_dir().join(format!(
        "carlo_bot_cli_{}_{}_{}.{ext}",
        std::process::id(),
        n,
        name
    ));
    std::fs::write(&p, contents).unwrap();
    p
}

#[test]
fn shipped_templates_pass_check_config_strict_with_allow_template() {
    for rel in ["config/quickstart.toml", "config/prop_amm.example.toml"] {
        let cfg = repo_root().join(rel);
        let out = Command::new(bin())
            .args([
                "check-config",
                "--strict",
                "--allow-template",
                "--config",
                cfg.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{rel} failed strict check-config: stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stdout.contains("Config OK:"), "missing Config OK in stdout: {stdout}");
        assert!(stderr.trim().is_empty(), "unexpected stderr for {rel}: {stderr}");

        // --allow-template remains independent of --strict: omitting --allow-template fails.
        let out_no_tpl = Command::new(bin())
            .args(["check-config", "--config", cfg.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(!out_no_tpl.status.success());
        assert!(!String::from_utf8_lossy(&out_no_tpl.stdout).contains("Config OK:"));
    }
}

#[test]
fn check_config_reports_ignored_keys_to_stderr_and_strict_fails_without_success_banner() {
    let base = std::fs::read_to_string(repo_root().join("config/quickstart.toml")).unwrap();
    let secret_val = "SECRET_VALUE_MUST_NOT_LEAK_98765";
    let with_ignored = format!(
        "top_typo = \"{secret_val}\"\n\n{}",
        base.replace(
            "bind_addr = \"127.0.0.1:9108\"",
            "bind_address = \"0.0.0.0:9999\""
        )
    );
    let path = write_temp("ignored_keys", "toml", &with_ignored);

    // Non-strict: warns on stderr once per path, prints Config OK, exits 0, omits values.
    let ok_out = Command::new(bin())
        .args([
            "check-config",
            "--allow-template",
            "--config",
            path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(ok_out.status.success());
    let stdout = String::from_utf8_lossy(&ok_out.stdout);
    let stderr = String::from_utf8_lossy(&ok_out.stderr);
    assert!(stdout.contains("Config OK:"));
    assert_eq!(stderr.matches("metrics.bind_address").count(), 1, "stderr={stderr}");
    assert_eq!(stderr.matches("top_typo").count(), 1, "stderr={stderr}");
    assert!(!stderr.contains(secret_val), "stderr leaked config value: {stderr}");
    assert!(!stdout.contains(secret_val), "stdout leaked config value: {stdout}");

    // Strict: lists paths on stderr, exits nonzero, suppresses Config OK, omits values.
    let strict_out = Command::new(bin())
        .args([
            "check-config",
            "--strict",
            "--allow-template",
            "--config",
            path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!strict_out.status.success());
    let s_stdout = String::from_utf8_lossy(&strict_out.stdout);
    let s_stderr = String::from_utf8_lossy(&strict_out.stderr);
    assert!(!s_stdout.contains("Config OK:"), "strict mode printed Config OK: {s_stdout}");
    assert_eq!(s_stderr.matches("metrics.bind_address").count(), 1, "stderr={s_stderr}");
    assert_eq!(s_stderr.matches("top_typo").count(), 1, "stderr={s_stderr}");
    assert!(!s_stderr.contains(secret_val), "strict stderr leaked value: {s_stderr}");

    let _ = std::fs::remove_file(&path);
}

#[test]
fn load_config_for_run_with_diagnostics_preserves_local_fallback_without_duplicates() {
    let base = std::fs::read_to_string(repo_root().join("config/quickstart.toml")).unwrap();
    // Enable local shadow mode in the file with zero prop_amm_address + ignored keys.
    let local_toml = base
        .replace("mode = \"off\"", "mode = \"local\"")
        .replace(
            "bind_addr = \"127.0.0.1:9108\"",
            "bind_address = \"127.0.0.1:9999\"",
        );
    let path = write_temp("local_fallback", "toml", &local_toml);

    // Passing shadow_mode = None triggers the fallback from allow_zero=false -> allow_zero=true
    // and returns each ignored path exactly once from the successful attempt.
    let (cfg, ignored) = load_config_for_run_with_diagnostics(&path, None).unwrap();
    assert_eq!(cfg.shadow.mode, ShadowMode::Local);
    assert_eq!(ignored, vec!["metrics.bind_address".to_owned()]);

    // Passing explicit ShadowMode::Onchain must still fail validation on zero prop_amm_address.
    assert!(load_config_for_run_with_diagnostics(&path, Some(ShadowMode::Onchain)).is_err());

    let _ = std::fs::remove_file(&path);
}

#[test]
fn check_config_cli_supports_json_diagnostics_and_strict_mode() {
    let base_cfg = carlo_core::config::BotConfig::load_with_options(
        &repo_root().join("config/quickstart.toml"),
        true,
    )
    .unwrap();
    let mut val = serde_json::to_value(&base_cfg).unwrap();
    val["metrics"].as_object_mut().unwrap().remove("bind_addr");
    val["metrics"]
        .as_object_mut()
        .unwrap()
        .insert("bind_address".to_owned(), serde_json::json!("0.0.0.0:9999"));
    let path = write_temp("json_ignored", "json", &serde_json::to_string(&val).unwrap());

    let ok_out = Command::new(bin())
        .args([
            "check-config",
            "--allow-template",
            "--config",
            path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(ok_out.status.success());
    assert!(String::from_utf8_lossy(&ok_out.stdout).contains("Config OK:"));
    assert_eq!(
        String::from_utf8_lossy(&ok_out.stderr)
            .matches("metrics.bind_address")
            .count(),
        1
    );

    let strict_out = Command::new(bin())
        .args([
            "check-config",
            "--strict",
            "--allow-template",
            "--config",
            path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!strict_out.status.success());
    assert!(!String::from_utf8_lossy(&strict_out.stdout).contains("Config OK:"));
    assert_eq!(
        String::from_utf8_lossy(&strict_out.stderr)
            .matches("metrics.bind_address")
            .count(),
        1
    );

    let _ = std::fs::remove_file(&path);
}
