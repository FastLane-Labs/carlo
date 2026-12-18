pub mod chain_feed;
pub mod cli_tools;
pub mod leader;
pub mod lending;
pub mod monte_nats;
pub mod moose;
pub mod publisher;
pub mod rpc;
pub mod state;
pub mod taker;

/// Minimal `.env` loader called once at process startup BEFORE spawning worker threads.
/// Does not overwrite variables already present in the process environment.
///
/// # Safety
/// Must only be called while the process is single-threaded (before starting Tokio/OS threads).
pub unsafe fn load_dotenv_file(path: &std::path::Path) {
    let Ok(contents) = std::fs::read_to_string(path) else {
        return;
    };
    for raw_line in contents.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let stripped = line.strip_prefix("export ").map(str::trim).unwrap_or(line);
        let Some((k, v)) = stripped.split_once('=') else {
            continue;
        };
        let key = k.trim();
        if key.is_empty() || std::env::var_os(key).is_some() {
            continue;
        }
        let mut val = v.trim();
        if (val.starts_with('"') && val.ends_with('"') && val.len() >= 2)
            || (val.starts_with('\'') && val.ends_with('\'') && val.len() >= 2)
        {
            val = &val[1..val.len() - 1];
        }
        // SAFETY: Caller guarantees single-threaded process startup before thread creation.
        unsafe {
            std::env::set_var(key, val);
        }
    }
}
