//! Mock-server acceptance tests for per-pool JSON-RPC 2.0 batching in `VenueRpcPoller`.

use carlo_bot::rpc::RpcClient;
use carlo_bot::venues::{PoolIdx, PoolKey, PoolPollRequest, RpcCallSpec, VenueRpcPoller};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Clone, Copy)]
enum MockMode {
    Normal,
    ReverseBatchIds,
    FailMiddleOnPool([u8; 20]),
    OmitLastIdOnPool([u8; 20]),
    MalformedHexOnPool([u8; 20]),
    OddDataOnPool([u8; 20]),
    DuplicateErrorThenSuccessOnPool([u8; 20]),
    DuplicateSuccessThenErrorOnPool([u8; 20]),
    EmptyDataOnPool([u8; 20]),
    RejectBatchRequests,
    RejectBlockHash,
}

struct MockStats {
    http_requests: AtomicUsize,
    rpc_calls: AtomicUsize,
    batch_http_requests: AtomicUsize,
    single_http_requests: AtomicUsize,
    saw_non_hash_param: AtomicUsize,
}

impl MockStats {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            http_requests: AtomicUsize::new(0),
            rpc_calls: AtomicUsize::new(0),
            batch_http_requests: AtomicUsize::new(0),
            single_http_requests: AtomicUsize::new(0),
            saw_non_hash_param: AtomicUsize::new(0),
        })
    }
}

async fn read_http_body(sock: &mut tokio::net::TcpStream) -> Option<String> {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 2048];
    let mut header_end = None;
    let mut content_len = 0usize;
    loop {
        let n = sock.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        if header_end.is_none()
            && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
        {
            header_end = Some(pos + 4);
            let headers = String::from_utf8_lossy(&buf[..pos]);
            for line in headers.lines() {
                if let Some((k, v)) = line.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    content_len = v.trim().parse().unwrap_or(0);
                }
            }
        }
        if let Some(end) = header_end
            && buf.len() >= end + content_len
        {
            return Some(String::from_utf8_lossy(&buf[end..end + content_len]).into_owned());
        }
    }
    None
}

fn result_for_call(item: &Value) -> Value {
    let to = item["params"][0]["to"].as_str().unwrap_or("0x");
    let data = item["params"][0]["data"].as_str().unwrap_or("0x");
    // Deterministic 32-byte response encoding last byte of `to` + last byte of `data`.
    let to_byte = u8::from_str_radix(&to[to.len().saturating_sub(2)..], 16).unwrap_or(0);
    let data_byte = u8::from_str_radix(&data[data.len().saturating_sub(2)..], 16).unwrap_or(0);
    json!(format!("0x{:060x}{:02x}{:02x}", 0u64, to_byte, data_byte))
}

async fn spawn_mock_rpc(
    mode: MockMode,
    expected_hash_hex: Option<String>,
    per_request_delay: Duration,
) -> (String, Arc<MockStats>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stats = MockStats::new();
    let stats_srv = Arc::clone(&stats);
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let stats_c = Arc::clone(&stats_srv);
            let expected_hash = expected_hash_hex.clone();
            tokio::spawn(async move {
                let Some(body) = read_http_body(&mut sock).await else {
                    return;
                };
                if !per_request_delay.is_zero() {
                    tokio::time::sleep(per_request_delay).await;
                }
                stats_c.http_requests.fetch_add(1, Ordering::SeqCst);
                let parsed: Value = serde_json::from_str(&body).unwrap();
                let is_batch = parsed.is_array();
                if is_batch {
                    stats_c.batch_http_requests.fetch_add(1, Ordering::SeqCst);
                } else {
                    stats_c.single_http_requests.fetch_add(1, Ordering::SeqCst);
                }

                let (status_line, resp_body) = if is_batch {
                    let items = parsed.as_array().unwrap();
                    stats_c.rpc_calls.fetch_add(items.len(), Ordering::SeqCst);
                    if let Some(exp) = &expected_hash {
                        for it in items {
                            if it["params"][1]["blockHash"].as_str() != Some(exp.as_str()) {
                                stats_c.saw_non_hash_param.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                    }
                    match mode {
                        MockMode::RejectBatchRequests => (
                            "HTTP/1.1 400 Bad Request",
                            json!({"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"batch requests not supported"}}).to_string(),
                        ),
                        MockMode::RejectBlockHash => {
                            let errs: Vec<Value> = items
                                .iter()
                                .map(|it| {
                                    json!({"jsonrpc":"2.0","id":it["id"],"error":{"code":-32000,"message":"block hash not found"}})
                                })
                                .collect();
                            ("HTTP/1.1 200 OK", Value::Array(errs).to_string())
                        }
                        _ => {
                            let mut out = Vec::with_capacity(items.len());
                            for (idx, it) in items.iter().enumerate() {
                                let to_str = it["params"][0]["to"].as_str().unwrap_or("");
                                match mode {
                                    MockMode::FailMiddleOnPool(target)
                                        if to_str.eq_ignore_ascii_case(&format!(
                                            "0x{}",
                                            hex::encode(target)
                                        )) && idx == items.len() / 2 =>
                                    {
                                        out.push(json!({"jsonrpc":"2.0","id":it["id"],"error":{"code":-32000,"message":"middle call reverted"}}));
                                    }
                                    MockMode::OmitLastIdOnPool(target)
                                        if to_str.eq_ignore_ascii_case(&format!(
                                            "0x{}",
                                            hex::encode(target)
                                        )) && idx + 1 == items.len() =>
                                    {
                                        // Omit this item from the response array.
                                    }
                                    MockMode::MalformedHexOnPool(target)
                                        if to_str.eq_ignore_ascii_case(&format!(
                                            "0x{}",
                                            hex::encode(target)
                                        )) && idx == 0 =>
                                    {
                                        out.push(json!({"jsonrpc":"2.0","id":it["id"],"result":"0xZZZZ_NOT_HEX"}));
                                    }
                                    MockMode::OddDataOnPool(target)
                                        if to_str.eq_ignore_ascii_case(&format!(
                                            "0x{}",
                                            hex::encode(target)
                                        )) && idx == 0 =>
                                    {
                                        let odd = format!("0x{}", "1".repeat(63));
                                        out.push(json!({"jsonrpc":"2.0","id":it["id"],"result":odd}));
                                    }
                                    MockMode::DuplicateErrorThenSuccessOnPool(target)
                                        if to_str.eq_ignore_ascii_case(&format!(
                                            "0x{}",
                                            hex::encode(target)
                                        )) && idx == 0 =>
                                    {
                                        out.push(json!({"jsonrpc":"2.0","id":it["id"],"error":{"code":-32000,"message":"reverted"}}));
                                        out.push(json!({"jsonrpc":"2.0","id":it["id"],"result":result_for_call(it)}));
                                    }
                                    MockMode::DuplicateSuccessThenErrorOnPool(target)
                                        if to_str.eq_ignore_ascii_case(&format!(
                                            "0x{}",
                                            hex::encode(target)
                                        )) && idx == 0 =>
                                    {
                                        out.push(json!({"jsonrpc":"2.0","id":it["id"],"result":result_for_call(it)}));
                                        out.push(json!({"jsonrpc":"2.0","id":it["id"],"error":{"code":-32000,"message":"reverted"}}));
                                    }
                                    MockMode::EmptyDataOnPool(target)
                                        if to_str.eq_ignore_ascii_case(&format!(
                                            "0x{}",
                                            hex::encode(target)
                                        )) && idx == 0 =>
                                    {
                                        out.push(json!({"jsonrpc":"2.0","id":it["id"],"result":"0x"}));
                                    }
                                    _ => {
                                        out.push(json!({"jsonrpc":"2.0","id":it["id"],"result":result_for_call(it)}));
                                    }
                                }
                            }
                            if matches!(mode, MockMode::ReverseBatchIds) {
                                out.reverse();
                            }
                            ("HTTP/1.1 200 OK", Value::Array(out).to_string())
                        }
                    }
                } else {
                    stats_c.rpc_calls.fetch_add(1, Ordering::SeqCst);
                    if let Some(exp) = &expected_hash
                        && parsed["params"][1]["blockHash"].as_str() != Some(exp.as_str())
                    {
                        stats_c.saw_non_hash_param.fetch_add(1, Ordering::SeqCst);
                    }
                    let to_str = parsed["params"][0]["to"].as_str().unwrap_or("");
                    let resp = match mode {
                        MockMode::RejectBlockHash => {
                            json!({"jsonrpc":"2.0","id":parsed["id"],"error":{"code":-32000,"message":"block hash not found"}})
                        }
                        MockMode::OddDataOnPool(target)
                            if to_str.eq_ignore_ascii_case(&format!("0x{}", hex::encode(target))) =>
                        {
                            let odd = format!("0x{}", "1".repeat(63));
                            json!({"jsonrpc":"2.0","id":parsed["id"],"result":odd})
                        }
                        _ => {
                            json!({"jsonrpc":"2.0","id":parsed["id"],"result":result_for_call(&parsed)})
                        }
                    };
                    ("HTTP/1.1 200 OK", resp.to_string())
                };

                let http = format!(
                    "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = sock.write_all(http.as_bytes()).await;
            });
        }
    });
    (format!("http://{addr}"), stats, handle)
}

fn make_pool_req(idx: u32, addr: [u8; 20], n_calls: u32) -> PoolPollRequest {
    let calls = (0..n_calls)
        .map(|i| RpcCallSpec {
            tag: 100 + i,
            to: addr,
            calldata: vec![0xaa, 0xbb, 0xcc, (i + 1) as u8],
        })
        .collect();
    PoolPollRequest {
        pool_idx: PoolIdx(idx),
        pool_key: PoolKey::Address(addr),
        calls,
    }
}

fn by_pool_map(
    outputs: Vec<carlo_bot::venues::VenuePollOutput>,
) -> BTreeMap<PoolKey, Vec<(u32, Vec<u8>)>> {
    outputs
        .into_iter()
        .map(|o| (o.pool_key, o.responses))
        .collect()
}

#[tokio::test]
async fn batch_size_2_reduces_7_calls_across_5_and_2_call_pools_to_4_http_requests() {
    let block_hash = [0xab; 32];
    let hash_hex = format!("0x{}", hex::encode(block_hash));
    let pool_a = [0x11; 20];
    let pool_b = [0x22; 20];
    let reqs = vec![make_pool_req(0, pool_a, 5), make_pool_req(1, pool_b, 2)];

    // Batch size 1 (default): 7 HTTP requests, 7 calls, 0 batch requests.
    let (url1, stats1, h1) = spawn_mock_rpc(MockMode::Normal, Some(hash_hex.clone()), Duration::ZERO).await;
    let rpc1 = RpcClient::new(vec![url1]).unwrap();
    let poller1 = VenueRpcPoller::new(4);
    assert_eq!(poller1.batch_size(), 1);
    let out1 = by_pool_map(
        poller1
            .poll_batch_at_hash(&rpc1, block_hash, "0x64", reqs.clone())
            .await,
    );
    assert_eq!(stats1.http_requests.load(Ordering::SeqCst), 7);
    assert_eq!(stats1.single_http_requests.load(Ordering::SeqCst), 7);
    assert_eq!(stats1.batch_http_requests.load(Ordering::SeqCst), 0);
    assert_eq!(stats1.rpc_calls.load(Ordering::SeqCst), 7);
    assert_eq!(stats1.saw_non_hash_param.load(Ordering::SeqCst), 0);
    h1.abort();

    // Batch size 2: pool_a splits [2, 2, 1] (2 batches + 1 single tail) + pool_b [2] (1 batch) = 4 HTTP requests, 7 calls.
    let (url2, stats2, h2) = spawn_mock_rpc(MockMode::Normal, Some(hash_hex), Duration::ZERO).await;
    let rpc2 = RpcClient::new(vec![url2]).unwrap();
    let poller2 = VenueRpcPoller::new(4).with_batch_size(2);
    let out2 = by_pool_map(
        poller2
            .poll_batch_at_hash(&rpc2, block_hash, "0x64", reqs)
            .await,
    );
    assert_eq!(stats2.http_requests.load(Ordering::SeqCst), 4);
    assert_eq!(stats2.batch_http_requests.load(Ordering::SeqCst), 3);
    assert_eq!(stats2.single_http_requests.load(Ordering::SeqCst), 1);
    assert_eq!(stats2.rpc_calls.load(Ordering::SeqCst), 7);
    assert_eq!(stats2.saw_non_hash_param.load(Ordering::SeqCst), 0);
    assert_eq!(out1, out2, "batched outputs must match unbatched outputs identically");
    h2.abort();
}

#[tokio::test]
async fn reversed_ids_preserve_tag_mapping_and_partial_failures_drop_only_affected_pool() {
    let block_hash = [0xcd; 32];
    let hash_hex = format!("0x{}", hex::encode(block_hash));
    let pool_a = [0x31; 20];
    let pool_b = [0x32; 20];
    let reqs = vec![make_pool_req(0, pool_a, 4), make_pool_req(1, pool_b, 2)];

    // Baseline exact map at batch size 1.
    let (url_ref, _, h_ref) = spawn_mock_rpc(MockMode::Normal, Some(hash_hex.clone()), Duration::ZERO).await;
    let expected = by_pool_map(
        VenueRpcPoller::new(4)
            .poll_batch_at_hash(&RpcClient::new(vec![url_ref]).unwrap(), block_hash, "0x64", reqs.clone())
            .await,
    );
    h_ref.abort();

    // 1. Reversed batch response IDs -> exact tag mapping matches baseline!
    let (url_rev, _, h_rev) =
        spawn_mock_rpc(MockMode::ReverseBatchIds, Some(hash_hex.clone()), Duration::ZERO).await;
    let rev_out = by_pool_map(
        VenueRpcPoller::new(4)
            .with_batch_size(4)
            .poll_batch_at_hash(&RpcClient::new(vec![url_rev]).unwrap(), block_hash, "0x64", reqs.clone())
            .await,
    );
    assert_eq!(rev_out, expected);
    h_rev.abort();

    // 2. Fail middle item, omit an ID, return malformed/odd-length hex, or duplicate IDs on pool_a
    //    -> drop ONLY pool_a; pool_b survives!
    for mode in [
        MockMode::FailMiddleOnPool(pool_a),
        MockMode::OmitLastIdOnPool(pool_a),
        MockMode::MalformedHexOnPool(pool_a),
        MockMode::OddDataOnPool(pool_a),
        MockMode::DuplicateErrorThenSuccessOnPool(pool_a),
        MockMode::DuplicateSuccessThenErrorOnPool(pool_a),
    ] {
        let (url, _, h) = spawn_mock_rpc(mode, Some(hash_hex.clone()), Duration::ZERO).await;
        let out = by_pool_map(
            VenueRpcPoller::new(4)
                .with_batch_size(4)
                .poll_batch_at_hash(&RpcClient::new(vec![url]).unwrap(), block_hash, "0x64", reqs.clone())
                .await,
        );
        assert!(!out.contains_key(&PoolKey::Address(pool_a)));
        assert_eq!(
            out.get(&PoolKey::Address(pool_b)),
            expected.get(&PoolKey::Address(pool_b))
        );
        h.abort();
    }

    // 3. Odd-length hex is also rejected on direct single-call tails (batch_size=1),
    //    while valid empty `0x` data is preserved for model-level decoding.
    {
        let (url, _, h) =
            spawn_mock_rpc(MockMode::OddDataOnPool(pool_a), Some(hash_hex.clone()), Duration::ZERO)
                .await;
        let out = by_pool_map(
            VenueRpcPoller::new(4)
                .with_batch_size(1)
                .poll_batch_at_hash(&RpcClient::new(vec![url]).unwrap(), block_hash, "0x64", reqs.clone())
                .await,
        );
        assert!(!out.contains_key(&PoolKey::Address(pool_a)));
        assert_eq!(
            out.get(&PoolKey::Address(pool_b)),
            expected.get(&PoolKey::Address(pool_b))
        );
        h.abort();
    }
    {
        let (url, _, h) =
            spawn_mock_rpc(MockMode::EmptyDataOnPool(pool_a), Some(hash_hex), Duration::ZERO).await;
        let out = by_pool_map(
            VenueRpcPoller::new(4)
                .with_batch_size(4)
                .poll_batch_at_hash(&RpcClient::new(vec![url]).unwrap(), block_hash, "0x64", reqs)
                .await,
        );
        let a_resps = out.get(&PoolKey::Address(pool_a)).expect("empty 0x preserved");
        assert!(a_resps[0].1.is_empty());
        assert_eq!(a_resps.len(), 4);
        h.abort();
    }
}

#[tokio::test]
async fn provider_batch_or_hash_rejection_never_downgrades_and_restoring_size_1_recovers() {
    let block_hash = [0xef; 32];
    let hash_hex = format!("0x{}", hex::encode(block_hash));
    let pool_a = [0x41; 20];
    let reqs = vec![make_pool_req(0, pool_a, 3)];

    // 1. Provider rejects batching: fails cleanly with NO silent downgrade to unbatched calls;
    //    restoring batch_size = 1 succeeds cleanly on the same provider!
    let (url_rb, stats_rb, h_rb) =
        spawn_mock_rpc(MockMode::RejectBatchRequests, Some(hash_hex.clone()), Duration::ZERO).await;
    let rpc_rb = RpcClient::new(vec![url_rb]).unwrap();
    let failed_out = VenueRpcPoller::new(4)
        .with_batch_size(3)
        .poll_batch_at_hash(&rpc_rb, block_hash, "0x64", reqs.clone())
        .await;
    assert!(failed_out.is_empty());
    assert_eq!(stats_rb.batch_http_requests.load(Ordering::SeqCst), 1);
    assert_eq!(
        stats_rb.single_http_requests.load(Ordering::SeqCst),
        0,
        "must not silently downgrade to unbatched requests"
    );

    // Restoring size 1 disables batching and succeeds.
    let ok_out = VenueRpcPoller::new(4)
        .with_batch_size(1)
        .poll_batch_at_hash(&rpc_rb, block_hash, "0x64", reqs.clone())
        .await;
    assert_eq!(ok_out.len(), 1);
    assert_eq!(ok_out[0].responses.len(), 3);
    assert_eq!(stats_rb.single_http_requests.load(Ordering::SeqCst), 3);
    h_rb.abort();

    // 2. Provider rejects pinned EIP-1898 blockHash: never retries at height tag or "latest"!
    let (url_rh, stats_rh, h_rh) =
        spawn_mock_rpc(MockMode::RejectBlockHash, Some(hash_hex), Duration::ZERO).await;
    let rpc_rh = RpcClient::new(vec![url_rh]).unwrap();
    let rh_out = VenueRpcPoller::new(4)
        .with_batch_size(3)
        .poll_batch_at_hash(&rpc_rh, block_hash, "0x64", reqs)
        .await;
    assert!(rh_out.is_empty());
    assert_eq!(stats_rh.http_requests.load(Ordering::SeqCst), 1);
    assert_eq!(
        stats_rh.saw_non_hash_param.load(Ordering::SeqCst),
        0,
        "must never fall back from pinned blockHash to numeric height or latest"
    );
    h_rh.abort();
}

#[tokio::test]
async fn mock_workload_compares_request_counts_and_elapsed_time_for_size_1_vs_batched() {
    let block_hash = [0x77; 32];
    let hash_hex = format!("0x{}", hex::encode(block_hash));
    let reqs = vec![
        make_pool_req(0, [0x51; 20], 5),
        make_pool_req(1, [0x52; 20], 2),
    ];
    let rounds = 5;
    let rtt = Duration::from_millis(2);

    let mut summary = Vec::new();
    for batch_size in [1usize, 2, 5] {
        let (url, stats, h) = spawn_mock_rpc(MockMode::Normal, Some(hash_hex.clone()), rtt).await;
        let rpc = RpcClient::new(vec![url]).unwrap();
        let poller = VenueRpcPoller::new(4).with_batch_size(batch_size);
        let t0 = Instant::now();
        let mut successes = 0usize;
        for _ in 0..rounds {
            let out = poller
                .poll_batch_at_hash(&rpc, block_hash, "0x64", reqs.clone())
                .await;
            successes += out.len();
        }
        let elapsed = t0.elapsed();
        let http_reqs = stats.http_requests.load(Ordering::SeqCst);
        let rpc_calls = stats.rpc_calls.load(Ordering::SeqCst);
        assert_eq!(successes, rounds * 2);
        assert_eq!(rpc_calls, rounds * 7);
        summary.push((batch_size, http_reqs, rpc_calls, elapsed));
        h.abort();
    }
    // Size 1: 35 HTTP reqs; Size 2: 20 HTTP reqs; Size 5: 10 HTTP reqs.
    assert_eq!(summary[0].1, rounds * 7);
    assert_eq!(summary[1].1, rounds * 4);
    assert_eq!(summary[2].1, rounds * 2);
    for (bs, http_reqs, rpc_calls, elapsed) in &summary {
        println!(
            "batch_size={bs} http_requests={http_reqs} rpc_calls={rpc_calls} elapsed_ms={:.2} error_rate=0.00%",
            elapsed.as_secs_f64() * 1000.0
        );
    }
}

#[tokio::test]
async fn multi_chunk_pool_polls_execute_chunks_concurrently_and_preserve_order() {
    use tokio::sync::Barrier;

    let block_hash = [0x88; 32];
    let pool_a = [0x61; 20];
    // 4 calls with batch_size = 2 -> 2 batch HTTP requests for one pool; barrier passes ONLY if
    // both chunks are in-flight simultaneously!
    let barrier = Arc::new(Barrier::new(2));
    let bar_srv = Arc::clone(&barrier);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let bar = Arc::clone(&bar_srv);
            tokio::spawn(async move {
                let Some(body) = read_http_body(&mut sock).await else {
                    return;
                };
                let parsed: Value = serde_json::from_str(&body).unwrap();
                let items = parsed.as_array().expect("expected batch request");
                bar.wait().await;
                let out: Vec<Value> = items
                    .iter()
                    .map(|it| json!({"jsonrpc":"2.0","id":it["id"],"result":result_for_call(it)}))
                    .collect();
                let resp_body = Value::Array(out).to_string();
                let http = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = sock.write_all(http.as_bytes()).await;
            });
        }
    });

    let rpc = RpcClient::new(vec![format!("http://{addr}")]).unwrap();
    let req = make_pool_req(0, pool_a, 4);
    let out = tokio::time::timeout(
        Duration::from_secs(2),
        VenueRpcPoller::new(4)
            .with_batch_size(2)
            .poll_batch_at_hash(&rpc, block_hash, "0x64", vec![req]),
    )
    .await
    .expect("multi-chunk pool batches must execute concurrently");
    assert_eq!(out.len(), 1);
    let tags: Vec<u32> = out[0].responses.iter().map(|(tag, _)| *tag).collect();
    assert_eq!(tags, vec![100, 101, 102, 103]);
    srv.abort();
}
