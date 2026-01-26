use anyhow::{Context, anyhow};
use binance_raw_collector::orderbook::{OrderBookL2, on_binance_depth_update};
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use rustls::pki_types::ServerName;
use serde_json::Value;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::sync::Arc;
use std::time::Duration;

const SYMBOL: &str = "BTCUSDT";
const REST_HOST: &str = "fapi.binance.com";
const REST_PATH: &str = "/fapi/v1/depth";

// Per your request: a hard-coded default N used when no CLI override is provided.
// It controls how many best levels from each WS update message we apply:
// - bids: highest prices
// - asks: lowest prices
const DEFAULT_N: usize = 1000;

#[derive(Debug, Clone)]
struct DepthEvent {
    e_time: u64,
    t_time: u64,
    u_first: u64, // U
    u_last: u64,  // u
    pu: Option<u64>,
    bids: Vec<(f64, f64)>,
    asks: Vec<(f64, f64)>,
}

fn parse_px_qty_pair(row: &Value) -> Option<(f64, f64)> {
    let arr = row.as_array()?;
    if arr.len() < 2 {
        return None;
    }
    let px = arr[0].as_str()?.parse::<f64>().ok()?;
    let qty = arr[1].as_str()?.parse::<f64>().ok()?;
    Some((px, qty))
}

fn parse_side_levels(side: &Value) -> Vec<(f64, f64)> {
    let Some(arr) = side.as_array() else { return vec![] };
    let mut out = Vec::with_capacity(arr.len());
    for row in arr {
        if let Some((px, qty)) = parse_px_qty_pair(row) {
            out.push((px, qty));
        }
    }
    out
}

fn unwrap_stream_data(v: &Value) -> &Value {
    v.get("data").unwrap_or(v)
}

fn parse_depth_event_from_line(line: &str) -> anyhow::Result<DepthEvent> {
    let v: Value = serde_json::from_str(line)?;
    let d = unwrap_stream_data(&v);
    let et = d.get("e").and_then(|x| x.as_str()).unwrap_or("");
    if et != "depthUpdate" {
        anyhow::bail!("not depthUpdate: e={et}");
    }
    let e_time = d.get("E").and_then(|x| x.as_u64()).unwrap_or(0);
    let t_time = d.get("T").and_then(|x| x.as_u64()).unwrap_or(0);
    let u_first = d.get("U").and_then(|x| x.as_u64()).unwrap_or(0);
    let u_last = d.get("u").and_then(|x| x.as_u64()).unwrap_or(0);
    let pu = d.get("pu").and_then(|x| x.as_u64());
    let bids = parse_side_levels(d.get("b").unwrap_or(&Value::Null));
    let asks = parse_side_levels(d.get("a").unwrap_or(&Value::Null));
    Ok(DepthEvent { e_time, t_time, u_first, u_last, pu, bids, asks })
}

fn extract_best_n_from_update(ev: &DepthEvent, n: usize) -> (Vec<(f64, f64)>, Vec<(f64, f64)>) {
    // Be robust: in real logs, b/a are not guaranteed to be sorted.
    // We apply only the best N levels by price:
    // - bids: highest prices
    // - asks: lowest prices
    let mut bids = ev.bids.clone();
    bids.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal)); // ascending
    let bids_n = if bids.len() <= n {
        bids
    } else {
        bids[bids.len() - n..].to_vec()
    };

    let mut asks = ev.asks.clone();
    asks.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal)); // ascending
    let asks_n = if asks.len() <= n {
        asks
    } else {
        asks[..n].to_vec()
    };

    (bids_n, asks_n)
}

fn tls_http_get(host: &'static str, path: &str, timeout_ms: u64) -> anyhow::Result<Vec<u8>> {
    let roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let cfg = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();

    let server_name =
        ServerName::try_from(host).map_err(|_| anyhow!("invalid DNS name: {host}"))?;
    let conn = ClientConnection::new(Arc::new(cfg), server_name)?;

    let tcp = std::net::TcpStream::connect((host, 443))?;
    tcp.set_read_timeout(Some(Duration::from_millis(timeout_ms)))?;
    tcp.set_write_timeout(Some(Duration::from_millis(timeout_ms)))?;

    let mut tls = StreamOwned::new(conn, tcp);
    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\nAccept: application/json\r\n\r\n"
    );
    tls.write_all(req.as_bytes())?;
    tls.flush()?;

    let mut buf = Vec::with_capacity(256 * 1024);
    let mut tmp = [0u8; 8192];
    loop {
        let n = tls.read(&mut tmp)?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }

    let sep = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| anyhow!("bad HTTP response (no CRLFCRLF)"))?;
    
    // Parse HTTP status line (e.g., "HTTP/1.1 200 OK\r\n")
    let header_section = &buf[..sep];
    let status_line_end = header_section
        .iter()
        .position(|&b| b == b'\r')
        .ok_or_else(|| anyhow!("bad HTTP response (no status line)"))?;
    let status_line = String::from_utf8_lossy(&header_section[..status_line_end]);
    
    // Check if status code is 2xx
    if !status_line.contains("HTTP/1.1 2") && !status_line.contains("HTTP/1.0 2") {
        let body_preview = String::from_utf8_lossy(&buf[sep + 4..][..buf[sep + 4..].len().min(500)]);
        anyhow::bail!("HTTP error: {}. Body preview: {}", status_line, body_preview);
    }
    
    Ok(buf[sep + 4..].to_vec())
}

fn fetch_snapshot() -> anyhow::Result<(u64, Vec<(f64, f64)>, Vec<(f64, f64)>)> {
    let full_path = format!("{REST_PATH}?symbol={SYMBOL}&limit=1000");
    let body = tls_http_get(REST_HOST, &full_path, 2500)
        .with_context(|| format!("tls_http_get failed for {REST_HOST}{full_path}"))?;
    
    if body.is_empty() {
        anyhow::bail!("snapshot response body is empty");
    }
    
    let v: Value = serde_json::from_slice(&body)
        .with_context(|| format!("snapshot json parse failed. Body (first 500 chars): {}", 
            String::from_utf8_lossy(&body[..body.len().min(500)])))?;
    
    let last_update_id = v.get("lastUpdateId")
        .and_then(|x| x.as_u64())
        .ok_or_else(|| anyhow!("snapshot missing lastUpdateId field"))?;
    
    let bids = parse_side_levels(v.get("bids").ok_or_else(|| anyhow!("snapshot missing bids field"))?);
    let asks = parse_side_levels(v.get("asks").ok_or_else(|| anyhow!("snapshot missing asks field"))?);
    
    if bids.is_empty() || asks.is_empty() {
        anyhow::bail!("snapshot has empty bids or asks. bids={} asks={}", bids.len(), asks.len());
    }
    
    Ok((last_update_id, bids, asks))
}

fn load_snapshot_from_line(line: &str) -> anyhow::Result<(u64, Vec<(f64, f64)>, Vec<(f64, f64)>)> {
    let v: Value = serde_json::from_str(line).context("snapshot json parse")?;
    let last_update_id = v.get("lastUpdateId")
        .and_then(|x| x.as_u64())
        .ok_or_else(|| anyhow!("snapshot missing lastUpdateId field"))?;
    let bids = parse_side_levels(v.get("bids").ok_or_else(|| anyhow!("snapshot missing bids field"))?);
    let asks = parse_side_levels(v.get("asks").ok_or_else(|| anyhow!("snapshot missing asks field"))?);
    if bids.is_empty() || asks.is_empty() {
        anyhow::bail!("snapshot has empty bids or asks. bids={} asks={}", bids.len(), asks.len());
    }
    Ok((last_update_id, bids, asks))
}

fn load_snapshot_from_depth_file_first_line(depth_path: &str) -> anyhow::Result<(u64, Vec<(f64, f64)>, Vec<(f64, f64)>)> {
    let f = File::open(depth_path).with_context(|| format!("open depth file {depth_path}"))?;
    let mut r = BufReader::new(f);
    let mut line = String::new();
    r.read_line(&mut line)?;
    load_snapshot_from_line(line.trim())
        .context("depth.txt first line snapshot")
}

fn normalize_top10_from_depth10_msg(line: &str) -> anyhow::Result<(u64, Vec<(f64, f64)>, Vec<(f64, f64)>)> {
    // depth10 file lines are {"stream": "...", "data": { depthUpdate ... b/a ...}}
    let v: Value = serde_json::from_str(line)?;
    let d = unwrap_stream_data(&v);
    let u = d.get("u").and_then(|x| x.as_u64()).unwrap_or(0);
    let bids = parse_side_levels(d.get("b").unwrap_or(&Value::Null));
    let asks = parse_side_levels(d.get("a").unwrap_or(&Value::Null));

    // In the captured `depth10` log, bids are already best->worse (descending),
    // and asks are best->worse (ascending). Keep first 10 of each.
    let mut bids_best = bids;
    bids_best.truncate(10);

    let mut asks_best = asks;
    asks_best.truncate(10);

    Ok((u, bids_best, asks_best))
}

fn compare_top10(u: u64, e_time: u64, t_time: u64, ours: &(Vec<(f64, f64)>, Vec<(f64, f64)>), gt: &(Vec<(f64, f64)>, Vec<(f64, f64)>)) {
    let (ob_bids, ob_asks) = ours;
    let (gt_bids, gt_asks) = gt;
    if ob_bids == gt_bids && ob_asks == gt_asks {
        return;
    }

    println!("[mismatch] u={u} E={e_time} T={t_time}");
    for i in 0..10 {
        let ob_b = ob_bids.get(i).copied().unwrap_or((0.0, 0.0));
        let gt_b = gt_bids.get(i).copied().unwrap_or((0.0, 0.0));
        if ob_b != gt_b {
            println!("  bid[{i}] ours={ob_b:?} gt={gt_b:?}");
        }
    }
    for i in 0..10 {
        let ob_a = ob_asks.get(i).copied().unwrap_or((0.0, 0.0));
        let gt_a = gt_asks.get(i).copied().unwrap_or((0.0, 0.0));
        if ob_a != gt_a {
            println!("  ask[{i}] ours={ob_a:?} gt={gt_a:?}");
        }
    }
}

fn main() -> anyhow::Result<()> {
    // rustls 0.23 requires choosing/installing a crypto provider once per process.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let args: Vec<String> = std::env::args().collect();
    let depth_path = args.get(1).cloned().unwrap_or_else(|| "logs/1768811454120_depth.txt".to_string());
    let depth10_path = args.get(2).cloned().unwrap_or_else(|| "logs/1768811454120_depth10.txt".to_string());
    let n_apply: usize = args
        .get(3)
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(DEFAULT_N);

    println!("[start] depth={} depth10={} N={}", depth_path, depth10_path, n_apply);

    // Ground-truth reader (streaming join)
    let gt_f = File::open(&depth10_path).with_context(|| format!("open depth10 file {depth10_path}"))?;
    let mut gt_r = BufReader::new(gt_f);
    let mut gt_line = String::new();
    let mut gt_u: u64;
    let mut gt_top10: (Vec<(f64, f64)>, Vec<(f64, f64)>);

    // Prime gt
    loop {
        gt_line.clear();
        let n = gt_r.read_line(&mut gt_line)?;
        if n == 0 {
            anyhow::bail!("depth10 file is empty");
        }
        if gt_line.trim().is_empty() {
            continue;
        }
        let (u, bids10, asks10) = normalize_top10_from_depth10_msg(gt_line.trim())
            .context("parse depth10 first line")?;
        gt_u = u;
        gt_top10 = (bids10, asks10);
        println!("[gt] first u={gt_u}");
        break;
    }

    // Snapshot (from file first line)
    let (mut last_update_id, snap_bids, snap_asks) = load_snapshot_from_depth_file_first_line(&depth_path)?;
    println!("[snapshot-file] lastUpdateId={last_update_id} bids={} asks={}", snap_bids.len(), snap_asks.len());

    let mut book = OrderBookL2::new();
    book.clear();
    on_binance_depth_update(&mut book, &snap_bids, &snap_asks, 0);

    // Depth event reader (skip first line snapshot)
    let depth_f = File::open(&depth_path).with_context(|| format!("open depth file {depth_path}"))?;
    let mut depth_r = BufReader::new(depth_f);
    let mut depth_line = String::new();
    // consume snapshot line
    depth_r.read_line(&mut depth_line)?;

    // Buffer until we find a bridge event satisfying: U <= lastUpdateId AND u >= lastUpdateId
    let mut buffered: Vec<DepthEvent> = Vec::with_capacity(8192);
    let mut bridged = false;
    let mut prev_u: u64 = 0;

    let mut applied_events: u64 = 0;
    let mut compared: u64 = 0;
    let mut gaps: u64 = 0;

    loop {
        depth_line.clear();
        let n = depth_r.read_line(&mut depth_line)?;
        if n == 0 {
            break;
        }
        let s = depth_line.trim();
        if s.is_empty() {
            continue;
        }
        if s.starts_with("===") {
            // reconnection marker in file; treat as reset signal
            println!("[marker] {}", s);
            bridged = false;
            buffered.clear();
            prev_u = 0;

            // Per reconnection, the next line in the file should be a snapshot
            // (written by the collector after reconnection)
            depth_line.clear();
            let n = depth_r.read_line(&mut depth_line)?;
            if n == 0 {
                anyhow::bail!("expected snapshot after reconnection marker, but file ended");
            }
            let snapshot_line = depth_line.trim();
            if snapshot_line.is_empty() {
                anyhow::bail!("expected snapshot after reconnection marker, but got empty line");
            }
            
            let (new_last, sb, sa) = load_snapshot_from_line(snapshot_line)
                .context("parse snapshot after reconnection marker")?;
            println!(
                "[snapshot-marker] lastUpdateId={new_last} bids={} asks={}",
                sb.len(),
                sa.len()
            );
            last_update_id = new_last;
            book.clear();
            on_binance_depth_update(&mut book, &sb, &sa, 0);
            continue;
        }

        let ev = match parse_depth_event_from_line(s) {
            Ok(ev) => ev,
            Err(_) => continue, // ignore non-depthUpdate or bad lines
        };

        // Drop any event where u < lastUpdateId (per your spec)
        // if ev.u_last < last_update_id {
        //     continue;
        // }
        if ev.u_last < last_update_id + 1{
            continue;
        }
        if !bridged {
            buffered.push(ev);
            // Check for bridge
            if let Some(idx) = buffered
                .iter()
                // .position(|x| x.u_first <= last_update_id && x.u_last >= last_update_id)
                .position(|x| x.u_first <= last_update_id + 1 && x.u_last >= last_update_id + 1)

            {
                println!(
                    "[bridge] lastUpdateId={} using event idx={} U={} u={} pu={:?} buffered={}",
                    last_update_id,
                    idx,
                    buffered[idx].u_first,
                    buffered[idx].u_last,
                    buffered[idx].pu,
                    buffered.len()
                );
                // Drop earlier buffered events and apply from bridge onward
                let drained: Vec<DepthEvent> = buffered.drain(idx..).collect();
                for x in drained {
                    // contiguity check (if we already applied something)
                    if prev_u != 0 {
                        if let Some(pu) = x.pu {
                            if pu != prev_u {
                                gaps += 1;
                                println!(
                                    "[gap] pu={} != prev_u={} at U={} u={} => refetch snapshot + re-bridge",
                                    pu, prev_u, x.u_first, x.u_last
                                );
                                let (new_last, sb, sa) = fetch_snapshot().context("refetch snapshot on gap")?;
                                println!("[snapshot-refetch] lastUpdateId={new_last} bids={} asks={}", sb.len(), sa.len());
                                last_update_id = new_last;
                                book.clear();
                                on_binance_depth_update(&mut book, &sb, &sa, 0);
                                bridged = false;
                                buffered.clear();
                                prev_u = 0;
                                // This event and any others will be re-considered by outer loop.
                                break;
                            }
                        } else if x.u_first != prev_u + 1 {
                            gaps += 1;
                            println!(
                                "[gap] missing pu and U={} != prev_u+1={} at u={} => refetch snapshot + re-bridge",
                                x.u_first,
                                prev_u + 1,
                                x.u_last
                            );
                            let (new_last, sb, sa) = fetch_snapshot().context("refetch snapshot on gap")?;
                            println!("[snapshot-refetch] lastUpdateId={new_last} bids={} asks={}", sb.len(), sa.len());
                            last_update_id = new_last;
                            book.clear();
                            on_binance_depth_update(&mut book, &sb, &sa, 0);
                            bridged = false;
                            buffered.clear();
                            prev_u = 0;
                            break;
                        }
                    }

                    let (bids_n, asks_n) = extract_best_n_from_update(&x, n_apply);
                    on_binance_depth_update(&mut book, &bids_n, &asks_n, x.e_time);
                    // let _ = n_apply; // keep CLI arg for easy experimentation
                    // on_binance_depth_update(&mut book, &x.bids, &x.asks, x.e_time);
                    prev_u = x.u_last;
                    applied_events += 1;

                    // Advance ground truth until gt_u >= prev_u
                    while gt_u < prev_u {
                        gt_line.clear();
                        let n = gt_r.read_line(&mut gt_line)?;
                        if n == 0 {
                            break;
                        }
                        if gt_line.trim().is_empty() {
                            continue;
                        }
                        if let Ok((u, bids10, asks10)) = normalize_top10_from_depth10_msg(gt_line.trim()) {
                            gt_u = u;
                            gt_top10 = (bids10, asks10);
                        }
                    }

                    // Compare if we have matching u
                    if gt_u == prev_u {
                        let ours10 = book.top_n_best(10);
                        compare_top10(prev_u, x.e_time, x.t_time, &ours10, &gt_top10);
                        compared += 1;
                        if compared % 1000 == 0 {
                            println!("[progress] compared={compared} applied_events={applied_events} gaps={gaps} last_u={prev_u}");
                        }
                    }
                }

                if prev_u != 0 {
                    bridged = true;
                }
            } else if buffered.len() >= 8192 {
                // avoid unbounded memory
                buffered.drain(..4096);
            }
            continue;
        }

        // Normal mode: enforce contiguity
        if let Some(pu) = ev.pu {
            if pu != prev_u {
                gaps += 1;
                println!(
                    "[gap] pu={} != prev_u={} at U={} u={} => refetch snapshot + re-bridge",
                    pu, prev_u, ev.u_first, ev.u_last
                );
                let (new_last, sb, sa) = fetch_snapshot().context("refetch snapshot on gap")?;
                println!("[snapshot-refetch] lastUpdateId={new_last} bids={} asks={}", sb.len(), sa.len());
                last_update_id = new_last;
                book.clear();
                on_binance_depth_update(&mut book, &sb, &sa, 0);
                bridged = false;
                buffered.clear();
                prev_u = 0;
                continue;
            }
        } else if ev.u_first != prev_u + 1 {
            gaps += 1;
            println!(
                "[gap] missing pu and U={} != prev_u+1={} at u={} => refetch snapshot + re-bridge",
                ev.u_first,
                prev_u + 1,
                ev.u_last
            );
            let (new_last, sb, sa) = fetch_snapshot().context("refetch snapshot on gap")?;
            println!("[snapshot-refetch] lastUpdateId={new_last} bids={} asks={}", sb.len(), sa.len());
            last_update_id = new_last;
            book.clear();
            on_binance_depth_update(&mut book, &sb, &sa, 0);
            bridged = false;
            buffered.clear();
            prev_u = 0;
            continue;
        }

        let (bids_n, asks_n) = extract_best_n_from_update(&ev, n_apply);
        on_binance_depth_update(&mut book, &bids_n, &asks_n, ev.e_time);
        // let _ = n_apply;
        // on_binance_depth_update(&mut book, &ev.bids, &ev.asks, ev.e_time);
        prev_u = ev.u_last;
        applied_events += 1;

        // Advance ground truth until gt_u >= prev_u
        while gt_u < prev_u {
            gt_line.clear();
            let n = gt_r.read_line(&mut gt_line)?;
            if n == 0 {
                break;
            }
            if gt_line.trim().is_empty() {
                continue;
            }
            if let Ok((u, bids10, asks10)) = normalize_top10_from_depth10_msg(gt_line.trim()) {
                gt_u = u;
                gt_top10 = (bids10, asks10);
            }
        }

        if gt_u == prev_u {
            let ours10 = book.top_n_best(10);
            compare_top10(prev_u, ev.e_time, ev.t_time, &ours10, &gt_top10);
            compared += 1;
            if compared % 1000 == 0 {
                println!("[progress] compared={compared} applied_events={applied_events} gaps={gaps} last_u={prev_u}");
            }
        }
    }

    println!(
        "[done] applied_events={applied_events} compared={compared} gaps={gaps} last_u={prev_u} lastUpdateId={last_update_id}"
    );
    Ok(())
}


