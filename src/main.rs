use anyhow::{Context, anyhow};
use libc::{poll, pollfd, POLLIN};
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use rustls::pki_types::ServerName;
use std::fs::{self, File};
use std::io::{BufWriter, Read, Write};
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::time::{Duration, Instant};
use rand::Rng;
use serde_json::Value;

// ---- WebSocket framing helpers ----

#[inline]
fn create_masked_control_frame(opcode: u8, payload: &[u8]) -> Vec<u8> {
    const MASK_KEY: [u8; 4] = [0x12, 0x34, 0x56, 0x78];
    let len = payload.len();
    let mut out = Vec::with_capacity(2 + 8 + 4 + len);
    out.push(0x80 | (opcode & 0x0F));
    match len {
        0..=125 => out.push(0x80 | (len as u8)),
        126..=65535 => {
            out.push(0x80 | 126);
            out.extend_from_slice(&(len as u16).to_be_bytes());
        }
        _ => {
            out.push(0x80 | 127);
            out.extend_from_slice(&(len as u64).to_be_bytes());
        }
    }
    out.extend_from_slice(&MASK_KEY);
    for (i, &b) in payload.iter().enumerate() {
        out.push(b ^ MASK_KEY[i & 3]);
    }
    out
}

#[derive(Debug)]
enum ParseErr {
    NeedMore,
    MaskedFromServer,
    TooBig,
}

fn parse_ws_frame<'a>(buf: &'a [u8]) -> Result<(usize, u8, &'a [u8]), ParseErr> {
    if buf.len() < 2 {
        return Err(ParseErr::NeedMore);
    }
    let b0 = buf[0];
    let b1 = buf[1];
    let opcode = b0 & 0x0F;
    let masked = (b1 & 0x80) != 0;
    let mut len = (b1 & 0x7F) as usize;
    let mut idx = 2;
    if len == 126 {
        if buf.len() < idx + 2 {
            return Err(ParseErr::NeedMore);
        }
        len = u16::from_be_bytes([buf[idx], buf[idx + 1]]) as usize;
        idx += 2;
    } else if len == 127 {
        if buf.len() < idx + 8 {
            return Err(ParseErr::NeedMore);
        }
        let l = u64::from_be_bytes(buf[idx..idx + 8].try_into().unwrap());
        if l > 16 * 1024 * 1024 {
            return Err(ParseErr::TooBig);
        }
        len = l as usize;
        idx += 8;
    }
    if masked {
        return Err(ParseErr::MaskedFromServer);
    }
    if buf.len() < idx + len {
        return Err(ParseErr::NeedMore);
    }
    Ok((idx + len, opcode, &buf[idx..idx + len]))
}

fn connect_binance_ws_blocking(
    host: &'static str,
    path: &str,
) -> anyhow::Result<StreamOwned<ClientConnection, std::net::TcpStream>> {
    let roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let cfg = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let server_name = ServerName::try_from(host).map_err(|_| anyhow!("invalid DNS name: {host}"))?;
    let conn = ClientConnection::new(Arc::new(cfg), server_name)?;

    let tcp = std::net::TcpStream::connect((host, 443))?;
    tcp.set_read_timeout(Some(Duration::from_secs(3)))?;
    tcp.set_write_timeout(Some(Duration::from_secs(3)))?;
    tcp.set_nonblocking(false)?;

    let mut tls = StreamOwned::new(conn, tcp);
    let req = format!(
        "GET {path} HTTP/1.1\r\n\
         Host: {host}\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Sec-WebSocket-Version: 13\r\n\r\n"
    );
    tls.write_all(req.as_bytes())?;
    tls.flush()?;

    let mut hdr = Vec::with_capacity(2048);
    let mut tmp = [0u8; 1024];
    loop {
        let n = tls.read(&mut tmp)?;
        if n == 0 {
            anyhow::bail!("Binance WS handshake EOF");
        }
        hdr.extend_from_slice(&tmp[..n]);
        if hdr.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
        if hdr.len() > 8192 {
            anyhow::bail!("Binance WS handshake too big");
        }
    }
    if !hdr.starts_with(b"HTTP/1.1 101") {
        anyhow::bail!("Binance WS upgrade failed: {}", String::from_utf8_lossy(&hdr));
    }

    tls.get_ref().set_nonblocking(true)?;
    Ok(tls)
}

fn fetch_depth_snapshot_raw(host: &'static str, path: &str, symbol: &str, limit: u32) -> anyhow::Result<Vec<u8>> {
    let roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let cfg = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();

    let server_name = ServerName::try_from(host).map_err(|_| anyhow!("invalid DNS name: {host}"))?;
    let conn = ClientConnection::new(Arc::new(cfg), server_name)?;

    let tcp = std::net::TcpStream::connect((host, 443))?;
    tcp.set_read_timeout(Some(Duration::from_millis(2500)))?;
    tcp.set_write_timeout(Some(Duration::from_millis(2500)))?;

    let mut tls = StreamOwned::new(conn, tcp);
    let sym_u = symbol.to_ascii_uppercase();
    let full_path = format!("{path}?symbol={sym_u}&limit={limit}");
    let req = format!(
        "GET {full_path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\nAccept: application/json\r\n\r\n"
    );
    tls.write_all(req.as_bytes())?;
    tls.flush()?;

    let mut buf = Vec::with_capacity(128 * 1024);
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
    Ok(buf[sep + 4..].to_vec())
}

struct StreamConn {
    name: String,
    ws_host: &'static str,
    http_host: &'static str,
    http_path: &'static str,
    ws_path: String,
    
    tls: StreamOwned<ClientConnection, std::net::TcpStream>,
    ws_buf: Vec<u8>,
    tmp: [u8; 16 * 1024],
    
    // reconnect/backoff
    backoff_ms: u64,
    connected_at: Instant,
    last_rx_at: Instant,
    last_ping_at: Instant,
    
    // message buffering for depth stream
    buffered_messages: Vec<Vec<u8>>,
    snapshot_fetched: bool,
    first_depth_received: bool,
    printed_first_msg_once: bool,
    
    // file writer
    file_writer: Option<BufWriter<File>>,
}

impl StreamConn {
    fn new(
        name: String,
        ws_host: &'static str,
        http_host: &'static str,
        http_path: &'static str,
        ws_path: String,
        output_file: &str,
    ) -> anyhow::Result<Self> {
        eprintln!("[ws] connecting {} host={} path={}", name, ws_host, ws_path);
        let tls = connect_binance_ws_blocking(ws_host, &ws_path)?;
        eprintln!("[ws] connected {}", name);
        
        let file = File::create(output_file)
            .with_context(|| format!("create {}", output_file))?;
        let file_writer = Some(BufWriter::new(file));
        
        Ok(Self {
            name,
            ws_host,
            http_host,
            http_path,
            ws_path,
            tls,
            ws_buf: Vec::with_capacity(64 * 1024),
            tmp: [0u8; 16 * 1024],
            backoff_ms: 100,
            connected_at: Instant::now(),
            last_rx_at: Instant::now(),
            last_ping_at: Instant::now(),
            buffered_messages: Vec::new(),
            snapshot_fetched: false,
            first_depth_received: false,
        printed_first_msg_once: false,
            file_writer,
        })
    }
    
    fn reconnect(&mut self) -> anyhow::Result<()> {
        eprintln!(
            "[ws] reconnecting {} host={} path={}",
            self.name, self.ws_host, self.ws_path
        );
        
        // Write reconnection marker
        if let Some(ref mut w) = self.file_writer {
            writeln!(w, "=== RECONNECTION MARKER ===")?;
            w.flush()?;
        }
        
        let tls = connect_binance_ws_blocking(self.ws_host, &self.ws_path)?;
        self.tls = tls;
        self.ws_buf.clear();
        self.connected_at = Instant::now();
        self.last_rx_at = Instant::now();
        self.last_ping_at = Instant::now();
        self.backoff_ms = 100;
        
        // Reset snapshot state for depth stream
        if self.name == "depth" {
            self.snapshot_fetched = false;
            self.first_depth_received = false;
            self.buffered_messages.clear();
        }
        // Always re-log first message after reconnect
        self.printed_first_msg_once = false;
        
        eprintln!("[ws] reconnected {}", self.name);
        Ok(())
    }
    
    fn maybe_send_ping(&mut self, now: Instant) {
        const PING_EVERY: Duration = Duration::from_secs(30);
        if now.duration_since(self.last_ping_at) < PING_EVERY {
            return;
        }
        let ping = create_masked_control_frame(0x09, &[]);
        let _ = self.tls.write_all(&ping);
        let _ = self.tls.flush();
        self.last_ping_at = now;
    }
    
    fn fetch_and_write_snapshot(&mut self, symbol: &str) -> anyhow::Result<()> {
        eprintln!("[snapshot] {} fetching snapshot for {}", self.name, symbol);
        let mut backoff_ms: u64 = 250;
        let mut rng = rand::thread_rng();
        
        loop {
            match fetch_depth_snapshot_raw(self.http_host, self.http_path, symbol, 1000) {
                Ok(body) => {
                    let last_update_id = serde_json::from_slice::<Value>(&body)
                        .ok()
                        .and_then(|v| v.get("lastUpdateId").and_then(|x| x.as_u64()))
                        .unwrap_or(0);
                    eprintln!(
                        "[snapshot] {} fetched snapshot bytes={} lastUpdateId={}",
                        self.name,
                        body.len(),
                        last_update_id
                    );
                    
                    if let Some(ref mut w) = self.file_writer {
                        // Write raw snapshot body
                        w.write_all(&body)?;
                        writeln!(w)?; // Add newline after snapshot
                        w.flush()?;
                    }
                    
                    // Write all buffered messages
                    if let Some(ref mut w) = self.file_writer {
                        for msg in &self.buffered_messages {
                            w.write_all(msg)?;
                            writeln!(w)?;
                        }
                        w.flush()?;
                    }
                    
                    self.buffered_messages.clear();
                    self.snapshot_fetched = true;
                    return Ok(());
                }
                Err(e) => {
                    eprintln!("[snapshot] {} failed: {e:#}, retrying in ~{}ms", self.name, backoff_ms);
                    let jitter = rng.gen_range(0..(backoff_ms / 2).max(1));
                    std::thread::sleep(Duration::from_millis(backoff_ms + jitter));
                    backoff_ms = (backoff_ms * 3 / 2).min(10_000);
                }
            }
        }
    }
    
    fn write_message(&mut self, payload: &[u8]) -> std::io::Result<()> {
        if let Some(ref mut w) = self.file_writer {
            w.write_all(payload)?;
            writeln!(w)?;
            w.flush()?;
        }
        Ok(())
    }
}

fn main() -> anyhow::Result<()> {
    // rustls 0.23 requires choosing/installing a crypto provider once per process.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    
    fs::create_dir_all("logs").context("create logs/")?;
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_else(|_| Duration::from_millis(0))
        .as_millis() as u64;
    
    let depth_file = format!("logs/{}_depth.txt", ts);
    let depth10_file = format!("logs/{}_depth10.txt", ts);
    
    eprintln!("[start] binance_raw_collector depth_file={} depth10_file={}", depth_file, depth10_file);
    
    // Step 1: Connect to depth stream
    let mut depth_conn = StreamConn::new(
        "depth".to_string(),
        "fstream.binance.com",
        "fapi.binance.com",
        "/fapi/v1/depth",
        "/stream?streams=btcusdt@depth@100ms".to_string(),
        &depth_file,
    ).context("depth connect")?;
    
    // Step 3: Connect to depth10 stream (after depth connection)
    let mut depth10_conn = StreamConn::new(
        "depth10".to_string(),
        "fstream.binance.com",
        "fapi.binance.com",
        "/fapi/v1/depth",
        "/stream?streams=btcusdt@depth10@100ms".to_string(),
        &depth10_file,
    ).context("depth10 connect")?;
    
    let mut fds = [
        pollfd {
            fd: depth_conn.tls.get_ref().as_raw_fd(),
            events: POLLIN,
            revents: 0,
        },
        pollfd {
            fd: depth10_conn.tls.get_ref().as_raw_fd(),
            events: POLLIN,
            revents: 0,
        },
    ];
    
    loop {
        let now = Instant::now();
        
        // Keepalive pings
        depth_conn.maybe_send_ping(now);
        depth10_conn.maybe_send_ping(now);
        
        // Periodic connection rotation
        let rotate_after = Duration::from_secs(5 * 3600 + 50 * 60);
        let depth_rotate = now.duration_since(depth_conn.connected_at) > rotate_after;
        let depth10_rotate = now.duration_since(depth10_conn.connected_at) > rotate_after;
        
        // Deadman timer
        let idle_timeout = Duration::from_secs(90);
        let depth_idle = now.duration_since(depth_conn.last_rx_at) > idle_timeout;
        let depth10_idle = now.duration_since(depth10_conn.last_rx_at) > idle_timeout;
        
        // Refresh fds in case of reconnect
        fds[0].fd = depth_conn.tls.get_ref().as_raw_fd();
        fds[1].fd = depth10_conn.tls.get_ref().as_raw_fd();
        
        let _ = unsafe { poll(fds.as_mut_ptr(), fds.len() as u64, 10) };
        
        // Process depth stream
        loop {
            match depth_conn.tls.read(&mut depth_conn.tmp) {
                Ok(0) => {
                    eprintln!("[ws] EOF depth -> reconnect");
                    let mut rng = rand::thread_rng();
                    loop {
                        let jitter = rng.gen_range(0..(depth_conn.backoff_ms / 2).max(1));
                        std::thread::sleep(Duration::from_millis(depth_conn.backoff_ms + jitter));
                        match depth_conn.reconnect() {
                            Ok(_) => break,
                            Err(_) => {
                                depth_conn.backoff_ms = (depth_conn.backoff_ms * 3 / 2).min(10_000);
                                continue;
                            }
                        }
                    }
                    break;
                }
                Ok(n) => {
                    depth_conn.last_rx_at = Instant::now();
                    depth_conn.ws_buf.extend_from_slice(&depth_conn.tmp[..n]);
                    
                    loop {
                        let Ok((consumed, opcode, payload)) = parse_ws_frame(&depth_conn.ws_buf) else {
                            break;
                        };
                        
                        // Copy payload before draining buffer to avoid borrowing issues
                        let payload_vec = payload.to_vec();
                        depth_conn.ws_buf.drain(..consumed);
                        
                        let mut do_reconnect_after_drain = false;
                        
                        match opcode {
                            0x1 => {
                                // text JSON frame
                                let payload_str = std::str::from_utf8(&payload_vec).unwrap_or("<non-utf8>");
                                
                                // Check if this is a depthUpdate message
                                let is_depth_update = payload_str.contains("\"e\":\"depthUpdate\"") ||
                                    payload_str.contains("\"eventType\":\"depthUpdate\"");
                                
                                if !depth_conn.printed_first_msg_once {
                                    depth_conn.printed_first_msg_once = true;
                                    if let Ok(v) = serde_json::from_slice::<Value>(&payload_vec) {
                                        let data = v.get("data").unwrap_or(&v);
                                        let e = data.get("e").and_then(|x| x.as_str()).unwrap_or("");
                                        let u_val = data.get("U").and_then(|x| x.as_u64()).unwrap_or(0);
                                        let u = data.get("u").and_then(|x| x.as_u64()).unwrap_or(0);
                                        let pu = data.get("pu").and_then(|x| x.as_u64());
                                        eprintln!(
                                            "[debug-first-msg] stream=depth e={} U={} u={} pu={:?} len={}",
                                            e,
                                            u_val,
                                            u,
                                            pu,
                                            payload_vec.len()
                                        );
                                    } else {
                                        eprintln!(
                                            "[debug-first-msg] stream=depth parse-failed len={} raw_prefix={}",
                                            payload_vec.len(),
                                            &payload_str[..payload_str.len().min(256)]
                                        );
                                    }
                                }

                                if !depth_conn.first_depth_received && is_depth_update {
                                    // Buffer this first depthUpdate message
                                    depth_conn.buffered_messages.push(payload_vec.clone());
                                    depth_conn.first_depth_received = true;
                                    eprintln!("[depth] received first depthUpdate, fetching snapshot");
                                    
                                    // Fetch snapshot and write it + buffered messages
                                    if let Err(e) = depth_conn.fetch_and_write_snapshot("BTCUSDT") {
                                        eprintln!("[depth] snapshot fetch failed: {e:#}");
                                    }
                                } else if depth_conn.snapshot_fetched {
                                    // Write directly to file
                                    depth_conn.write_message(&payload_vec)?;
                                } else {
                                    // Buffer messages until snapshot is fetched
                                    depth_conn.buffered_messages.push(payload_vec);
                                    if depth_conn.buffered_messages.len() >= 8192 {
                                        eprintln!("[depth] buffer overflow, clearing buffer");
                                        depth_conn.buffered_messages.clear();
                                    }
                                }
                            }
                            0x9 => {
                                // ping -> pong
                                let pong = create_masked_control_frame(0x0A, &payload_vec);
                                let _ = depth_conn.tls.write_all(&pong);
                                let _ = depth_conn.tls.flush();
                            }
                            0x8 => {
                                // close
                                eprintln!("[ws] close depth ({} bytes)", payload_vec.len());
                                do_reconnect_after_drain = true;
                            }
                            _ => {}
                        }
                        
                        if do_reconnect_after_drain {
                            let mut rng = rand::thread_rng();
                            loop {
                                let jitter = rng.gen_range(0..(depth_conn.backoff_ms / 2).max(1));
                                std::thread::sleep(Duration::from_millis(depth_conn.backoff_ms + jitter));
                                match depth_conn.reconnect() {
                                    Ok(_) => break,
                                    Err(_) => {
                                        depth_conn.backoff_ms = (depth_conn.backoff_ms * 3 / 2).min(10_000);
                                        continue;
                                    }
                                }
                            }
                            break;
                        }
                    }
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(_) => {
                    eprintln!("[ws] read error depth -> reconnect");
                    let mut rng = rand::thread_rng();
                    loop {
                        let jitter = rng.gen_range(0..(depth_conn.backoff_ms / 2).max(1));
                        std::thread::sleep(Duration::from_millis(depth_conn.backoff_ms + jitter));
                        match depth_conn.reconnect() {
                            Ok(_) => break,
                            Err(_) => {
                                depth_conn.backoff_ms = (depth_conn.backoff_ms * 3 / 2).min(10_000);
                                continue;
                            }
                        }
                    }
                    break;
                }
            }
        }
        
        // Process depth10 stream
        loop {
            match depth10_conn.tls.read(&mut depth10_conn.tmp) {
                Ok(0) => {
                    eprintln!("[ws] EOF depth10 -> reconnect");
                    let mut rng = rand::thread_rng();
                    loop {
                        let jitter = rng.gen_range(0..(depth10_conn.backoff_ms / 2).max(1));
                        std::thread::sleep(Duration::from_millis(depth10_conn.backoff_ms + jitter));
                        match depth10_conn.reconnect() {
                            Ok(_) => break,
                            Err(_) => {
                                depth10_conn.backoff_ms = (depth10_conn.backoff_ms * 3 / 2).min(10_000);
                                continue;
                            }
                        }
                    }
                    break;
                }
                Ok(n) => {
                    depth10_conn.last_rx_at = Instant::now();
                    depth10_conn.ws_buf.extend_from_slice(&depth10_conn.tmp[..n]);
                    
                    loop {
                        let Ok((consumed, opcode, payload)) = parse_ws_frame(&depth10_conn.ws_buf) else {
                            break;
                        };
                        
                        // Copy payload before draining buffer to avoid borrowing issues
                        let payload_vec = payload.to_vec();
                        depth10_conn.ws_buf.drain(..consumed);
                        
                        let mut do_reconnect_after_drain = false;
                        
                        match opcode {
                            0x1 => {
                                // text JSON frame - write directly to file
                                if !depth10_conn.printed_first_msg_once {
                                    depth10_conn.printed_first_msg_once = true;
                                    if let Ok(v) = serde_json::from_slice::<Value>(&payload_vec) {
                                        let data = v.get("data").unwrap_or(&v);
                                        let e = data.get("e").and_then(|x| x.as_str()).unwrap_or("");
                                        let u_val = data.get("U").and_then(|x| x.as_u64()).unwrap_or(0);
                                        let u = data.get("u").and_then(|x| x.as_u64()).unwrap_or(0);
                                        let pu = data.get("pu").and_then(|x| x.as_u64());
                                        let last_update_id = data.get("lastUpdateId").and_then(|x| x.as_u64()).unwrap_or(0);
                                        eprintln!(
                                            "[debug-first-msg] stream=depth10 e={} U={} u={} pu={:?} lastUpdateId={} len={}",
                                            e,
                                            u_val,
                                            u,
                                            pu,
                                            last_update_id,
                                            payload_vec.len()
                                        );
                                    } else {
                                        let payload_str = std::str::from_utf8(&payload_vec).unwrap_or("<non-utf8>");
                                        eprintln!(
                                            "[debug-first-msg] stream=depth10 parse-failed len={} raw_prefix={}",
                                            payload_vec.len(),
                                            &payload_str[..payload_str.len().min(256)]
                                        );
                                    }
                                }
                                depth10_conn.write_message(&payload_vec)?;
                            }
                            0x9 => {
                                // ping -> pong
                                let pong = create_masked_control_frame(0x0A, &payload_vec);
                                let _ = depth10_conn.tls.write_all(&pong);
                                let _ = depth10_conn.tls.flush();
                            }
                            0x8 => {
                                // close
                                eprintln!("[ws] close depth10 ({} bytes)", payload_vec.len());
                                do_reconnect_after_drain = true;
                            }
                            _ => {}
                        }
                        
                        if do_reconnect_after_drain {
                            let mut rng = rand::thread_rng();
                            loop {
                                let jitter = rng.gen_range(0..(depth10_conn.backoff_ms / 2).max(1));
                                std::thread::sleep(Duration::from_millis(depth10_conn.backoff_ms + jitter));
                                match depth10_conn.reconnect() {
                                    Ok(_) => break,
                                    Err(_) => {
                                        depth10_conn.backoff_ms = (depth10_conn.backoff_ms * 3 / 2).min(10_000);
                                        continue;
                                    }
                                }
                            }
                            break;
                        }
                    }
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(_) => {
                    eprintln!("[ws] read error depth10 -> reconnect");
                    let mut rng = rand::thread_rng();
                    loop {
                        let jitter = rng.gen_range(0..(depth10_conn.backoff_ms / 2).max(1));
                        std::thread::sleep(Duration::from_millis(depth10_conn.backoff_ms + jitter));
                        match depth10_conn.reconnect() {
                            Ok(_) => break,
                            Err(_) => {
                                depth10_conn.backoff_ms = (depth10_conn.backoff_ms * 3 / 2).min(10_000);
                                continue;
                            }
                        }
                    }
                    break;
                }
            }
        }
        
        // Handle rotate / idle
        if depth_rotate || depth_idle {
            eprintln!(
                "[ws] depth {}",
                if depth_rotate { "rotate -> reconnect" } else { "idle -> reconnect" }
            );
            let _ = depth_conn.reconnect();
        }
        if depth10_rotate || depth10_idle {
            eprintln!(
                "[ws] depth10 {}",
                if depth10_rotate { "rotate -> reconnect" } else { "idle -> reconnect" }
            );
            let _ = depth10_conn.reconnect();
        }
    }
}

