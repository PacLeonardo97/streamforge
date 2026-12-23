//! Repeatable benchmark comparing FFmpeg CLI vs native (`ac-ffmpeg`) and
//! HTTP unpooled vs pooled + Range seekable reads on local deterministic fixtures.
//!
//! Run a single isolated mode via `--mode <mode>` to measure per-backend RSS/latency
//! in separate OS processes:
//! - `cli-probe`
//! - `native-probe`
//! - `cli-pcm`
//! - `native-pcm`
//! - `http-unpooled` (full-body reads without client pooling)
//! - `http-pooled` (full-body reads with warm pinned client + TCP keep-alive)
//! - `http-range-seek` (50 random-offset HTTP Range seeks on 256 KiB payload)
//! - `all` (default)
use std::{
    io::SeekFrom,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use streamforge_rs::{
    CancellationToken, Reader, Source, SourceProvider,
    ffmpeg::{
        Config as CliConfig, Ffmpeg,
        native::{NativeConfig, NativeFfmpeg},
    },
    http::{Config as HttpConfig, HttpProvider},
};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mode = args
        .windows(2)
        .find(|w| w[0] == "--mode")
        .map(|w| w[1].as_str())
        .unwrap_or("all")
        .to_string();
    let fixture_arg = args
        .windows(2)
        .find(|w| w[0] == "--fixture")
        .map(|w| w[1].clone());

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(run(&mode, fixture_arg.as_deref()));
}

async fn read_headers(socket: &mut tokio::net::TcpStream) -> Option<String> {
    let mut buf = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = socket.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    Some(String::from_utf8_lossy(&buf).into_owned())
}

fn parse_range_start(req: &str) -> Option<usize> {
    for line in req.lines() {
        if let Some((k, v)) = line.split_once(':')
            && k.eq_ignore_ascii_case("range")
            && let Some(rest) = v.trim().strip_prefix("bytes=")
            && let Some((start, _)) = rest.split_once('-')
        {
            return start.trim().parse().ok();
        }
    }
    None
}

async fn ensure_fixture(dir: &Path) -> std::path::PathBuf {
    let fixture = dir.join("bench.mkv");
    let status = tokio::process::Command::new("ffmpeg")
        .args([
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc=duration=2:size=160x120:rate=25",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=2:sample_rate=48000",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-ac",
            "2",
        ])
        .arg(&fixture)
        .status()
        .await
        .unwrap();
    assert!(status.success());
    fixture
}

async fn run(mode: &str, fixture_arg: Option<&str>) {
    println!(
        "env: mode={mode} arch={} os={} profile=release",
        std::env::consts::ARCH,
        std::env::consts::OS
    );

    let cancel = CancellationToken::new();
    let needs_media = matches!(
        mode,
        "all" | "cli-probe" | "native-probe" | "cli-pcm" | "native-pcm"
    );
    let _temp_dir = needs_media
        .then(|| tempfile::tempdir().unwrap())
        .filter(|_| fixture_arg.is_none());
    let fixture = if needs_media {
        if let Some(path) = fixture_arg {
            Some(std::path::PathBuf::from(path))
        } else {
            Some(ensure_fixture(_temp_dir.as_ref().unwrap().path()).await)
        }
    } else {
        None
    };

    let probe_iters = 20u32;
    let pcm_iters = 10u32;

    if matches!(mode, "all" | "cli-probe") {
        let cli = Ffmpeg::new(CliConfig::default()).unwrap();
        let path = fixture.as_ref().unwrap();
        let t0 = Instant::now();
        for _ in 0..probe_iters {
            let _ = cli.probe(path, &cancel).await.unwrap();
        }
        let elapsed = t0.elapsed();
        println!(
            "cli_probe: iters={probe_iters} total_ms={:.3} ms_per_op={:.3} ops_per_sec={:.2}",
            elapsed.as_secs_f64() * 1000.0,
            elapsed.as_secs_f64() * 1000.0 / f64::from(probe_iters),
            f64::from(probe_iters) / elapsed.as_secs_f64()
        );
    }

    if matches!(mode, "all" | "native-probe") {
        let native = NativeFfmpeg::new(NativeConfig::default()).unwrap();
        let path = fixture.as_ref().unwrap();
        let t0 = Instant::now();
        for _ in 0..probe_iters {
            let _ = native.probe(path, &cancel).await.unwrap();
        }
        let elapsed = t0.elapsed();
        println!(
            "native_probe: iters={probe_iters} total_ms={:.3} ms_per_op={:.3} ops_per_sec={:.2}",
            elapsed.as_secs_f64() * 1000.0,
            elapsed.as_secs_f64() * 1000.0 / f64::from(probe_iters),
            f64::from(probe_iters) / elapsed.as_secs_f64()
        );
    }

    if matches!(mode, "all" | "cli-pcm") {
        let cli = Ffmpeg::new(CliConfig::default()).unwrap();
        let path = fixture.as_ref().unwrap();
        let t0 = Instant::now();
        let mut total_bytes = 0usize;
        for _ in 0..pcm_iters {
            total_bytes += cli
                .pcm(path, Duration::from_millis(500), 1, 16_000, &cancel)
                .await
                .unwrap()
                .len();
        }
        let elapsed = t0.elapsed();
        println!(
            "cli_pcm: iters={pcm_iters} bytes={total_bytes} total_ms={:.3} ms_per_op={:.3} mib_per_sec={:.2}",
            elapsed.as_secs_f64() * 1000.0,
            elapsed.as_secs_f64() * 1000.0 / f64::from(pcm_iters),
            (total_bytes as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64()
        );
    }

    if matches!(mode, "all" | "native-pcm") {
        let native = NativeFfmpeg::new(NativeConfig::default()).unwrap();
        let path = fixture.as_ref().unwrap();
        let t0 = Instant::now();
        let mut total_bytes = 0usize;
        for _ in 0..pcm_iters {
            total_bytes += native
                .pcm(path, Duration::from_millis(500), 1, 16_000, &cancel)
                .await
                .unwrap()
                .len();
        }
        let elapsed = t0.elapsed();
        println!(
            "native_pcm: iters={pcm_iters} bytes={total_bytes} total_ms={:.3} ms_per_op={:.3} mib_per_sec={:.2}",
            elapsed.as_secs_f64() * 1000.0,
            elapsed.as_secs_f64() * 1000.0 / f64::from(pcm_iters),
            (total_bytes as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64()
        );
    }

    let needs_http = matches!(
        mode,
        "all" | "http-unpooled" | "http-pooled" | "http-range-seek"
    );
    if !needs_http {
        return;
    }

    // HTTP local keep-alive Range server (64 KiB payload for full-body pooled vs unpooled comparison,
    // 256 KiB payload for Range seeks).
    let payload_size = if mode == "http-range-seek" {
        256 * 1024
    } else {
        64 * 1024
    };
    let payload = Arc::new(vec![0x5Au8; payload_size]);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let accepted_srv = Arc::clone(&accepted);
    let payload_srv = Arc::clone(&payload);

    let server = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            accepted_srv.fetch_add(1, Ordering::Relaxed);
            let payload_srv = Arc::clone(&payload_srv);
            tokio::spawn(async move {
                while let Some(req) = read_headers(&mut socket).await {
                    let start = parse_range_start(&req).unwrap_or(0);
                    let slice = &payload_srv[start..];
                    let end = payload_srv.len() - 1;
                    let hdr = format!(
                        "HTTP/1.1 206 Partial Content\r\nETag: \"bench-v1\"\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\n\r\n",
                        payload_srv.len(),
                        slice.len()
                    );
                    if socket.write_all(hdr.as_bytes()).await.is_err()
                        || socket.write_all(slice).await.is_err()
                    {
                        break;
                    }
                }
            });
        }
    });

    let http_iters = 50u32;
    let src = Source::Http(format!("http://{addr}/blob").parse().unwrap());
    let cfg = HttpConfig {
        allowed: vec![addr],
        connections: 4,
        response_bytes: 512 * 1024,
        timeout: Duration::from_secs(10),
        dns_addresses: 4,
    };

    if matches!(mode, "all" | "http-unpooled") {
        let provider = HttpProvider::new(cfg.clone()).unwrap();
        let t0 = Instant::now();
        let mut total_bytes = 0usize;
        for _ in 0..http_iters {
            provider.invalidate_pool();
            let opened = provider.open(&src, &cancel).await.unwrap();
            let Reader::Seekable(mut r) = opened.reader else {
                panic!("expected seekable");
            };
            let mut body = Vec::with_capacity(payload_size);
            r.read_to_end(&mut body).await.unwrap();
            total_bytes += body.len();
        }
        let elapsed = t0.elapsed();
        let conns = accepted.swap(0, Ordering::Relaxed);
        println!(
            "http_unpooled: iters={http_iters} bytes={total_bytes} conns={conns} ms_per_op={:.3} mib_per_sec={:.2}",
            elapsed.as_secs_f64() * 1000.0 / f64::from(http_iters),
            (total_bytes as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64()
        );
    }

    if matches!(mode, "all" | "http-pooled") {
        let provider = HttpProvider::new(cfg.clone()).unwrap();
        let t0 = Instant::now();
        let mut total_bytes = 0usize;
        for _ in 0..http_iters {
            let opened = provider.open(&src, &cancel).await.unwrap();
            let Reader::Seekable(mut r) = opened.reader else {
                panic!("expected seekable");
            };
            let mut body = Vec::with_capacity(payload_size);
            r.read_to_end(&mut body).await.unwrap();
            total_bytes += body.len();
        }
        let elapsed = t0.elapsed();
        let conns = accepted.swap(0, Ordering::Relaxed);
        let stats = provider.pool_stats();
        println!(
            "http_pooled: iters={http_iters} bytes={total_bytes} conns={conns} hits={} ms_per_op={:.3} mib_per_sec={:.2}",
            stats.hits,
            elapsed.as_secs_f64() * 1000.0 / f64::from(http_iters),
            (total_bytes as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64()
        );
    }

    if matches!(mode, "all" | "http-range-seek") {
        let provider = HttpProvider::new(cfg).unwrap();
        let opened = provider.open(&src, &cancel).await.unwrap();
        let Reader::Seekable(mut r) = opened.reader else {
            panic!("expected seekable");
        };
        let t0 = Instant::now();
        for i in 0..http_iters {
            let max_offset = (payload_size - 4096) as u32;
            let offset = u64::from((i * 4096) % max_offset);
            r.seek(SeekFrom::Start(offset)).await.unwrap();
            let mut buf = [0u8; 1024];
            r.read_exact(&mut buf).await.unwrap();
        }
        let elapsed = t0.elapsed();
        let conns = accepted.swap(0, Ordering::Relaxed);
        println!(
            "http_range_seek: iters={http_iters} conns={conns} ms_per_op={:.3} ops_per_sec={:.2}",
            elapsed.as_secs_f64() * 1000.0 / f64::from(http_iters),
            f64::from(http_iters) / elapsed.as_secs_f64()
        );
    }

    server.abort();
}
