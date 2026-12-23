//! Repeatable benchmark comparing FFmpeg CLI vs native (`ac-ffmpeg`) and
//! HTTP unpooled vs pooled + Range seekable reads on local deterministic fixtures.
use std::{
    io::SeekFrom,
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
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(run());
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

async fn run() {
    println!(
        "env: arch={} os={} profile=release",
        std::env::consts::ARCH,
        std::env::consts::OS
    );

    // 1. FFmpeg CLI vs Native benchmark
    let dir = tempfile::tempdir().unwrap();
    let fixture = dir.path().join("bench.mkv");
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

    let cli = Ffmpeg::new(CliConfig::default()).unwrap();
    let native = NativeFfmpeg::new(NativeConfig::default()).unwrap();
    let cancel = CancellationToken::new();

    let probe_iters = 20u32;
    let t0 = Instant::now();
    for _ in 0..probe_iters {
        let _ = cli.probe(&fixture, &cancel).await.unwrap();
    }
    let cli_probe = t0.elapsed();

    let t0 = Instant::now();
    for _ in 0..probe_iters {
        let _ = native.probe(&fixture, &cancel).await.unwrap();
    }
    let native_probe = t0.elapsed();

    let pcm_iters = 10u32;
    let t0 = Instant::now();
    for _ in 0..pcm_iters {
        let _ = cli
            .pcm(&fixture, Duration::from_millis(500), 1, 16_000, &cancel)
            .await
            .unwrap();
    }
    let cli_pcm = t0.elapsed();

    let t0 = Instant::now();
    for _ in 0..pcm_iters {
        let _ = native
            .pcm(&fixture, Duration::from_millis(500), 1, 16_000, &cancel)
            .await
            .unwrap();
    }
    let native_pcm = t0.elapsed();

    println!(
        "ffmpeg_probe_cli_ms_per_op={:.3} ffmpeg_probe_native_ms_per_op={:.3} speedup={:.2}x",
        cli_probe.as_secs_f64() * 1000.0 / f64::from(probe_iters),
        native_probe.as_secs_f64() * 1000.0 / f64::from(probe_iters),
        cli_probe.as_secs_f64() / native_probe.as_secs_f64()
    );
    println!(
        "ffmpeg_pcm_cli_ms_per_op={:.3} ffmpeg_pcm_native_ms_per_op={:.3} speedup={:.2}x",
        cli_pcm.as_secs_f64() * 1000.0 / f64::from(pcm_iters),
        native_pcm.as_secs_f64() * 1000.0 / f64::from(pcm_iters),
        cli_pcm.as_secs_f64() / native_pcm.as_secs_f64()
    );

    // 2. HTTP unpooled vs pooled + Range seekable benchmark
    let payload = Arc::new(vec![0x5Au8; 256 * 1024]);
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

    // Unpooled (invalidate before each open)
    let provider = HttpProvider::new(cfg.clone()).unwrap();
    let t0 = Instant::now();
    for _ in 0..http_iters {
        provider.invalidate_pool();
        let opened = provider.open(&src, &cancel).await.unwrap();
        let Reader::Seekable(mut r) = opened.reader else {
            panic!("expected seekable");
        };
        let mut buf = [0u8; 4096];
        r.read_exact(&mut buf).await.unwrap();
    }
    let unpooled = t0.elapsed();
    let unpooled_conns = accepted.swap(0, Ordering::Relaxed);

    // Pooled (warm client + keep-alive)
    let provider = HttpProvider::new(cfg).unwrap();
    let t0 = Instant::now();
    for _ in 0..http_iters {
        let opened = provider.open(&src, &cancel).await.unwrap();
        let Reader::Seekable(mut r) = opened.reader else {
            panic!("expected seekable");
        };
        let mut buf = [0u8; 4096];
        r.read_exact(&mut buf).await.unwrap();
    }
    let pooled = t0.elapsed();
    let pooled_conns = accepted.swap(0, Ordering::Relaxed);
    let stats = provider.pool_stats();

    // Range seeks on one opened seekable reader
    let opened = provider.open(&src, &cancel).await.unwrap();
    let Reader::Seekable(mut r) = opened.reader else {
        panic!("expected seekable");
    };
    let t0 = Instant::now();
    for i in 0..http_iters {
        let offset = u64::from((i * 4096) % (200 * 1024));
        r.seek(SeekFrom::Start(offset)).await.unwrap();
        let mut buf = [0u8; 1024];
        r.read_exact(&mut buf).await.unwrap();
    }
    let range_seeks = t0.elapsed();

    println!(
        "http_open_unpooled_ms={:.3} (conns={unpooled_conns}) http_open_pooled_ms={:.3} (conns={pooled_conns}, hits={}) speedup={:.2}x",
        unpooled.as_secs_f64() * 1000.0 / f64::from(http_iters),
        pooled.as_secs_f64() * 1000.0 / f64::from(http_iters),
        stats.hits,
        unpooled.as_secs_f64() / pooled.as_secs_f64()
    );
    println!(
        "http_range_seek_ms_per_op={:.3} (iters={http_iters})",
        range_seeks.as_secs_f64() * 1000.0 / f64::from(http_iters)
    );

    server.abort();
}
