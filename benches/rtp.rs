//! Repeatable microbenchmark; reports observations without universal thresholds.
use std::{hint::black_box, time::Instant};
use streamforge_rs::rtp::{Codec, Continuity, Packet};
fn main() {
    let iterations = 1_000_000u64;
    let mut packet = vec![0x80, 96, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0x90, 0x80, 0x80, 0];
    packet.resize(1200, 17);
    let start = Instant::now();
    for _ in 0..iterations {
        black_box(Packet::parse(black_box(&packet)).unwrap());
    }
    let parse = start.elapsed();
    let mut continuity = Continuity::new(Codec::Vp8, 3000).unwrap();
    let start = Instant::now();
    for _ in 0..iterations {
        continuity.rewrite(black_box(&mut packet)).unwrap();
    }
    let rewrite = start.elapsed();
    println!(
        "fixture=1200-byte VP8 RTP, iterations={iterations}, profile=release, arch={}, os={}",
        std::env::consts::ARCH,
        std::env::consts::OS
    );
    println!(
        "parse_ns_per_packet={:.2}",
        parse.as_nanos() as f64 / iterations as f64
    );
    println!(
        "rewrite_ns_per_packet={:.2}",
        rewrite.as_nanos() as f64 / iterations as f64
    );
}
