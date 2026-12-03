//! Deterministic parser mutation smoke test, complementary to libFuzzer targets.
use streamforge_rs::{
    rtp::{Codec, Continuity, Packet},
    torrent::http::parse_range,
};
#[test]
fn mutated_packets_and_ranges_never_panic() {
    let mut seed = 0x546f_6f6c_6b69_7421u64;
    for length in 0..2048 {
        let mut bytes = vec![0; length];
        for b in &mut bytes {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            *b = seed as u8;
        }
        let _ = Packet::parse(&bytes);
        let mut continuity = Continuity::new(Codec::Vp8, 3000).unwrap();
        let _ = continuity.rewrite(&mut bytes);
        let _ = parse_range(&String::from_utf8_lossy(&bytes), seed);
    }
}
