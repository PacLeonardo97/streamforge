//! Regression: torrent ranges must be readable without allocating
//! or downloading the complete torrent payload.

use std::sync::atomic::{AtomicUsize, Ordering};
use streamforge_rs::torrent::progressive::{PieceLayout, ProgressiveReader};

#[test]
fn maps_ranges_across_piece_boundaries() {
    let layout = PieceLayout::new(100, 16).unwrap();

    let segment = layout.segment(14, 10).unwrap().unwrap();

    assert_eq!(segment.piece, 0);
    assert_eq!(segment.offset, 14);
    assert_eq!(segment.length, 2);

    let next = layout.segment(16, 8).unwrap().unwrap();

    assert_eq!(next.piece, 1);
    assert_eq!(next.offset, 0);
    assert_eq!(next.length, 8);
}

#[test]
fn final_piece_has_correct_length() {
    let layout = PieceLayout::new(100, 16).unwrap();

    assert_eq!(layout.piece_length(6).unwrap(), 4);
    assert!(layout.piece_length(7).is_err());

    let segment = layout.segment(98, 100).unwrap().unwrap();

    assert_eq!(segment.piece, 6);
    assert_eq!(segment.offset, 2);
    assert_eq!(segment.length, 2);
}

#[test]
fn handles_eof_and_invalid_ranges() {
    let layout = PieceLayout::new(100, 16).unwrap();

    assert!(layout.segment(100, 16).unwrap().is_none());
    assert!(layout.segment(0, 0).unwrap().is_none());
    assert!(layout.segment(101, 16).is_err());
    assert!(layout.segment(u64::MAX, 16).is_err());
}

#[test]
fn rejects_invalid_layouts() {
    assert!(PieceLayout::new(0, 16).is_err());
    assert!(PieceLayout::new(100, 0).is_err());
    assert!(PieceLayout::new(u64::MAX, 1).is_err());
}

#[test]
fn rejects_cache_smaller_than_a_piece() {
    let layout = PieceLayout::new(100, 16).unwrap();

    assert!(ProgressiveReader::new(layout, 15, 1).is_err());
    assert!(ProgressiveReader::new(layout, 16, 1).is_ok());
}

#[tokio::test]
async fn cache_hits_do_not_fetch_again() {
    let layout = PieceLayout::new(100, 16).unwrap();
    let reader = ProgressiveReader::new(layout, 32, 2).unwrap();

    let calls = AtomicUsize::new(0);
    let mut output = [0; 8];

    for _ in 0..10 {
        let count = reader
            .read_at(0, &mut output, |_| async {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok(vec![42; 16].into_boxed_slice())
            })
            .await
            .unwrap();

        assert_eq!(count, 8);
        assert_eq!(output, [42; 8]);
    }

    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn reads_only_the_requested_piece() {
    let layout = PieceLayout::new(100, 16).unwrap();
    let reader = ProgressiveReader::new(layout, 32, 2).unwrap();

    let mut output = [0; 8];

    let count = reader
        .read_at(30, &mut output, |piece| async move {
            assert_eq!(piece, 1);
            Ok(vec![7; 16].into_boxed_slice())
        })
        .await
        .unwrap();

    assert_eq!(count, 2);
    assert_eq!(&output[..2], &[7; 2]);
    assert_eq!(&output[2..], &[0; 6]);
}

#[tokio::test]
async fn seeks_within_a_hundred_gibibyte_payload() {
    const GIB: u64 = 1024 * 1024 * 1024;
    const PIECE: u64 = 1024 * 1024;

    let layout = PieceLayout::new(100 * GIB, PIECE).unwrap();
    let reader = ProgressiveReader::new(layout, 2 * PIECE, 2).unwrap();

    let calls = AtomicUsize::new(0);
    let mut output = [0; 4096];

    for offset in [0, 10 * GIB, 50 * GIB, 99 * GIB, 0] {
        let count = reader
            .read_at(offset, &mut output, |piece| {
                let calls = &calls;

                async move {
                    calls.fetch_add(1, Ordering::Relaxed);
                    Ok(vec![piece as u8; PIECE as usize].into_boxed_slice())
                }
            })
            .await
            .unwrap();

        assert_eq!(count, output.len());
        assert_eq!(output[0], (offset / PIECE) as u8);

        let stats = reader.stats().unwrap();

        assert!(stats.used_bytes <= 2 * PIECE);
        assert!(stats.pieces <= 2);
    }

    assert_eq!(calls.load(Ordering::Relaxed), 5);
    assert_eq!(reader.stats().unwrap().evictions, 3);
}

#[tokio::test]
async fn rejects_incorrect_provider_payloads() {
    let layout = PieceLayout::new(100, 16).unwrap();
    let reader = ProgressiveReader::new(layout, 32, 2).unwrap();

    let mut output = [0; 8];

    let result = reader
        .read_at(0, &mut output, |_| async {
            Ok(vec![1; 15].into_boxed_slice())
        })
        .await;

    assert!(result.is_err());
    assert_eq!(reader.stats().unwrap().used_bytes, 0);
    assert_eq!(output, [0; 8]);
}

#[tokio::test]
async fn eof_does_not_contact_provider() {
    let layout = PieceLayout::new(100, 16).unwrap();
    let reader = ProgressiveReader::new(layout, 32, 2).unwrap();

    let mut output = [0; 8];

    let count = reader
        .read_at(100, &mut output, |_| async {
            panic!("provider must not be called at EOF")
        })
        .await
        .unwrap();

    assert_eq!(count, 0);
}
