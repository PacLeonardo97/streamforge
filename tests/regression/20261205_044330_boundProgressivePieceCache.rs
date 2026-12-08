//! Regression: progressive torrent storage must not grow
//! proportionally to the complete torrent payload.
//! Active readers must retain valid data during eviction.

use streamforge_rs::torrent::cache::PieceCache;

fn piece(size: usize, value: u8) -> Box<[u8]> {
    vec![value; size].into_boxed_slice()
}

#[test]
fn sequential_streaming_keeps_cache_bounded() {
    let cache = PieceCache::new(1024, 4).unwrap();

    for id in 0..4096 {
        let lease = cache.insert_verified(id, piece(256, 42)).unwrap();

        assert_eq!(lease.as_bytes(), &[42; 256]);

        drop(lease);

        let stats = cache.stats().unwrap();

        assert!(stats.used_bytes <= 1024);
        assert!(stats.pieces <= 4);
    }

    assert_eq!(cache.stats().unwrap().evictions, 4092);
    assert!(cache.get(0).unwrap().is_none());
    assert!(cache.get(4095).unwrap().is_some());
}

#[test]
fn active_readers_prevent_eviction() {
    let cache = PieceCache::new(8, 2).unwrap();

    let first = cache.insert_verified(1, piece(4, 1)).unwrap();
    let second = cache.insert_verified(2, piece(4, 2)).unwrap();

    assert!(cache.insert_verified(3, piece(4, 3)).is_err());
    assert_eq!(cache.stats().unwrap().used_bytes, 8);

    drop(second);

    let third = cache.insert_verified(3, piece(4, 3)).unwrap();

    assert_eq!(first.as_bytes(), &[1; 4]);
    assert_eq!(third.as_bytes(), &[3; 4]);
    assert!(cache.get(2).unwrap().is_none());
}

#[test]
fn evicted_pieces_can_be_admitted_again() {
    let cache = PieceCache::new(4, 1).unwrap();

    drop(cache.insert_verified(1, piece(4, 1)).unwrap());
    drop(cache.insert_verified(2, piece(4, 2)).unwrap());

    assert!(cache.get(1).unwrap().is_none());

    let recovered = cache.insert_verified(1, piece(4, 1)).unwrap();

    assert_eq!(recovered.as_bytes(), &[1; 4]);
    assert_eq!(cache.stats().unwrap().used_bytes, 4);
}

#[test]
fn oversized_pieces_are_rejected_without_eviction() {
    let cache = PieceCache::new(8, 2).unwrap();

    drop(cache.insert_verified(1, piece(4, 1)).unwrap());

    assert!(cache.insert_verified(2, piece(9, 2)).is_err());
    assert!(cache.get(1).unwrap().is_some());
    assert_eq!(cache.stats().unwrap().evictions, 0);
}

#[test]
fn least_recently_used_piece_is_evicted() {
    let cache = PieceCache::new(8, 2).unwrap();

    drop(cache.insert_verified(1, piece(4, 1)).unwrap());
    drop(cache.insert_verified(2, piece(4, 2)).unwrap());

    drop(cache.get(1).unwrap());

    drop(cache.insert_verified(3, piece(4, 3)).unwrap());

    assert!(cache.get(1).unwrap().is_some());
    assert!(cache.get(2).unwrap().is_none());
}

#[test]
fn duplicate_pieces_do_not_duplicate_reservations() {
    let cache = PieceCache::new(8, 2).unwrap();

    let first = cache.insert_verified(1, piece(4, 1)).unwrap();
    let second = cache.insert_verified(1, piece(4, 1)).unwrap();

    assert_eq!(first.as_bytes(), second.as_bytes());
    assert_eq!(cache.stats().unwrap().used_bytes, 4);
    assert!(cache.insert_verified(1, piece(4, 9)).is_err());
}

#[test]
fn failed_admission_preserves_existing_entries() {
    let cache = PieceCache::new(8, 2).unwrap();

    let pinned = cache.insert_verified(1, piece(4, 1)).unwrap();
    drop(cache.insert_verified(2, piece(4, 2)).unwrap());

    assert!(cache.insert_verified(3, piece(6, 3)).is_err());

    assert!(cache.get(2).unwrap().is_some());
    assert_eq!(cache.stats().unwrap().evictions, 0);
    assert_eq!(pinned.as_bytes(), &[1; 4]);
}

#[test]
fn clearing_preserves_active_leases() {
    let cache = PieceCache::new(8, 2).unwrap();

    let pinned = cache.insert_verified(1, piece(4, 1)).unwrap();
    drop(cache.insert_verified(2, piece(4, 2)).unwrap());

    assert_eq!(cache.clear_unpinned().unwrap(), 1);
    assert_eq!(cache.stats().unwrap().used_bytes, 4);

    drop(pinned);

    assert_eq!(cache.clear_unpinned().unwrap(), 1);
    assert_eq!(cache.stats().unwrap().used_bytes, 0);
}

#[test]
fn invalid_cache_limits_are_rejected() {
    assert!(PieceCache::new(0, 1).is_err());
    assert!(PieceCache::new(1, 0).is_err());
}

#[test]
fn entry_count_is_independently_bounded() {
    let cache = PieceCache::new(1024, 2).unwrap();

    for id in 0..100 {
        drop(cache.insert_verified(id, piece(1, 1)).unwrap());
    }

    assert_eq!(cache.stats().unwrap().pieces, 2);
    assert_eq!(cache.stats().unwrap().used_bytes, 2);
}
