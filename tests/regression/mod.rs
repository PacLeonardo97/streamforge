//! Permanent user-reported regressions, explicitly registered and checked.
#[cfg(feature = "torrent")]
#[path = "../fixtures/local_seed.rs"]
mod fixture;
#[cfg(feature = "torrent")]
#[path = "20261203_080416_rejectOversizedStorage.rs"]
mod regression_20261203_080416_reject_oversized_storage;
#[cfg(feature = "torrent")]
#[path = "20261203_080417_distinguishPlayableBytes.rs"]
mod regression_20261203_080417_distinguish_playable_bytes;
#[cfg(feature = "torrent")]
#[path = "20261203_080418_boundSessionOwnership.rs"]
mod regression_20261203_080418_bound_session_ownership;
