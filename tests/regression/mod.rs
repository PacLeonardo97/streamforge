//! Permanent user-reported regressions, explicitly registered and checked.
#[cfg(feature = "torrent")]
#[path = "../fixtures/dht_udp.rs"]
mod dht_udp;
#[cfg(feature = "torrent")]
#[path = "../fixtures/local_seed.rs"]
mod fixture;
#[cfg(feature = "ffmpeg")]
#[path = "../fixtures/media.rs"]
mod media_fixture;
#[cfg(feature = "torrent")]
#[path = "20261203_080416_rejectOversizedStorage.rs"]
mod regression_20261203_080416_reject_oversized_storage;
#[cfg(feature = "torrent")]
#[path = "20261203_080417_distinguishPlayableBytes.rs"]
mod regression_20261203_080417_distinguish_playable_bytes;
#[cfg(feature = "torrent")]
#[path = "20261203_080418_boundSessionOwnership.rs"]
mod regression_20261203_080418_bound_session_ownership;
#[cfg(feature = "ffmpeg")]
#[path = "20261203_091411_pcmCodecDelayAndDeterministicWav.rs"]
mod regression_20261203_091411_pcm_codec_delay_and_deterministic_wav;
#[path = "20261204_100018_rejectVulnerableCryptoGraph.rs"]
mod regression_20261204_100018_reject_vulnerable_crypto_graph;
#[cfg(feature = "ffmpeg")]
#[path = "20261204_102949_boundMediaFutureStack.rs"]
mod regression_20261204_102949_bound_media_future_stack;
#[cfg(feature = "torrent")]
#[path = "20261204_230405_preserveTorrentHashAdmission.rs"]
mod regression_20261204_230405_preserve_torrent_hash_admission;

#[cfg(feature = "ffmpeg")]
#[path = "20261204_000213_rejectExistingConversionOutput.rs"]
mod regression_20261204_000213_reject_existing_conversion_output;

#[cfg(feature = "ffmpeg")]
#[path = "20261205_001410_rejectRtpPortCollision.rs"]
mod regression_20261205_001410_reject_rtp_port_collision;

#[path = "20261205_003328_normalizeWindowsPackagePaths.rs"]
mod regression_20261205_003328_normalize_windows_package_paths;

#[path = "20261205_011100_allowOwnerReleaseApproval.rs"]
mod regression_20261205_011100_allow_owner_release_approval;

#[path = "20261205_022946_requireExactReleaseCommit.rs"]
mod regression_20261205_022946_require_exact_release_commit;

#[cfg(feature = "torrent")]
#[path = "20261205_043539_preserveMagnetMetadata.rs"]
mod regression_20261205_043539_preserve_magnet_metadata;

#[cfg(feature = "torrent")]
#[path = "20261205_044330_boundProgressivePieceCache.rs"]
mod regression_20261205_044330_bound_progressive_piece_cache;

#[cfg(feature = "torrent")]
#[path = "20261205_044508_readProgressiveTorrentRanges.rs"]
mod regression_20261205_044508_read_progressive_torrent_ranges;

#[cfg(feature = "torrent")]
#[path = "20261205_145414_joinRangeBridgeCleanup.rs"]
mod regression_20261205_145414_join_range_bridge_cleanup;

#[cfg(feature = "torrent")]
#[path = "20261205_151314_rejectPrivatePublicDiscovery.rs"]
mod regression_20261205_151314_reject_private_public_discovery;

#[cfg(feature = "rtp")]
#[path = "20261207_120632_distinguishReleasedUdpPortsFromReallocation.rs"]
mod regression_20261207_120632_distinguish_released_udp_ports_from_reallocation;

#[cfg(feature = "ffmpeg")]
#[path = "20261207_120703_rejectJsonRawMarkerRecursion.rs"]
mod regression_20261207_120703_reject_json_raw_marker_recursion;

#[cfg(feature = "torrent")]
#[path = "20261207_120816_surviveDhtPeerUnreachable.rs"]
mod regression_20261207_120816_survive_dht_peer_unreachable;

#[cfg(feature = "torrent")]
#[path = "20261208_152400_preserveCanonicalBtihPrefix.rs"]
mod regression_20261208_152400_preserve_canonical_btih_prefix;

#[cfg(all(feature = "ffmpeg", feature = "rtp"))]
#[path = "20261208_153724_finishFiniteRtpReader.rs"]
mod regression_20261208_153724_finish_finite_rtp_reader;

#[cfg(feature = "torrent")]
#[path = "20261217_184211_enforceTorrentDestinationPolicy.rs"]
mod regression_20261217_184211_enforce_torrent_destination_policy;

#[cfg(feature = "rtp")]
#[path = "20261217_233900_retryReservedRtcpPort.rs"]
mod regression_20261217_233900_retry_reserved_rtcp_port;

#[cfg(all(feature = "torrent", feature = "http"))]
#[path = "20261219_212827_restoreTorrentPeerDiscoveryAndDhtBootstrap.rs"]
mod regression_20261219_212827_restore_torrent_peer_discovery_and_dht_bootstrap;

#[cfg(feature = "ffmpeg")]
#[path = "20261228_155000_preventTerminalEventBackpressureDeadlock.rs"]
mod regression_20261228_155000_prevent_terminal_event_backpressure_deadlock;
