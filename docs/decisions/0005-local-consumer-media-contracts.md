# ADR 0005: Local consumer media contracts

Status: accepted for local validation. Date: 2026-12-04.

SoundBot consumes the existing local streamforge-rs package with full features.
Generic missing capabilities are added to the library without TeamSpeak types:
PNG/JPEG thumbnail encoding, probing an owned HTTP bridge without materializing
the media file, explicit WebRTC stream ID/media order, send-only tracks, and
disconnecting current viewers without permanently shutting down admission.

Network probing accepts a borrowed library-created Bridge, never an arbitrary
URL. This preserves a narrow network boundary: the bridge binds loopback, serves
one owned RangeSource and cannot redirect FFprobe elsewhere. This method exists
only with both ffmpeg and torrent features. Local-file probing retains its
existing protocol and container allowlists. Thumbnail methods return bounded
encoded bytes; writing application-owned JPEG paths stays in the consumer.

WebRTC configuration defaults retain the previous media order and stream name.
Applications can select audio-first SDP and their own constrained stream ID.
Both tracks are send-only. Config struct literals without struct update syntax
must supply the two added fields; consumers using Config::default() are unchanged.
No application authentication or signaling transport enters the library.
disconnect_all closes current viewers; shutdown also cancels future admission.
Callers serialize disconnect_all with offers when they require an empty snapshot.

SoundBot retains TeamSpeak signaling, authentication, REST/WS, SQLite, queue,
control orchestration, validated hardware policies and secure torrent discovery.
Its ManagedTorrent reader implements the public RangeSource contract, so the
library owns bounded HTTP parsing, connections and request cleanup without
replacing a stronger consumer discovery/security boundary with incomplete policy.
Full large-movie RAM/cache, DHT persistence and live yt-dlp pipe contracts remain
outside the demonstrated library replacement scope and must not be claimed.

Consumer Clippy exposed 17,608-byte probe futures due to inline pipe buffers.
A permanent timestamped regression reproduced this before the fix. Two bounded
8-KiB pipe buffers are now heap-owned rather than retained inline in every parent
future. This bounds future state, not whole-process RSS or external FFmpeg memory.

This decision authorizes local integration only. Outstanding security advisories,
native platform coverage and real TeamSpeak validation remain release blockers.
