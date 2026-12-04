# Initial threat model and limitations

Sources, paths, container bytes, magnets, peer metadata, RTP packets and signaling
text are untrusted. Configuration and explicit network destination approval come
from the embedding application. Applications must bound and authenticate their
own signaling transport. The toolkit does not supply application authentication.

HTTP input uses explicit resolved-socket allowlists, pins DNS results, disables
redirects and proxies, and rejects URL userinfo and unsupported schemes. Allowlist
entries are powerful egress grants; never populate them from an untrusted request.
The bridge is loopback-only, with a random capability URL and bounded connection,
header, buffer and request lifetimes. Capability URLs must remain private.

Torrent RAM storage checks file count, total reservation, piece size and portable
relative paths before allocation. Payload storage never uses upstream filesystem
storage and therefore does not follow torrent paths on disk. Reservations include
payload lengths and bookkeeping charges; they do not include all upstream peer,
metadata, allocator or process overhead. Magnetic metadata has an upstream 32 MiB
per-peer limit and is only checked against the configured smaller cap after
resolution. It is not safe to describe that as a preallocation metadata quota.
Public discovery is explicit and must never be selected for a private magnet.
Tracker/DHT egress isolation is not fully implemented; public discovery is not yet
appropriate for an untrusted multi-tenant service.

FFmpeg receives literal arguments without a shell, uses an input protocol and
format allowlist, and captures bounded output. Playlist demuxers such as concat and
HLS are excluded. Local regular input files and explicit output paths are still
application-authorized filesystem capabilities. Conversion destinations are explicitly checked and atomically published without
replacement from private same-filesystem staging. Failure/cancellation removes only
owned staging, never the destination. Other explicitly consumer-owned download
files retain their own lifecycle. Output files currently have
no hard byte quota; process timeout is not a disk quota. RTP targets are explicit
literal socket addresses. UDP provides neither delivery acknowledgement nor
confidentiality; use the WebRTC transport when encrypted peer delivery is needed.

WebRTC queues/viewer counts/packet sizes/signaling sizes have limits. Peer cleanup
requires explicit asynchronous shutdown for awaited completion. TLS provider
selection is an explicit application startup action. No security claim is made
for upstream dependencies currently rejected by the audit.

See audit.json and deny.json for the actual tool reports. Security policy failures
remain failures; no ignored advisories, license exceptions or passing-security
claims have been added. These JSON reports contain RustSec advisory data; advisory
entries include their attribution URLs and respective licenses.
