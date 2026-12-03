# Legal local fixtures

No media or third-party magnets are stored in this repository. Tests generate
small sine-wave/test-pattern WebM files with real FFmpeg in owned temporary
directories. Torrent tests seed generated deterministic bytes or those generated
WebM files on loopback with DHT, trackers and local multicast disabled. Temporary
fixtures are removed by their test owners; consumer-owned input files are retained.
