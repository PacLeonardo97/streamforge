# Performance scope

The registered `rtp` benchmark measures parsing and continuity rewriting of a
1200-byte VP8 RTP packet over one million iterations. Actual results and hardware
are recorded under docs/performance. No startup, seek, sustained media throughput,
A/V drift, long-running RSS or temporary-disk stability claim follows from this
microbenchmark. Those acceptance measurements remain outstanding.
