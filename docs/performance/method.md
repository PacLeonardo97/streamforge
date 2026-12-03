# Recorded measurement method

Hardware: Apple M2 Pro, 17,179,869,184 bytes installed RAM. OS: Darwin 25.3.0,
ARM64. Compiler: Rust 1.100.1. No claim is made about other hardware.

Command:

```sh
/usr/bin/time -l cargo bench -p streamforge-rtp --bench rtp --locked --offline
```

Fixture: generated in memory, 1200-byte VP8 RTP packet, one million iterations
per operation, optimized bench profile. `black_box` inhibits eliminating inputs
and operations. The recorded release run reported 1.98 ns/parse and
7.69 ns/continuity rewrite. These are one-run observations, not universal limits,
production workload latency, or statistically established performance guarantees.

The time command recorded 0.38 s elapsed, 0.06 s user, 0.10 s system, maximum
resident set size 88,670,208 bytes and zero filesystem block outputs. Those resource
counters cover the Cargo invocation and its child processes; they do not isolate
library RSS, media CPU, physical temporary-disk use or pipeline startup latency.
The earlier sandbox attempt ran the benchmark but failed to obtain sysctl counters;
the successful record was rerun outside the sandbox.

fuzz-smoke.txt records a separate 10,000-run libFuzzer smoke execution. It was built
on the stable toolchain without coverage instrumentation or sanitizers; its runtime
warnings are retained. It is not evidence of a sanitizer/coverage-guided campaign.
