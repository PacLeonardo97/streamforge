# Fuzzing

Install cargo-fuzz and a nightly toolchain, then run from the workspace root:

```sh
cargo +nightly fuzz run packet_and_range -- -max_total_time=60 -max_len=65536
```

The target exercises malformed RTP headers, VP8 descriptors, segment restarts,
Range arithmetic and magnets. It performs no network I/O and embeds no media.
The deterministic `fuzz_smoke` Cargo integration target also exercises parser
mutations on the pinned stable toolchain. A passing mutation smoke test is not a
claim of completed coverage-guided fuzzing or sanitizer validation.
