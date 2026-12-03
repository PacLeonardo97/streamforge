# ADR 0003: Explicit process TLS selection for WebRTC

Status: accepted. Date: 2026-12-03.

The combined dependency graph enables both ring and aws-lc-rs for Rustls. An
isolated WebRTC test passed, while an all-feature test exposed an upstream panic
when the process provider was ambiguous. Library constructors must not silently
install a global provider.

Require the embedding application to select one before Publisher::new. Return a
configuration error when none was selected. Supply an explicitly named optional
install_ring_crypto_provider helper for application startup; document its global
effect and return an error on an already-selected provider. Tests and runnable
applications perform this action explicitly. HTTP source clients independently
build their local TLS configuration with an explicit ring provider and platform
certificate verifier.

This addresses provider selection, not the separate cryptographic dependency
advisories reported by cargo-audit. Those advisories remain release blockers.
