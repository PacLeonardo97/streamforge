# Progressive torrent transport

## Upstream

- Package: librqbit 9.1.0
- Revision: 4309d38769ef93f6ee4f01a1ab147009a197fa8f
- License: Apache-2.0
- Source: vendor/librqbit

## Implemented

- Configurable read-ahead.
- Progressive-only scheduling.
- Bounded in-flight verification.
- Storage admission.
- Piece eviction contracts.
- Failed-piece cleanup.
- Atomic piece publication.
- Bounded progressive storage adapter.

## Pending

- Safe reclamation after peer disconnection.
- Automatic eviction.
- Empty progressive storage initialization.
- Production Engine integration.
- End-to-end bounded storage validation.
- Publishable transport dependency.

The local Cargo patch is a development mechanism.
The production Engine still uses its previous storage implementation.
