# StreamForge backend distribution candidate

This is a modified, review-only distribution candidate, not an official upstream release.
Original code remains Apache-2.0; upstream copyright and notices are preserved.
Changes: package/distribution metadata renamed; root-only patches/workspace removed.
The engine additionally aliases the proposed registry transport package.
Engine implementation/features are unchanged. UTP candidate fixes per-connection metrics byte-length scope, removes a deprecated import and gates lazy_static to its metrics feature.
See the sibling PROVENANCE.json and existing modification notices for upstream origins.
