# XPlayer integration branch

This branch preserves the protocol sources from XPlayer snapshot
8d9a751d80e4a3d7a8b6bc9ee012d0490ab608ff on upstream commit
278755ef64a4ed7ac89c0ac1fc30aacb1221b8d4.

The protocol library owns its headers, transport implementations, tests,
demo server, and development harness. XPlayer is a separate consuming
project and is never added by this repository's testing option.

CMake paths use xquic_SOURCE_DIR so the library and its tests can be built
standalone or with add_subdirectory from a parent project. The xquic-static,
xquic-static-debug and xquic library targets retain their existing behavior.
Parent applications must use the same compile definitions and headers as
the chosen protocol build.

The initial extracted snapshot has a known CUnit crash in
xqc_test_conn_early_data_reject. Extraction does not repair that behavior.
Protocol fixes must follow this repository's AGENTS.md and validation rules.

BoringSSL is this repository's submodule at third_party/boringssl,
pinned to e1379ff5eb8562274c3dbf68ce01fd5998fab356. Initialize it
with git submodule update --init --recursive. TLS ownership stays with
the protocol dependency, including when XPlayer embeds this project.
