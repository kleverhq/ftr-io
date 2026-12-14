# Changelog

All notable changes to this project are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
This project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.1.0] - 2026-12-14

### Changed

- The reader and writer now support dictionaries with more than 64 MiB of UTF-8 text or more than 1,048,576 entries. Both keep the full dictionary in memory. Large dictionaries can exhaust available memory.
- Files that exceed either threshold require a newer reader than ftr-io 1.0.0. The FTR encoding and the 64 MiB limit per raw chunk are unchanged.

## [1.0.0] - 2026-12-06

### Added

- Indexed FTR reading with lazy iteration, stream and time filters, and directed relations.
- FTR writing for complete and overlapping transactions, with plain and raw LZ4 chunks.
- Documentation of the FTR profile and interoperability with upstream readers and writers.

[Unreleased]: https://github.com/kleverhq/ftr-io/compare/v1.1.0...HEAD
[1.1.0]: https://github.com/kleverhq/ftr-io/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/kleverhq/ftr-io/releases/tag/v1.0.0
