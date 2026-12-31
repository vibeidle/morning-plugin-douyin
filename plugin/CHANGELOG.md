# Changelog

All notable changes to the morning Douyin plugin will be documented in this file.

## [0.0.1]

### Added
- Initial release of the morning Douyin Admin Plugin (`engines.morning: ">=0.0.4"`) and pure-Go `douyin-engine`.
- Frontier WebSocket real-time push with adaptive HTTP fallback, per-account isolated SQLite storage, FTS5/bigram search, encrypted media caching, image re-signing with `inline_pic` fallback, and rich message rendering.
- Text, quoted reply, image, file, and sticker sending plus recall, emoji reactions, and sticker browsing/search.
- Overview dashboard with engine status, 3-node connection pipeline, engine version card, local storage usage, and account status summary.
- One-click `douyin-engine` installation and updates via GitHub Releases (`engine-latest`).
- Multi-account onboarding (Cookie, Copy as cURL, or exported JSON), inline remark/credential editing, per-account sync, and media cache cleanup.
- Live English and Simplified Chinese (`en` / `zh-Hans`) localization following morning's host locale.
