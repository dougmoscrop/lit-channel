# Changelog

## Unreleased

- Extract the WebSocket multiplexer (`SharedSocket`, `PubSubBridge`, SharedWorker and BroadcastChannel transports) into the separate `websocket-multiplexer` package; `lit-channel` now depends on it and re-exports its public API.
- The shared worker is now provided by `websocket-multiplexer`; its worker-upgrade wire messages use the `websocket-multiplexer:` prefix.

## 1.3.0 - 2026-05-22

- Forward topic-scoped `subscribed`, `replay-gap`, `replay-complete`, and `error` control frames through SharedWorker and BroadcastChannel transports.
- Add `PubSubBridge` control events and `waitForSubscribed(topic, options)` for deterministic subscription readiness.
- Add `<lit-channel>` control DOM events, including `lit-channel-subscribed`, while keeping `lit-channel-message` data-only.
- Document subscription ACK, replay, and error event contracts.
