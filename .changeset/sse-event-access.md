---
'@usevibejs/socket': patch
---

Pass each event and its payload to the `allowed` callback of an SSE subscriber, live and replayed. Before, a channel sent every event to every subscriber, and `allowed` could not tell the events apart. A callback without parameters works as before.
