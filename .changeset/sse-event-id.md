---
'@usevibejs/socket': minor
---

`publish` of an SSE channel needs an event ID, and so does each event of a replay provider. A browser that reconnected lost an event without an ID and got no gap event.
