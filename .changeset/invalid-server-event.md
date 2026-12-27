---
'@usevibejs/socket': patch
---

Keep the browser client working after an invalid message. An event that does not match the contract is dropped and reported in `state.error`. A malformed frame or a full backlog closes the connection with a code that browsers accept.
