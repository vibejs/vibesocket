---
'@usevibejs/socket': patch
---

Keep a room member when `authorize` or `validatePrincipal` fails with an error. Only a refusal removes the member from the room.
