---
format: https://specscore.org/features-index-specification
---

# Features

Feature specifications for this project.

## Index

| Feature | Status | Description |
|---------|--------|-------------|
| [Realtime Database adapter](rtdb-adapter/README.md) | Implementing | Provide a reusable Go adapter for consumers that need Firebase Realtime Database (RTDB) persistence through an ordinary `dal.DB`. A caller can create a record, load it from a new database handle, and atomically replace its JSON subtree after checking the current value. |

## Open Questions

None at this time.

---
*This document follows the https://specscore.org/features-index-specification*
