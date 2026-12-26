# Changelog

## 0.2.0

- Deferred tasks come back after their delay; before, they were dropped.
- A failed task is reported as `TickAction::Failed` and counted in
  `tasks_failed`, not as processed.
- Endless delegation no longer hangs a tick, and `run`/`drain` stop after 1000 ticks.
- NaN or unreadable readings are errors, not "ok".
- Equal priorities run first in, first out. A large `Critical` value no longer overflows.
