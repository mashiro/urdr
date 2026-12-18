# TLC results

| Configuration | Generated | Distinct | Queued | Depth | Outcome |
|---|---:|---:|---:|---:|---|
| [Cells-normal](foundationdb/Cells-normal.cfg) | 1820 | 289 | 0 | 19 | No violation |
| [Cells-rebind](foundationdb/Cells-rebind.cfg) | 13 | 6 | 3 | 3 | Injected fault / Pinned |
| [Cells-scope](foundationdb/Cells-scope.cfg) | 453 | 94 | 17 | 9 | Injected fault / Durable |
| [Checkpoint-early](subscriber/Checkpoint-early.cfg) | 22 | 21 | 18 | 2 | Injected fault / Processed |
| [Checkpoint-normal](subscriber/Checkpoint-normal.cfg) | 1280 | 496 | 0 | 11 | No violation |
| [Cursor-legacy](subscriber/Cursor-legacy.cfg) | 199 | 118 | 35 | 4 | Old implementation / Ordered |
| [Cursor-normal](subscriber/Cursor-normal.cfg) | 282 | 141 | 0 | 4 | No violation |
| [Cursor-repeat](subscriber/Cursor-repeat.cfg) | 282 | 141 | 0 | 4 | No violation |
| [Decisions-cas](commands/Decisions-cas.cfg) | 178 | 90 | 46 | 5 | Injected fault / Fresh |
| [Decisions-dedup](commands/Decisions-dedup.cfg) | 122 | 63 | 34 | 5 | Injected fault / Unique |
| [Decisions-latest](commands/Decisions-latest.cfg) | 407 | 167 | 31 | 7 | Injected fault / Original |
| [Decisions-normal](commands/Decisions-normal.cfg) | 563 | 207 | 0 | 9 | No violation |
| [Domain-cursor](foundationdb/Domain-cursor.cfg) | 14 | 11 | 6 | 3 | Injected fault / Covered |
| [Domain-id](foundationdb/Domain-id.cfg) | 4 | 4 | 2 | 2 | Injected fault / Original |
| [Domain-normal](foundationdb/Domain-normal.cfg) | 68 | 29 | 0 | 5 | No violation |
| [Domain-resize](foundationdb/Domain-resize.cfg) | 25 | 12 | 7 | 3 | Injected fault / Original |
| [Grants-early](subscriber/Grants-early.cfg) | 8 | 7 | 4 | 3 | Injected fault / Covered |
| [Grants-late](subscriber/Grants-late.cfg) | 55 | 35 | 20 | 5 | Injected fault / Fenced |
| [Grants-normal](subscriber/Grants-normal.cfg) | 7377 | 2110 | 0 | 16 | No violation |
| [Handoff-dual](handoff/Handoff-dual.cfg) | 64 | 36 | 10 | 7 | Injected fault / Exclusive |
| [Handoff-normal](handoff/Handoff-normal.cfg) | 3564 | 1470 | 0 | 22 | No violation |
| [Handoff-truncate](handoff/Handoff-truncate.cfg) | 59 | 33 | 9 | 7 | Injected fault / Complete |
| [Stamps-blind](foundationdb/Stamps-blind.cfg) | 668 | 337 | 157 | 5 | Injected fault / Atomic |
| [Stamps-normal](foundationdb/Stamps-normal.cfg) | 2025 | 810 | 0 | 11 | No violation |
| [Stamps-reset](foundationdb/Stamps-reset.cfg) | 137 | 96 | 58 | 3 | Injected fault / Ordered |
| [Stamps-single](foundationdb/Stamps-single.cfg) | 1323 | 540 | 0 | 7 | No violation |
| [Stamps-stampOnly](foundationdb/Stamps-stampOnly.cfg) | 539 | 329 | 152 | 5 | Injected fault / Resume |
