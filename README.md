# mqldb

mqldb is an embedded SQL database project for Rust applications that share one local database across threads and connections. The design uses a PostgreSQL-style SQL subset and redb native transactions.

Use English for source files, documentation and Git commit messages.

The crate currently provides the module skeleton and API contracts. File operations, SQL parsing and execution, writer admission, and durable commits return an explicit `NotImplemented` error.

```sh
cargo check --locked --all-targets
cargo test --locked
```

The [module and test guide](tests/README.md) lists the contracts that run today and the acceptance cases that will be enabled at M0 and M1.

- [System design 0.2](docs/design.md)
- [Implementation architecture, control flow and milestones](docs/reference/README.md)
- [Release performance gate against SQLite and Turso](docs/reference/performance-acceptance.md)
- [Independent design reviews, decisions and experiments](docs/research/design-review.md)
- [Storage decision and the long-term MMDB option](docs/decisions/0001-storage-engine.md)
- [Storage evaluation and evidence](docs/research/storage-evaluation.md)
