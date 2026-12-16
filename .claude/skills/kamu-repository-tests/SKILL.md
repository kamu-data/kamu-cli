---
name: kamu-repository-tests
description: Storage-backed repository test-suite workflow for Kamu CLI. Use when adding or changing repository trait tests, repo-tests crates, in-memory/Postgres/SQLite repository test wiring, Catalog harnesses, or database_transactional_test! macro usage.
---

# Kamu Repository Tests

Use the shared three-layer pattern when adding tests for a storage-backed repository trait:

1. **Layer 1 (Repo-Tests Crate)**: Create a storage-agnostic test suite with `pub async fn test_*` functions.
2. **Layer 2 (Implementation Wiring)**: Wire the suite to each storage implementation (inmem, postgres, sqlite) using harnesses.
3. **Layer 3 (Macro Invocation)**: Use `database_transactional_test!` to connect suite functions to harnesses.

## Repo-Tests Crate

Create a plain library crate under `src/infra/<domain>/repo-tests/`.

### Structure

1. **Test suite files**: Add one `*_test_suite.rs` file per repository trait.
2. **Public test functions**: Export `pub async fn test_*(catalog: &Catalog)` functions.
3. **Catalog resolution**: Resolve the trait only through the public catalog API:
   `catalog.get_one::<dyn MyRepo>().unwrap()`.
4. **Interface testing**: Test only the public repository interface; do not depend on implementation internals.
5. **Module exports**: In `lib.rs`, declare each suite module and re-export with `pub use`.

### What does not belong in infra test crates

Only storage is tested here: repositories, event stores, wakeup sources. A service is tested in its
services crate over the in-memory repositories (`kamu-test-harness`), whose transactions isolate
uncommitted changes and fail conflicting commits, and no infra test crate depends on a services
crate. What seems to need a real database is written as one of these:

| The service test needs | Write |
|---|---|
| Another transaction to change the data between two steps | A test double of a repository or event store that makes the write at that point, through a transaction of its own |
| A lock order, so that writers do not deadlock | An in-memory test of the order itself: the step that fails first has left the other rows untouched |
| The database to make the second writer wait, then fail | A race fixture of the repository (`database_concurrent_transactions_test!`), not of the service |

### Dependencies

6. **No dev-dependencies**: Keep the repo-tests crate free of dev-dependencies.
7. **Workspace registration**: Add the crate to root `[workspace]` members and `[workspace.dependencies]`.
8. **Runtime dependencies**: Depend on the domain crate, `database-common`, supporting utility crates, and test data helpers needed by the suite.

## Implementation Crate Wiring

For each storage implementation crate (`inmem/`, `postgres/`, `sqlite/`):

- Add a `tests/` tree with `mod.rs`, `repos/mod.rs`, and one `test_<storage>_<repo>.rs` file.
- Use `database_transactional_test!` once per suite function.
- Wire the macro to a local harness struct and keep the file otherwise minimal.
- Add `database-common-macros` and the new `kamu-<domain>-repo-tests` crate to `[dev-dependencies]`.

Harness shape:

- Include `catalog: Catalog`.
- Provide `new()` for in-memory storage.
- Provide `new(pool)` for DB-backed storage.
- Register the concrete repository implementation and transaction manager into `CatalogBuilder`.

## Macro Usage

Use `database_common_macros::database_transactional_test`.

- `storage = inmem` emits a plain tokio test.
- `storage = inmem_with_transaction` emits that test plus `<fixture>_in_transaction`, which runs the
  fixture inside one transaction of `InMemoryTransactionManager`, which the macro adds to the
  harness catalog. Use it for in-memory repositories built on `InMemoryTransactionalMap`.
- `storage = postgres` and `storage = sqlite` emit an `sqlx::test`, receive a pool, run migrations, and wrap the fixture in a transaction runner.

A fixture that needs several transactions, such as a race between two writers, is wired with
`database_concurrent_transactions_test!` instead. It takes the same arguments, with `storage` one
of `inmem`, `postgres` and `sqlite`, and passes the harness catalog with its transaction manager,
outside any transaction; for `inmem` the macro adds `InMemoryTransactionManager`. The fixture opens
transactions through `database_common::testing` (`race_transactions`, `in_committed_transaction`,
`in_rolled_back_transaction`), which the repo-tests crate gets through `database-common`'s
`testing` feature. Wire fixtures whose transactions run one after another, such as a rollback, to
all three storages. SQLite has no race wiring: it serialises writers, so a race there only repeats
the fixture's sequential twin.

A race fixture belongs in the shared suite where every storage gives the second writer the same
outcome. `InMemoryMapWrite::put` and `delete` fail the second commit on the same key; where
a database lets the second writer apply its change after the first instead, the in-memory
repository writes with `overwrite` (an upsert replacing the row), `upsert` (an upsert updating it,
`INSERT ... ON CONFLICT DO UPDATE`) or `update` (an `UPDATE` of an existing row), and the fixture
asserts that the second transaction commits. A repository that writes such a change
with `put` fails that fixture.

To model a unique index, take its key with `claim`. Before failing on a taken key, check
`is_deleted_by_another_transaction`: when another open transaction is releasing the key, the
writer may take it over, as Postgres lets a second writer do once the first commits.

To model a compare-and-set that only takes a row's lock (an `UPDATE` assigning a column its own
value), use `touch`: it writes nothing, and the commit fails if another transaction committed the
key since, while a transaction committing after it still succeeds.

Example:

```rust
use database_common_macros::database_transactional_test;
use dill::{Catalog, CatalogBuilder};
use kamu_<domain>_inmem::InMemory<Repo>;

database_transactional_test!(
    storage = inmem,
    fixture = kamu_<domain>_repo_tests::test_something,
    harness = InMemory<Repo>Harness
);

struct InMemory<Repo>Harness {
    catalog: Catalog,
}

impl InMemory<Repo>Harness {
    pub fn new() -> Self {
        let mut b = CatalogBuilder::new();
        b.add::<InMemory<Repo>>();
        Self { catalog: b.build() }
    }
}
```

## What lives elsewhere

- The repository implementations themselves: `kamu-sqlx-database-work`.
- Service-level harnesses that use in-memory repositories: `kamu-test-harness`.
