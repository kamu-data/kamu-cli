---
name: kamu-test-harness
description: >
    Test organization, harness design, and DI wiring patterns for Kamu CLI tests.
    Use this skill whenever writing, editing, or reviewing any test code in the Kamu
    codebase — including unit tests, integration tests, or test helpers. Covers:
    choosing between an inline unit test and an integration test, harness struct
    design, dill catalog wiring, per-account service isolation,
    temporary directories, in-memory test doubles, cross-crate reusable harnesses,
    and keeping test bodies high-level and readable. Always consult this skill before
    writing a new test, adding a helper function, or structuring a new test module.
---

# Kamu Test Harness

See also: `kamu-dill-di` for general dill patterns.

---

## Core Philosophy

Tests in this codebase follow these non-negotiable rules:

**Rule 1 — Test bodies must be high-level.**
A test body reads like a specification: arrange, act, assert — with no
low-level boilerplate visible. Stream chains, `.unwrap()` ladders, catalog
resolution, and service construction never appear inside a `#[test]` or
`#[tokio::test]` function. Everything noisy goes into harness methods.

**Rule 2 — Helpers belong on the harness struct, not as free functions.**
There are no free `async fn` helpers, no `mod utils` full of functions that take
a service or catalog as an argument. All reusable operations are methods on the
harness struct. This keeps test code discoverable, namespaced, and self-contained.

**Rule 3 — Reuse the harnesses that exist before adding to them.**
Before writing a setup sequence, a builder of expected values or a mock expectation, look in the
base harnesses (`BaseRepoHarness`, `BaseUseCaseHarness`, the crate's `testing` module) and in the
suite's sibling files. Extend a shared harness rather than copying its setup into a new suite.
When cases differ only by data, write one table-driven test instead of near-identical copies.

| You need | Look first in |
|---|---|
| A service-level catalog, accounts, mock outbox expectations | `BaseRepoHarness`, `BaseUseCaseHarness` (`kamu-core` `testing`); `BaseResourceServiceHarness` (`kamu-resources-services` `testing`), with its `make_*` builders of headers, provenance and params |
| A resources service-layer suite | `ServiceLayerTestHarness` in the resources services tests, which the retention and lifecycle suites extend |
| Racing or sequential transactions | `database_common::testing` (`race_transactions`, `in_committed_transaction`, `in_rolled_back_transaction`) |
| A repository fixture | the harness of the domain's repo-tests crate, such as `ResourceRepositoryHarness` or `QueueHarness` |
| Facade contract fixtures and assertions | `facade-tests/tests/helpers/` (`fixture_helpers.rs`, `assert_helpers.rs`) |
| An e2e resource command and its parsed output | `ResourceCtx` in the e2e repo-tests (`list_names_of`, `list_json`, the `wait_until_*` helpers) |

### What a well-written test looks like

```rust
#[tokio::test]
async fn test_second_write_is_visible_across_accounts() {
    let harness = MyHarness::new();

    harness.save_events("alice", id, vec![created.clone()]).await;
    let prev_id = harness.get_last_event_id("alice", id).await;
    harness.save_events_after("bob", id, prev_id, vec![updated.clone()]).await;

    let events = harness.get_events_for("alice", id).await;
    assert_eq!(events.len(), 2);
}
```

No catalog construction, no service resolution, no stream collection — the test
describes the scenario, not the plumbing.

### Anti-patterns — never write these

```rust
// Bad: free helper function — put it on the harness instead
async fn save_and_get(svc: &FooService, id: ResourceID) -> Vec<Event> { ... }

// Bad: catalog / service resolution inside a test body
let catalog = CatalogBuilder::new_chained(&harness.base_catalog).build();
let svc = catalog.get_one::<FooService>().unwrap();

// Bad: stream boilerplate inside a test body
let events = harness.bridge()
    .get_events(&id, GetEventsOpts::default())
    .map(|r| r.unwrap().1)
    .collect::<Vec<_>>()
    .await;

// Bad: standalone utils module with free functions
mod utils {
    pub async fn create_dataset(catalog: &dill::Catalog, name: &str) { ... }
}
```

---

## Unit or integration test

Choose by what the code under test touches, not by how small the test is.

| The code under test | Test it | Where |
|---|---|---|
| Computes values from values in memory: parsing, formatting, conversions, query or filter builders, matching rules, state transitions | Unit test | `#[cfg(test)] mod tests` at the bottom of its own file |
| Reads or writes files (temp files and directories included), datasets, databases, containers or the network, or needs a DI catalog | Integration test | the crate's `tests/` tree, through the crate's public API, with a harness from the scopes below |
| Is a whole command or API scenario | E2E test | `kamu-cli-e2e-tests` |

- A unit test needs no `tempfile`, no catalog and no container. If it does, it is an integration
  test in the wrong place.
- Async is not a reason to move a test: `#[tokio::test]` in a unit test is fine while everything
  stays in memory.
- If an integration test can only reach the logic through a private item, the logic is usually a
  concept of its own. Extract it into a public type with a narrow API and test that from `tests/`,
  rather than testing the private item inline or widening visibility only for the test. Example:
  `EngineTransformOutput` checks an engine's output files against its response as a public type
  tested from `tests/`, instead of a private `ODFEngine` method tested inline with temp files.
  A step of its owner's algorithm is not such a concept: test it through the owner, with a fake
  that sets up the case (the `SimpleResourceController` race tests make the concurrent write from
  a test reconciler).
- Pure helpers private to a module stay private and get an inline unit test.

---

## What not to test

Test our code, not the libraries it builds on. A test whose assertions would pass or fail only
with a library's own behaviour is noise: it fails on a library upgrade, never on our change.

| Do not assert | Example to avoid |
|---|---|
| The strings a derive renders | `strum` `IntoStaticStr` / `EnumString` / `serialize_all` output, listed variant by variant |
| That a derive covers every variant | `EnumIter::iter().count()` compared with a hand-written list |
| A library's documented formatting or defaults | `serde` field naming, `InternalError` display, `prometheus` text format |

When such strings are data (persisted values, metric labels), how to keep them is in
[`kamu-rust-style`](../kamu-rust-style/SKILL.md#enum--string-mappings-come-from-strum).

---

## Assertions

Use `assert_matches!(expr, pattern)` directly — never wrap it as `assert!(matches!(expr, pattern))`,
which loses the actual value from the failure message. Either `std::assert_matches` or
`pretty_assertions::assert_matches` is acceptable; use whichever the file already imports. The
post-edit hook rejects the wrapped form.

---

## Scope 1 — Local harness (single test suite)

A test file or small test module that does not need to share its harness with
other suites defines a local harness struct at the bottom of the file. It is not exported.

```rust
struct MyHarness {
    base_catalog: dill::Catalog,
    _tmp: tempfile::TempDir,   // must be a named field, NOT `_`
}                              // `_` drops immediately, deleting the dir

impl MyHarness {
    /// Workspace directory exists — `is_in_workspace()` returns true.
    fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let base_catalog = Self::build_base_catalog(WorkspaceLayout::new(tmp.path()));
        Self { base_catalog, _tmp: tmp }
    }

    /// No workspace directory — `is_in_workspace()` returns false.
    fn outside_workspace() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let base_catalog =
            Self::build_base_catalog(WorkspaceLayout::new(tmp.path().join("workspace")));
        Self { base_catalog, _tmp: tmp }
    }

    fn build_base_catalog(workspace_layout: WorkspaceLayout) -> dill::Catalog {
        let mut b = CatalogBuilder::new();
        b.add_value(workspace_layout);
        b.add::<InMemoryFooStore>();
        b.add_builder(WorkspaceService::builder().with_multi_tenant(false));
        b.build()
    }
}
```

### Per-account service isolation

When services are account-scoped, produce a chained child catalog per account.
The base catalog's singletons (e.g. the shared in-memory store) are inherited,
so state written through one account's service is visible from another's.

```rust
impl MyHarness {
    // Build a fresh chained catalog for this account. Cheap — call freely.
    fn catalog_for(&self, account_name: &str) -> dill::Catalog {
        let mut b = CatalogBuilder::new_chained(&self.base_catalog);
        CurrentAccountSubject::new_test_with(&account_name).register(&mut b);
        b.add::<FooRegistryService>().add::<FooStateService>();
        b.build()
    }

    // Shortcut accessor — hides catalog resolution from test bodies
    fn state_svc(&self, account_name: &str) -> Arc<FooStateService> {
        self.catalog_for(account_name)
            .get_one::<FooStateService>()
            .unwrap()
    }
}
```

### Harness helper methods — hide all boilerplate

Every repetitive operation a test would otherwise inline belongs as a method.
Each method unwraps internally; tests never see `Result` or stream chains.

```rust
impl MyHarness {
    async fn get_events_for(&self, account: &str, id: ResourceID) -> Vec<TestEvent> {
        self.state_svc(account)
            .get_events(&id, GetEventsOpts::default())
            .map(|r| r.unwrap().1)
            .collect()
            .await
    }

    async fn get_last_event_id(&self, account: &str, id: ResourceID) -> EventID {
        self.state_svc(account)
            .get_events(&id, GetEventsOpts::default())
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .last()
            .unwrap()
            .unwrap()
            .0
    }

    async fn save_events(
        &self,
        account: &str,
        id: ResourceID,
        events: Vec<TestEvent>,
    ) -> EventID {
        self.state_svc(account)
            .save_events(&id, None, events)
            .await
            .unwrap()
    }

    async fn save_events_after(
        &self,
        account: &str,
        id: ResourceID,
        prev_id: EventID,
        events: Vec<TestEvent>,
    ) -> EventID {
        self.state_svc(account)
            .save_events(&id, Some(prev_id), events)
            .await
            .unwrap()
    }
}
```

---

## Scope 2 — Crate-level reusable harness

When several test suites within the same crate share catalog wiring, extract a
shared harness into `src/testing/` gated behind a `testing` feature flag.
It is never compiled into production builds.

**`Cargo.toml`**:

```toml
[features]
testing = ["dep:kamu-foo-inmem", "dep:oop"]

[dependencies]
kamu-foo-inmem = { workspace = true, optional = true }
oop = { version = "0.0.2", optional = true }
```

**`src/lib.rs`**:

```rust
#[cfg(feature = "testing")]
pub mod testing;
```

**`src/testing/mod.rs`**:

```rust
mod base_foo_service_harness;
pub use base_foo_service_harness::*;
```

The harness itself looks identical to a local harness but is `pub`. Tests that
only need a harness local to one integration-test binary stay in `tests/` — they
do not need the feature-flag treatment.

---

## Scope 3 — Cross-crate composable harness hierarchy

When test infrastructure spans multiple crates (e.g. a domain-services crate
builds on top of a resource-infra crate), compose harnesses layer by layer with
`#[oop::extend]` instead of duplicating catalog wiring.

Each layer:

1. Holds its own `catalog` field, chained on the parent layer's `catalog()`.
2. Overrides `catalog()` to return its own (most-derived) catalog.
3. Adds harness helper methods for its own domain.

```rust
// Layer 1: in kamu-resource-services/src/testing/
pub struct BaseResourceServiceHarness {
    catalog: dill::Catalog,
}

impl BaseResourceServiceHarness {
    pub fn new() -> Self {
        let mut b = CatalogBuilder::new();
        // wire resource-layer infrastructure
        Self { catalog: b.build() }
    }
    pub fn catalog(&self) -> &dill::Catalog { &self.catalog }
    // resource-level helper methods...
}

// Layer 2: in kamu-configuration-services/src/testing/
#[oop::extend(BaseResourceServiceHarness, base)]
pub struct BaseConfigurationServiceHarness {
    base: BaseResourceServiceHarness,
    catalog: dill::Catalog,        // chained on base.catalog()
}

impl BaseConfigurationServiceHarness {
    pub fn new() -> Self {
        let base = BaseResourceServiceHarness::new();
        let mut b = CatalogBuilder::new_chained(base.catalog());
        // add configuration-specific repos and services
        let catalog = b.build();
        Self { base, catalog }
    }
    pub fn catalog(&self) -> &dill::Catalog { &self.catalog }
    // configuration-level helper methods...
}

// Layer 3: in an integration test binary (tests/)
#[oop::extend(BaseConfigurationServiceHarness, base)]
pub struct DatasetEnvVarServiceHarness {
    base: BaseConfigurationServiceHarness,
    catalog: dill::Catalog,
}

impl DatasetEnvVarServiceHarness {
    pub fn new() -> Self {
        let base = BaseConfigurationServiceHarness::new();
        let mut b = CatalogBuilder::new_chained(base.catalog());
        // add dataset-env-var-specific services
        let catalog = b.build();
        Self { base, catalog }
    }
    pub fn catalog(&self) -> &dill::Catalog { &self.catalog }
    // dataset-env-var helper methods...
}
```

### How catalog resolution works

- `catalog()` on any layer always returns **that layer's own catalog** — the
  most-derived one at that scope. It chains through all parent catalogs, so
  every service registered at every layer is resolvable.
- `#[oop::extend]` makes parent helper methods available directly on the child
  struct — no explicit delegation needed.
- Singletons from layer 1 are inherited by all layers. State written via a
  layer-3 service is visible from a layer-1 helper.

### Consuming a cross-crate harness

```toml
# In the consuming crate's Cargo.toml:
[dev-dependencies]
kamu-configuration-services = { workspace = true, features = ["testing"] }
```

## Rejected approaches

Do not re-propose these without new evidence.

| Approach | Why it was rejected |
|---|---|
| An inline `#[cfg(test)]` module that writes temp files to reach a private method | It is an integration test hidden in a source file, coupled to private internals, and it keeps the logic from being reused; the fix is in [Unit or integration test](#unit-or-integration-test). |
| A "names are stable" test listing the `strum` strings of an enum's variants | It re-tests the derive and can fail only on a `strum` upgrade, never on our change ([What not to test](#what-not-to-test)). |

## What lives elsewhere

- Repository trait suites across storages: `kamu-repository-tests`.
- Black-box CLI tests: `kamu-cli-e2e-tests`.
- dill registration details: `kamu-dill-di`.
- Rust style outside tests: `kamu-rust-style`.
