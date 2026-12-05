# AGENTS.md

A Rust port of gqlize's `packages/temporalize` over ormize-rs. Reference: the
TS package in github.com/Azerothian/gqlize (`packages/temporalize`), and
`packages/utilize/src/guards.ts` for the guards.

- ormize is a git dependency pinned by `rev`; keep it on the same rev as
  gqlize-rs. Fix model-layer behaviour in ormize-rs, then bump.
- Every guard failure is a caller error (`Failure::caller`, non-retryable).
  Never wrap database errors as caller errors: Temporal must retry those.
- The filter guard runs on the caller's `where` only, before the scope is
  merged in. Keep the oracle tests in `tests/engine.rs`.
- A model the caller may not see fails exactly like an unknown model.
- Temporal workers are `!Send`: run them on `spawn_blocking` threads driven
  by `Handle::block_on`.
- `tests/temporal.rs` needs `TEMPORAL_ADDRESS` / `TEMPORAL_NAMESPACE` and
  skips without them. Use a namespace of your own and delete it afterwards.
- `tests/rls.rs` needs `--features postgres` and `TEMPORALIZE_PG_URL`, and
  skips without; it creates and drops its own database and role. Use a
  throwaway Postgres of your own.
- A `mutate` entry and a CSV row pass the same guards as the single
  operation; every transform passes the transform gate and its args check.
  Keep the per-guard cases in `tests/engine.rs`.
- Checks: `cargo fmt --all --check`, `cargo clippy --all-targets -- -D warnings`
  (and with `--no-default-features --features sqlite`, and with
  `--features postgres`), `cargo test` (and the env-gated tests above).
