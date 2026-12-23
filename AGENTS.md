# Public Core Agent Instructions

## Repository boundary

Run Git, tests, and scripts from this `pmkt-core` Git root. It builds the
public `pmkt` distribution from `src/pmkt` and owns read-only venue
REST/WebSocket reads, canonical schemas, storage, capture, reconstruction,
and resolution.

Matching, tracking, opportunities, strategies, execution, risk, and operator
workflows belong to private `pmkt-trading`. Keep credentials, private-key
loading, authenticated user streams, and venue order submission or cancellation
out of core. Never import `pmkt_trading` or retired private packages.

Keep local data, generated files, environments, and credentials in ignored
directories. Leave workspace artifacts and sibling repositories outside this
Git root.

## Compatibility and provenance

- Support Python 3.10 through 3.12. Keep the import name and console script
  `pmkt`.
- Preserve canonical schema versions, grain, identifiers, timestamps, and
  provenance. Removing, renaming, or reinterpreting a persisted column or raw
  field requires a deliberate schema migration.
- Normalize venue payloads at one boundary. Retain the raw payload or its hash
  where required by the schema or workflow.
- Preserve the distinct meanings of artifact, normalized-row, and
  source-payload hashes.
- Keep Kalshi authentication behind the narrow read-auth protocol. Reject write
  methods before invoking the authenticator or transport.

## Where facts live

- Columns, dtypes, units, and primary keys live in `src/pmkt/data/registry.py`
  and are shown by `pmkt schema show <version>`.
- Column semantics and timestamp, price, and raw-retention conventions live in
  `docs/data_dictionary.md`. Update it and `docs/schema_lifecycle.json` with
  schema changes. See `docs/schema_lifecycle.md` for lifecycle and retirement.
- Terms and identifiers live in `docs/glossary.md`. Document venue quirks
  next to the code that parses the field.
- Update `CLI_COMMANDS.md` when the supported CLI changes. Update
  `openapi/polymarket.min.json` before changing a Polymarket endpoint.

## Verification

Use the repository virtual environment with `python -m pip install -e ".[test]"`.
Run the checks that cover the affected contracts. Run the full Python suite on
Linux or WSL for POSIX-only capture and collector coverage.

```bash
python scripts/check_repo_hygiene.py
python -m ruff check .
python -m mypy src
python -m pytest -q
cargo test
cargo test --manifest-path crates/pmkt-capture-convert/Cargo.toml --locked
cargo test --manifest-path crates/pmkt-capture-record/Cargo.toml --locked
```

Build and install the wheel outside the checkout for changes to package
contents, entry points, dependency pins, or release readiness.

Verify changed Polymarket REST endpoints against their live contracts. Use
`python scripts/contract_check.py` for endpoints and shared request behavior
covered by its probes. After OpenAPI changes run
`python scripts/update_openapi_examples.py` and keep examples under ignored
`generated/`. After upstream snapshot changes run
`python scripts/sync_upstream_docs.py`.
