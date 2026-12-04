# Coding standards

## Commit messages

Use [Conventional Commits](https://www.conventionalcommits.org/): `<type>: <description>`

Common types: `feat`, `fix`, `refactor`, `test`, `docs`, `build`, `ci`, `chore`.

Use lower case and the imperative mood, e.g. `feat: support limited migration from older Measure formats`.
Add `!` after the type for breaking changes.

## Linting

Run `ruff check .` before committing. The rule set and the supported ruff version range are in
`ruff.toml`; CI runs the same command and fails on any finding.

## Testing

Install dependencies with `pip install -r requirements.txt`, then run `pytest`.

- Tests that need a database use `CONNECTION_STRING`. If it is not set and Docker is available,
  `test/conftest.py` starts a throwaway Postgres container; with neither, they skip. CI has Docker, so
  they run there.
- Athena tests need AWS credentials and `test_api_extractor` needs `DATA_API_URL`. They skip
  without them, including in CI, so run them locally with live credentials before a release.
- Use `pytest -rs` to see why tests skipped.
- Mario's own tests treat `FutureWarning` as an error, so a legacy specification shape in a fixture fails the test.

## Design

* Decisions are recorded as ADRs in `docs/adr/`. Read them before changing behaviour they cover, and add one
  for a new decision.
* No aliases or compatibility shims for removed names (ADR 0001). The exception is the warn-and-upgrade of
  legacy specification shapes at the parsing boundary (ADR 0005).
* 2.x does not remove public names without a deprecation cycle; removals wait for 3.0.

## Releasing

Follow "Building and releasing new versions" in `README.md`. Before publishing, check that the repository holds
no secrets, local paths, or personal or corporate information: Mario is public and published to PyPI.
Search tracked files and the git history for credentials, `/Users/` or `/home/` paths, email addresses, account
IDs, bucket names and internal hostnames, and confirm the sdist contains only what you expect.
