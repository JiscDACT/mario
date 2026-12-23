# Mario

Read `docs/coding_standards.md` before changing code, and `docs/adr/` before changing behaviour. Run `ruff check .`
and `pytest` before committing.

## Scope

* Edit only this repository. Treat other projects in sibling directories as read-only unless asked to change them.
* When an instruction is only "continue" or similar, restate the next step and confirm its scope before editing.
* Change files with the edit and create tools. Read git state with `git status` and `git diff`.

## Checking consumers against this code

Run a consumer's tests against this checkout in a throwaway copy:
`git archive HEAD | tar -x -C /tmp/<name>`, then
`PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=<path to this repo> <consumer venv>/bin/python -m pytest`.
Delete the copy afterwards. Leave the consumer's venv, branch and working tree as they were.

## Environment

* `TokenRetrievalError` means the AWS SSO session has expired, not a regression. Run `aws sso login`.
* `gh` can read PRs, checks and CI logs. It cannot create PRs (Enterprise Managed User); ask the user to open them.
* This is a public repository published to PyPI. `scripts/check_public_repo.py` rejects secrets, local paths and
  personal or corporate information (pre-commit and CI run it). Keep such material, and the names of internal
  systems, out of code, tests, fixtures and docs.
