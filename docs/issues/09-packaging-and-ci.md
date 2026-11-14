# Packaging, license and CI for PyPI

**Priority:** must-have for publishing, but not product work

## Package metadata

`pyproject.toml` only has name, version, description, readme and dependencies. Add:

- `license` (SPDX expression, e.g. `license = "MIT"` or `"Apache-2.0"`) and a `LICENSE` file at the root
- `authors`
- `classifiers` (Python 3.11 to 3.14, "Development Status :: 3 - Alpha", OS, topic)
- `keywords`
- `[project.urls]`: Homepage, Repository, Issues, Changelog
- A better `description` than "Lightweight python orchestration", one that matches the README's pitch
- Check the name `taskbird` is free on PyPI, and reserve it.

Check that the built wheel includes `src/taskbird/_ui/index.html`, then install the wheel into a clean virtualenv and
run `taskbird --help` and `taskbird ui`.

## Dependency bounds

Dependencies have only lower bounds pinned to very recent releases (`boto3>=1.43.118`, `click>=8.5.0`,
`tzdata>=2026.6`). As a library installed into other people's environments, taskbird should use the lowest versions
it actually needs, so it doesn't conflict with their other pins.

## CI (GitHub Actions)

- On push and PR: `ruff check`, `ruff format --check`, `pytest`, across Python 3.11, 3.12, 3.13 and 3.14 (the floor is `requires-python`).
- Tests that need AWS (if any) should be skipped or mocked in CI.
- On a tag: build with `uv build` and publish to PyPI with trusted publishing (no API token stored).

## Release process

- `CHANGELOG.md`, starting with 0.1.0.
- Decide where the version lives (keep it in `pyproject.toml`, or read it from git tags).
- Write the release steps down in a short `CONTRIBUTING.md` or a section of the README.

## Done when

- `pip install taskbird` from TestPyPI works in a clean environment, and the tag-to-PyPI workflow has published once.
