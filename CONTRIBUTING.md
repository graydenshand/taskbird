# Contributing

## Development

taskbird uses [uv](https://docs.astral.sh/uv/).

```sh
uv sync                     # install taskbird and the dev tools into .venv
uv run pytest               # run the tests (they don't need AWS)
uv run ruff check .         # lint
uv run ruff format .        # format
```

CI runs the same checks on every push and pull request, on Python 3.11 to 3.14, and once more against the oldest
dependency versions `pyproject.toml` allows. When you raise a lower bound, it's because taskbird needs something newer.

## Releasing

The version lives in `pyproject.toml`. A tag `vX.Y.Z` that matches it publishes to PyPI.

1. Bump the version: `uv version --bump patch` (or `minor`, `major`).
2. In `CHANGELOG.md`, move the changes under `[Unreleased]` into a new section for the version, with today's date,
   and update the compare links at the bottom.
3. Commit, e.g. `git commit -am "Release 0.1.1"`, and push.
4. Optional: try the release on TestPyPI first. Run the Release workflow by hand
   (`gh workflow run release.yml`), then in a clean environment:
   `uv run --isolated --index https://test.pypi.org/simple/ --index-strategy unsafe-best-match --with taskbird taskbird --help`
   (TestPyPI won't take the same version twice, so to retry, bump to a pre-release like `0.1.1rc1`.)
5. Tag and push: `git tag v0.1.1 && git push origin v0.1.1`. The Release workflow checks the tag matches the version,
   builds, smoke tests the wheel, and publishes.

### One-time setup

Publishing uses [trusted publishing](https://docs.pypi.org/trusted-publishers/), so there's no API token to store.

- On PyPI, under the `taskbird` project's Publishing settings, add a GitHub trusted publisher: owner `graydenshand`,
  repository `taskbird`, workflow `release.yml`, environment `pypi`.
- On TestPyPI, add a pending trusted publisher for a new project `taskbird` with the same details, but environment
  `testpypi`.
- In the GitHub repository settings, create the `pypi` and `testpypi` environments. Requiring a reviewer on `pypi`
  gives you a last check before each release goes out.
