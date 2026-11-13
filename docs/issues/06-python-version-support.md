# Support older Python versions

**Priority:** high, because it's the biggest limit on who can adopt taskbird

## Problem

`pyproject.toml` has `requires-python = ">=3.14"`. Taskbird runs inside the user's project (it's imported by their
task modules, and the worker image is built from their environment), so its minimum Python version becomes theirs.
Many teams are on 3.11–3.13 and are held there by their dependencies, and they can't install taskbird at all.

## Work

1. Pick a floor. 3.12 is probably the practical one. 3.11 widens the audience further but costs more changes.
2. Find what needs 3.14 (or 3.13), e.g.:
   - `uuid.uuid7()` in `src/taskbird/_runs.py` is new in 3.14. Needs a small local implementation (48-bit ms
     timestamp + random bits), and the code relies on uuid7 ids sorting by creation time.
   - Deferred evaluation of annotations (3.14): return types like `-> TaskRun` inside the `TaskRun` class body and
     forward references across modules will fail at import on earlier versions without
     `from __future__ import annotations`.
   - Anything else ruff's `UP` rules or a test run on the older version turns up.
3. Set `requires-python`, and set ruff's `target-version` to match, so newer syntax is caught.
4. Check the image build in `src/taskbird/_images.py`: it builds on `python:<version>-slim`, so make sure the version
   follows the user's project, not taskbird's.
5. Check the scheduler Lambda: Lambda's managed Python runtimes lag behind releases. If the scheduler runs in a
   container image this doesn't matter. Otherwise, the floor has to be a version Lambda supports.
6. Test against every supported version in CI (see 09).

## Done when

- Tests pass on every version from the floor to 3.14.
- The example project deploys and runs on the oldest supported version.
