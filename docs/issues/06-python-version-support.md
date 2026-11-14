# Support older Python versions: deploy check

**Priority:** high, the last step before 06 is done

The floor is now 3.11 (`requires-python = ">=3.11"`, ruff `target-version = "py311"`), and the test suite passes on
3.11, 3.12, 3.13 and 3.14. The example project runs locally on 3.11. CI across those versions is part of 09.

The scheduler Lambda runs the project image (`PackageType: Image`), so Lambda's managed runtimes don't limit the
floor. The image's Python comes from the project's `.python-version`, else the interpreter running `taskbird deploy`.

## Done when

- The example project deploys to AWS and runs on 3.11: put `3.11` in `example/.python-version`, run
  `taskbird deploy`, enqueue `default.hello`, and check it succeeds and the schedule fires.
