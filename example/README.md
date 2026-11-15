# example

The project from taskbird's [quickstart](../README.md#quickstart): one pool, and one task, `hello`, that runs daily
and attaches this file to its run.

```sh
uv run taskbird tasks                    # default.hello  @daily (UTC)
uv run taskbird start --with-scheduler   # run it locally
uv run taskbird enqueue hello            # queue a run now, from another terminal
uv run taskbird ui
uv run taskbird --target aws deploy      # deploy it, with Docker running and AWS credentials set
```

Run these from this directory. It's a workspace member of the taskbird repository, so it uses the taskbird checkout
it sits in.
