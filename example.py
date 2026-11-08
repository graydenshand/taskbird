import os
from datetime import datetime, timedelta

import taskbird

pool = taskbird.Pool("default")


@pool.task(run_every=timedelta(seconds=60))
def hello():
    name = os.environ.get("NAME", "World")
    print(f"{datetime.now().isoformat()} - Hello {name}")
    taskbird.attach("README.md")
