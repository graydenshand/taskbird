import os
from datetime import datetime, timedelta

import ezup

pool = ezup.Pool("default")


@pool.task(run_every=timedelta(seconds=60))
def hello():
    name = os.environ.get("NAME", "World")
    print(f"{datetime.now().isoformat()} - Hello {name}")
