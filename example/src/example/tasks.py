import os
from datetime import datetime

import taskbird

pool = taskbird.Pool("default")


@pool.task(schedule="@daily")
def hello():
    name = os.environ.get("NAME", "World")
    print(f"{datetime.now().isoformat()} - Hello {name}")
    taskbird.attach("README.md")
