from datetime import datetime, timedelta

import ezup

pool = ezup.Pool("default")


@pool.task(run_every=timedelta(seconds=60))
def hello():
    print(f"Hello @ {datetime.now().isoformat()}")
