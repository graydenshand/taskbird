from datetime import timedelta

import ezup

pool = ezup.Pool("default")


@pool.task(run_every=timedelta(seconds=4))
def hello():
    print("Hello")


@pool.task(run_every=timedelta(seconds=2))
def boop():
    print("Boop")
