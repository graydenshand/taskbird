# Run history retention

**Priority:** should-have

## Problem

Run records, logs and attachments are kept forever, locally under `.taskbird/runs/` and on AWS in the deployment's
bucket. Only ECR images have a lifecycle policy (`put_lifecycle_policy` in `src/taskbird/_backend/aws.py`). For a
task running every minute that's about 525k runs a year. Storage is cheap, but:

- attachments (datasets, reports) can be large, and are the real cost;
- `RunStore.list_ids` lists S3 keys, so listing gets slower as history grows (it's bounded by `since`, which helps);
- "low monthly overhead" is the selling point, so costs that keep growing undercut it.

## Proposal

```toml
[tool.taskbird]
retention = "90d"              # run records and logs

[tool.taskbird.targets.prod]
attachment_retention = "30d"   # optional; defaults to `retention`
```

- **AWS:** S3 lifecycle rules on the bucket's run and attachment prefixes, set by `deploy`. They cost nothing to run,
  and S3 does the deleting. Check the key layout first: lifecycle rules filter by prefix (or tags), so runs,
  logs and attachments need prefixes that can be expired separately, and nothing that must be kept (e.g.
  `scheduler/last_tick`) can share them.
- **Local:** prune old files on `taskbird start`, or just don't apply retention locally.
- Pick a sensible default (e.g. 90 days), or keep "forever" as the default and document the setting. Expiring data by
  default is a surprise, but so is an unbounded bill.

## Done when

- Retention is configurable, applied on deploy, and documented, including what it does and doesn't delete (the DLQ
  keeps messages for 14 days separately).
