# tp-archiver

tp-archiver moves old rows out of a live database into cheaper storage, in small
verified chunks. It is one static binary that runs once and exits, so any
scheduler can run it: a Kubernetes CronJob, Argo, cron or CI.

**Status: early.** Try it on a copy of your data first.

| | Available | Planned |
|---|---|---|
| Databases | MySQL and compatible servers | PostgreSQL, SQL Server, MongoDB |
| Storage | S3 and S3-compatible stores, local disk or volume | Google Cloud Storage, Azure Blob |
| Formats | Parquet, JSONL, gzipped JSONL | Client-side encryption |

There is no restore command yet. Archives are ordinary Parquet or JSONL files that
other tools can read.

## Quick start

```bash
go install github.com/tupora/tp-archiver/cmd/tp-archiver@latest
```

Copy [examples/config.yaml](examples/config.yaml) to `tp-archiver.yaml`, edit it, then:

```bash
export TP_MYSQL_DSN='user:password@tcp(localhost:3306)/shop'
tp-archiver validate
tp-archiver run -dry-run orders
tp-archiver run orders
tp-archiver tui
```

S3 credentials come from `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, or from the
workload's IAM role.

## How rows stay safe

Each chunk goes through these steps in order:

1. Write the rows to storage.
2. Read the file back and compare checksums.
3. Write a manifest with the row count and checksum.
4. Save the checkpoint.
5. Delete those rows from the database, by key.

A failure at any step leaves the rows in the database, in the archive, or in both. So
**a crash can archive a chunk twice, but does not lose rows**. Remove duplicates by key
when you read an archive after a failed run.

Deletes repeat the `where` condition, so a row that no longer matches is kept. A row
that is edited between read and delete but still matches is deleted, and the archive
holds the version that was read. Choose a `where` that selects rows nobody edits.

Do not run the same job twice at the same time. The Helm chart prevents this.

## Avoiding slow primary-key scans

Walking a table by its auto-increment key is slow when the filter is on another column:
the database reads long stretches of rows that do not match. There are three ways to
deal with that:

| Setting | What it does | Use it when |
|---|---|---|
| `source.order_by` | Walks an index on the filter column, so only matching rows are read. Rows are still deleted by key. | The filter column is indexed and never NULL. This is the fastest option. |
| `source.scan_window` | Limits how many keys one query may scan (default 50000). | There is no such index. |
| `workers` | Uploads, verifies and deletes several chunks at once. | Storage is the slow part. |

Limits that keep these safe:

- `copy` mode allows neither `order_by` nor more than one worker, because it resumes
  from a saved position and could otherwise skip rows.
- Each worker adds delete load. Set `max_lag` so that the job pauses when a replica
  falls behind.
- MySQL before 8.0 and MariaDB before 10.3 can reuse an auto-increment value after a
  restart if the highest row was deleted. On those servers the highest row is kept.

## Modes

| Mode | Writes to storage | Deletes from the database |
|---|---|---|
| `archive` | yes | yes |
| `copy` | yes | no |
| `purge` | no | **yes, with no copy kept** |

`copy` only picks up rows with a higher key than the last one it copied. Use a `where`
that leaves out very recent rows, so that transactions still in progress are not skipped.

## Scheduling

- **Kubernetes:** the Helm chart in [charts/tp-archiver](charts/tp-archiver) creates one
  CronJob per schedule. For a single run, use [examples/kubernetes-job.yaml](examples/kubernetes-job.yaml).
- **Argo CD:** [examples/argocd-application.yaml](examples/argocd-application.yaml) deploys
  the chart. Argo CD manages the CronJob, and Kubernetes runs it on schedule.
- **Argo Workflows:** [examples/argo-cronworkflow.yaml](examples/argo-cronworkflow.yaml).
- **cron:** `0 2 * * * tp-archiver run -config /etc/tp-archiver.yaml`

No container image is published yet. Build one with `docker build -t <registry>/tp-archiver .`
and set `image.repository` in the chart.

Logs are JSON on stderr. The exit code is 0 on success, 1 if a job failed, and 2 for a bad
config or bad usage.

## Development

```bash
go test ./...
```

The MySQL integration test runs only when `TP_TEST_MYSQL_DSN` points at a disposable
database. CI always runs it.

New databases implement `Source` and new storage backends implement `Sink`, both in
[internal/core/core.go](internal/core/core.go). See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[FSL-1.1-ALv2](LICENSE.md). You may use, change and redistribute tp-archiver for any
purpose except offering it to others in a competing commercial product or service. Each
version becomes available under Apache 2.0 two years after its release. This is a
source-available license, not an OSI-approved open source license.

tp-archiver is an independent project. It contains no code from Percona Toolkit and is
not affiliated with or endorsed by Percona.
