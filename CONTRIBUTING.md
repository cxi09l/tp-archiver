# Contributing

## Terms

By opening a pull request you confirm that:

- The contribution is your own work, or you have the right to submit it.
- It is not copied, translated or adapted from Percona Toolkit or any other code under
  the GPL, AGPL or a similar license. That includes documentation and help text.
- Tupora may distribute it under this project's [license](LICENSE.md) and under other
  license terms.

If you have read the source of a similar GPL tool, describe the behaviour you want in an
issue and let someone else implement it.

## Dependencies

CI rejects dependencies under GPL, AGPL and similar licenses. MIT, BSD, Apache 2.0 and
MPL 2.0 are fine.

## Before you open a pull request

```bash
gofmt -l .
go vet ./...
go test -race ./...
```

Changes to `internal/core/runner.go` need a test showing that rows survive a failure at
the step you changed.
