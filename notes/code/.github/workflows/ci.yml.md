# `.github/workflows/ci.yml`

Continuous integration: GitHub runs this automatically to check each change.

## Lines 1–9

```yaml
name: ci

on:
  push:
  pull_request:

permissions:
  contents: read

```

Name; run on every push and pull request; the job's GitHub token may only **read** the repository.

## Lines 10–25

```yaml
jobs:
  test:
    runs-on: ubuntu-latest
    timeout-minutes: 20
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-go@v5
        with:
          go-version-file: go.mod
      - name: Formatting
        run: test -z "$(gofmt -l .)"
      - name: Vet
        run: go vet ./...
      - name: Tests with the race detector
        run: go test -race -count=1 ./...

```

Job `test`, on an Ubuntu machine, stopped after 20 minutes: fetch the code, install the Go version from `go.mod`, fail if `gofmt` would reformat anything (`test -z` = output is empty), run `go vet` (static checks), then all tests with the race detector. `-count=1` disables cached results.

## Lines 26–35

```yaml
  docker:
    runs-on: ubuntu-latest
    timeout-minutes: 15
    steps:
      - uses: actions/checkout@v4
      - name: Run the cluster demo
        run: ./scripts/demo.sh
      - name: Logs on failure
        if: failure()
        run: docker compose logs --tail=50
```

Job `docker` (runs in parallel): run the cluster demo with real containers; print logs if it fails. Note the demo *prints* balances but only fails if a command fails; it does not assert that they are 7000 and 3000.
