---
name: Phase 0 Skeleton CI
overview: Phase 0 delivers an idiomatic Go module layout with stub binaries and package shells, a Makefile for build/test/lint/fmt, and README documentation—including how to run the same checks a future pipeline would use—with no committed CI workflow file per your choice.
todos:
  - id: gitignore-makefile
    content: Add .gitignore and Makefile (build, test, lint, fmt) + optional .golangci.yml
    status: completed
  - id: cmd-stubs
    content: Add cmd/namenode, cmd/datanode, cmd/hdfs-cli stub mains (+ optional internal/version)
    status: completed
  - id: internal-pkg-shells
    content: Add internal/namenode, internal/datanode, pkg/hdfsclient doc/placeholder + one trivial test
    status: completed
  - id: readme-license
    content: Write README (usage, architecture, CI note, make targets) + LICENSE (e.g. Apache-2.0)
    status: completed
  - id: go-mod-tidy
    content: Run go mod tidy to populate go.sum
    status: completed
isProject: false
---

# Phase 0 – Project skeleton and local quality gates

## 1. Confirm scope (matches [docs/spec.md](docs/spec.md) §4)


| Spec requirement             | Plan                                                                                                                                                                                           |
| ---------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Go module + layout           | Yes: `cmd/*`, `internal/*`, `pkg/*` per [.cursor/rules/go-style.mdc](.cursor/rules/go-style.mdc)                                                                                               |
| Build / test / lint targets  | Yes: **Makefile** with `build`, `test`, `lint`, `fmt`                                                                                                                                          |
| CI on every push             | **Deferred in-repo:** no `.github/workflows` or `.gitlab-ci.yml`. README will document running `make lint test` (and optional `make build`) so you or a host can wire the same commands later. |
| README: usage + architecture | Yes: expand [README.md](README.md) from empty to a short overview + “how to build/test/lint”                                                                                                   |


**Rules alignment:** `internal/` holds implementation details; `pkg/` holds only APIs intended for external use (Phase 0: minimal stubs). No RPC, replication, or persistence—only placeholders and trivial mains.

**Note:** [go.mod](go.mod) is `module github.com/sid995/godfs` with `go 1.25.4`. Keep that module path in imports; CI-less plan does not change it.

---

## 2. Directory layout (to create)

```text
cmd/
  namenode/main.go      # stub: version/help, exit 0
  datanode/main.go
  hdfs-cli/main.go
internal/
  namenode/doc.go       # package doc only (or single placeholder .go)
  datanode/doc.go
  # internal/proto/     # omit until protobuf exists (Phase 3+)
pkg/
  hdfsclient/doc.go     # package doc + optional const Version
api/                    # optional: README only (“API specs will live here”)
```

No `api/` Go code in Phase 0 unless you want a one-line placeholder; a short `api/README.md` is enough to reserve the path from go-style.

---

## 3. Files to add and minimal content


| Path                           | Purpose                                                                                                                                                                                                        |
| ------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [.gitignore](.gitignore)       | Standard Go: `/bin/`, `*.test`, coverage, OS/IDE noise                                                                                                                                                         |
| [Makefile](Makefile)           | Targets below                                                                                                                                                                                                  |
| [.golangci.yml](.golangci.yml) | Minimal golangci-lint config (enable default linters, reasonable timeouts)                                                                                                                                     |
| `cmd/namenode/main.go`         | `main` prints name + version string, `os.Exit(0)`                                                                                                                                                              |
| `cmd/datanode/main.go`         | Same pattern                                                                                                                                                                                                   |
| `cmd/hdfs-cli/main.go`         | Same pattern (or `usage: hdfs-cli` one-liner)                                                                                                                                                                  |
| `internal/namenode/doc.go`     | `package namenode` + paragraph: NameNode implementation (future)                                                                                                                                               |
| `internal/datanode/doc.go`     | Same for DataNode                                                                                                                                                                                              |
| `pkg/hdfsclient/doc.go`        | `package hdfsclient` + paragraph: client library (future)                                                                                                                                                      |
| [README.md](README.md)         | Architecture bullets (NameNode / DataNode / client), roadmap pointer to [docs/spec.md](docs/spec.md), prerequisites (Go, optional golangci-lint), commands: `make build`, `make test`, `make lint`, `make fmt` |
| [LICENSE](LICENSE)             | Spec §5 says choose a license; recommend **Apache-2.0** text (single file)                                                                                                                                     |


**Optional:** `internal/version/version.go` with `var Version = "0.0.0-dev"` imported by all three `main` packages to avoid duplicating strings.

**Tests:** Add one trivial `_test.go` (e.g. in `pkg/hdfsclient` or `internal/namenode`) so `make test` proves the harness—e.g. `TestPlaceholder(t *testing.T)`.

After adding files: run `go mod tidy` locally (generates/updates `go.sum`).

---

## 4. Makefile targets (concrete behavior)

- `**build`:** `go build -o bin/ ./cmd/...` (ensure `bin/` in `.gitignore`)
- `**test`:** `go test ./...`
- `**fmt`:** `gofmt -w .` and/or `go run golang.org/x/tools/cmd/goimports@latest -w .` (document Go version requirement if using `go run` for goimports)
- `**lint`:** Prefer `golangci-lint run ./...` with version pinned in README for reproducibility; document install (`https://golangci-lint.run/`) since CI is not installing it automatically in-repo

**Simpler alternative for `lint` without golangci-lint:** `go vet ./...` only—acceptable for Phase 0 if you want zero extra tools; the spec asks for “lint” and go-style implies stronger checks, so **recommend golangci-lint** with a minimal `.golangci.yml`.

---

## 5. “CI” without a workflow file

In README, add a **“Continuous integration”** subsection:

- Run before push: `make fmt lint test` (or `make lint test` if fmt is optional in your habit).
- When you add GitHub Actions / GitLab CI later, use the same commands in a job on `ubuntu-latest` with `actions/setup-go` + cached modules, and install `golangci-lint` (or use official action).

This satisfies the *spirit* of Phase 0 locally; the spec’s “on every push” is fulfilled by **your** pipeline once you drop in a workflow—out of scope for this iteration per choice **c**.

---

## 6. What we explicitly defer

- No gRPC/protobuf, no `internal/proto` code
- No metrics/logging libraries beyond what `main` might print (ops rules apply in later phases)
- No Docker, no release automation

---

## 7. Verification checklist (after implementation)

- `make build` produces three binaries under `bin/`
- `make test` passes
- `make lint` passes (with golangci-lint installed)
- `make fmt` is idempotent (second run clean)
- README accurately describes layout and points to [docs/spec.md](docs/spec.md)

