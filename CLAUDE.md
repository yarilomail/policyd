# policyd - repository conventions

Rules for anyone who changes this repository, people and agents alike.

## Git and pull requests

- Work on a branch from `develop` and open a pull request to `develop`. Do
  not push to `develop` or `main`. The owner merges.
- `main` gets changes only from `develop`, through a release pull request.
  `develop` builds go to GHCR only; Docker Hub gets the images of `main`.
- One open pull request at a time.
- Each pull request that changes the image or the chart changes `version`
  and `appVersion` in `helm/Chart.yaml` in the same pull request:
  `<next>-dev.N` on `develop`, `<next>` in the release pull request.
- No attribution of any tool or assistant in commit messages, pull request
  descriptions, code or documentation: no `Co-Authored-By`, no "Generated
  with" lines.
- Commit subjects are conventional commits: `<type>(<area>): <change>`, with
  the type one of `feat`, `fix`, `docs`, `refactor`, `perf`, `test`, `chore`,
  `ci`, for example `feat(limits): a receiving limit with aliases`. The area
  is optional. The release notes are built from these subjects by
  `cliff.toml`, the same file as in yarilo: a subject without a type is left
  out of the notes, and `ci:` commits are left out on purpose. A security fix
  carries a `SECURITY:` paragraph in its body, and the notes then list it
  under Security.
  The CI job Commit subjects checks every commit of a pull request into
  `develop` against this rule (`hack/ci/commit-subjects.sh`); merge commits
  are not checked.

## Issue labels

Set the labels with `--label` when you create the issue, not after.

- Exactly one type label: `bug`, `enhancement`, `phase`, `decision`,
  `documentation` or `question`. `phase` is never set with `enhancement`.
- A severity label only on a `bug`, and only when it applies: `data-loss`,
  `security`.
- Area labels when they apply: `config`, `testing`, `performance`,
  `release`, `architecture-first`, `dependencies`.

After you create the issue, read its labels back with `gh issue view`.

## No references to the reference product

Code, comments, commit messages, pull request titles and descriptions,
branch names and public documentation do not name the reference mail server
or link to its source. Say what the behaviour is, not where it comes from.
The private `yarilomail/docs-internal` repository is the one place where it
is named.

## No hardcoded behaviour values

A timeout, interval, retry count, limit or threshold that decides how
policyd behaves is never a constant in code. It is a configuration key: a
default in the defaults of the configuration and in `helm/values.yaml`,
read through the configuration loader, and documented in the settings
reference. A value that must stay below or above another is checked when
the configuration loads. New keys are the owner's decision: propose the key
and its default before you write the code. A pull request that adds such a
constant is rejected.

## Redis is only a store

Redis keeps the counters and nothing else happens there. policyd names the
keys, compares with the limit and sets the lifetime of the window. No Lua
scripts, no Redis functions, no `MULTI` with conditions, no comparison on
the Redis side: plain commands only (`GET`, `SET` with `NX` and a lifetime,
`INCRBY`, `DECRBY`, `PTTL`, `PEXPIRE`, `EXISTS`, `DEL`), sent one by one or
in a plain pipeline.

## Documentation

New documentation text is written in ASD-STE100 (Simplified Technical
English), in English. Public documentation lives in
`yarilomail/documentation`, not in this repository.

## Go

- Module `github.com/yarilomail/policyd`, in `app/go`. The Go version is the
  one of `app/go/go.mod`; it moves together with the other yarilo
  repositories.
- `GOTOOLCHAIN=local` in the image build: a newer `go.mod` fails the build.
- If SQLite comes through `modernc.org/sqlite`, `modernc.org/libc` moves only
  together with it, to the exact version it requires (Dependabot ignores it).

## Image

- Every stage of `app/go/Dockerfile` is on the same Alpine release as the
  yarilo image, pinned by digest.
