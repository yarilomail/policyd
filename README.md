# policyd

Postfix policy service in Go for yarilo. It limits the number of recipients
that a mailbox sends to, and the number of messages that a mailbox receives,
in one clock hour. Limits for mailboxes and domains come from the user
database; a global limit comes from the configuration; the counters are in
Redis.

Status: skeleton. The binary prints its version and exits. The service comes
in the next pull requests.

Licensed under **AGPLv3**, see [LICENSE](LICENSE). **Website:** [yarilomail.org](https://yarilomail.org)

[![CI](https://github.com/yarilomail/policyd/actions/workflows/ci.yaml/badge.svg?branch=develop)](https://github.com/yarilomail/policyd/actions/workflows/ci.yaml) [![Go 1.27](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white)](app/go/go.mod) [![License: AGPL v3](https://img.shields.io/badge/license-AGPLv3-blue.svg)](LICENSE)

## Layout

| Path | Content |
|:--|:--|
| `app/go` | the Go module and the `Dockerfile` |
| `helm` | the Helm chart |
| `.github` | CI, secret scan, dependency checks, Dependabot |

## Build

```sh
cd app/go
go test ./...
go build -o yarilo-policyd .
```
