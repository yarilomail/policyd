# policyd

Postfix policy service in Go for yarilo. It limits the number of recipients
that a mailbox sends to, and the number of messages that a mailbox receives,
in one clock hour. Limits for mailboxes and domains come from the user
database; a global limit comes from the configuration; the counters are in
Redis.

Status: the sending limit. policyd counts the recipients each mailbox sends
to in one clock hour against the global `send_limit`. Limits from the user
database, the receiving limit and the admin port come in the next pull
requests.

## Postfix configuration

```
# main.cf of the relay that takes mail from the mailboxes
smtpd_recipient_restrictions   = check_policy_service { inet:policyd:12341,
    timeout=10s, default_action=DUNNO, policy_context=send }
smtpd_end_of_data_restrictions = check_policy_service { inet:policyd:12341,
    timeout=10s, default_action=DUNNO, policy_context=send }
```

At RCPT policyd refuses a recipient when the limit of the hour is already
reached. At the end of the message it adds `recipient_count` and refuses the
whole message when the total goes over the limit. A refusal is
`send_refused_action` (`450 4.7.1 ...`): the client can try again later.

## Configuration

One YAML file, `-config` (default `/etc/policyd/policyd.yaml`, or
`POLICYD_CONFIG`). A key that policyd does not know stops the start. A
password is only `${ENV}`, the name of an environment variable set from a
Secret. The chart writes the file from `config` in `helm/values.yaml`, where
every key has its default.

Licensed under **AGPLv3**, see [LICENSE](LICENSE). **Website:** [yarilomail.org](https://yarilomail.org)

[![CI](https://github.com/yarilomail/policyd/actions/workflows/ci.yaml/badge.svg?branch=develop)](https://github.com/yarilomail/policyd/actions/workflows/ci.yaml) [![Go 1.27](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white)](app/go/go.mod) [![License: AGPL v3](https://img.shields.io/badge/license-AGPLv3-blue.svg)](LICENSE)

## Layout

| Path | Content |
|:--|:--|
| `app/go` | the Go module and the `Dockerfile` |
| `app/go/internal/config` | the configuration file and its checks |
| `app/go/internal/policy` | the policy protocol, with its size limits |
| `app/go/internal/counter` | the counters in Redis |
| `app/go/internal/server` | the policy port, the decisions and the metrics |
| `helm` | the Helm chart |
| `.github` | CI, secret scan, dependency checks, Dependabot |

## Build

```sh
cd app/go
# the counter tests need a Redis database they may empty
POLICYD_TEST_REDIS=redis://127.0.0.1:6379/15 go test ./...
go build -o yarilo-policyd .
```
