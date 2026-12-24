# policyd

Postfix policy service in Go for yarilo. It limits the number of recipients
that a mailbox sends to, and the number of messages that a mailbox receives,
in one clock hour. Limits for mailboxes and domains come from the user
database; a global limit comes from the configuration; the counters are in
Redis.

Status: the sending and the receiving limit. policyd counts the recipients
each mailbox sends to, and the messages each mailbox receives, in one clock
hour. The limit of a mailbox comes from the user database: the mailbox
limit, else the domain limit, else the global `send_limit` or
`receive_limit`. The admin port comes in the next pull request.

## Postfix configuration

```
# main.cf of the relay that takes mail from the mailboxes
smtpd_recipient_restrictions   = check_policy_service { inet:policyd:12341,
    timeout=10s, default_action=DUNNO, policy_context=send }
smtpd_end_of_data_restrictions = check_policy_service { inet:policyd:12341,
    timeout=10s, default_action=DUNNO, policy_context=send }
```

```
# main.cf of the relay that takes mail from the internet, last in the list,
# after reject_unlisted_recipient
smtpd_recipient_restrictions = ... reject_unlisted_recipient,
    check_policy_service { inet:policyd:12341, timeout=10s,
    default_action=DUNNO, policy_context=receive }
```

At RCPT policyd refuses a recipient when the limit of the hour is already
reached. At the end of the message it adds `recipient_count` and refuses the
whole message when the total goes over the limit. A refusal is
`send_refused_action` (`450 4.7.1 ...`): the client can try again later.

On the receiving relay policyd counts each recipient at RCPT on the mailbox
it goes to, and refuses that recipient with `receive_refused_action` when
the mailbox is over its limit. With `alias_sql_query` (the alias query of
that relay) policyd follows the aliases: the row of the address, else the
`@domain` row. The counter key comes from the alias table, never from the
address the sender wrote alone:

- An alias to several mailboxes counts on its own row with the global
  limit. Behind a catch-all row that is the `@domain` row.
- A loop or more than `alias_max_hops` rows counts on the same row with the
  global limit, and policyd logs a warning.
- When the alias answer is not known (the query failed and there is no
  earlier answer), policyd does not count the recipient and answers
  `DUNNO`. The failure is counted and logged.

Without `alias_sql_query` the counter key is the recipient address as the
sender wrote it. In a domain with a catch-all row every invented address is
a valid recipient, so each one makes its own counter. An installation with
a catch-all row must set `alias_sql_query`.

## Configuration

One YAML file, `-config` (default `/etc/policyd/policyd.yaml`, or
`POLICYD_CONFIG`). A key that policyd does not know stops the start. A
password is only `${ENV}`, the name of an environment variable set from a
Secret. The chart writes the file from `config` in `helm/values.yaml`, where
every key has its default.

The user database is optional. Set `sql_driver` (`mysql`, `postgres` or
`sqlite`), `sql_dsn` as `${ENV}` and `limits_sql_query`. The query returns
one row with the columns `policyd_enabled`, `policyd_send_mailbox`,
`policyd_receive_mailbox`, `policyd_send_domain` and
`policyd_receive_domain`. In the query, `%s` is the address and `%d` is its
domain. policyd sends both as bound parameters, never as query text. A NULL
value, a missing row or a failed query gives the next level. `0` is no
limit. `policyd_enabled` = 0 puts the mailbox outside the limits. Use a
database user that can only read. policyd starts without a database
connection.

Licensed under **AGPLv3**, see [LICENSE](LICENSE). **Website:** [yarilomail.org](https://yarilomail.org)

[![CI](https://github.com/yarilomail/policyd/actions/workflows/ci.yaml/badge.svg?branch=develop)](https://github.com/yarilomail/policyd/actions/workflows/ci.yaml) [![Go 1.27](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white)](app/go/go.mod) [![License: AGPL v3](https://img.shields.io/badge/license-AGPLv3-blue.svg)](LICENSE)

## Layout

| Path | Content |
|:--|:--|
| `app/go` | the Go module and the `Dockerfile` |
| `app/go/internal/config` | the configuration file and its checks |
| `app/go/internal/policy` | the policy protocol, with its size limits |
| `app/go/internal/counter` | the counters in Redis |
| `app/go/internal/limits` | the limits query, the mailbox, domain and global levels, the cache |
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
