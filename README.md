# policyd

Postfix policy service in Go for yarilo. It limits the number of recipients
that a mailbox sends to, and the number of messages that a mailbox receives,
in one window of `limit_window` (default `60m`). Limits for mailboxes and
domains come from the user database; a global limit comes from the
configuration; the counters are in Redis.

Licensed under **AGPLv3**, see [LICENSE](LICENSE). **Website:** [yarilomail.org](https://yarilomail.org)

[![CI](https://github.com/yarilomail/policyd/actions/workflows/ci.yaml/badge.svg?branch=develop)](https://github.com/yarilomail/policyd/actions/workflows/ci.yaml) [![Go 1.27](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white)](app/go/go.mod) [![Container](https://img.shields.io/badge/ghcr.io-policyd-blue?logo=github)](https://github.com/yarilomail/policyd/pkgs/container/policyd) [![Docker Hub](https://img.shields.io/docker/pulls/0kaba0/policyd?logo=docker&logoColor=white)](https://hub.docker.com/r/0kaba0/policyd) [![License: AGPL v3](https://img.shields.io/badge/license-AGPLv3-blue.svg)](LICENSE)

Status: the sending and the receiving limit. policyd counts the recipients
each mailbox sends to, and the messages each mailbox receives, in one
window. The limit of a mailbox comes from the user database: the mailbox
limit, else the domain limit, else the global `send_limit` or
`receive_limit`. The admin port serves `yarctl policyd`.

## Install

Install the published chart. Do not install from a clone of this
repository. The chart is in the GitHub container registry and has a cosign
signature:

```sh
helm upgrade --install policyd oci://ghcr.io/yarilomail/charts/policyd --version 0.1.1 -n mail -f values.yaml
```

Your `values.yaml` must set these keys:

- `config.redis_addr`;
- `admin.tls.serverName`;
- one source of the admin certificate: `admin.tls.secretName`,
  `admin.tls.certManager` or `admin.tls.caSecretName`.

[`hack/ci/lint-values.yaml`](hack/ci/lint-values.yaml) is an example that
sets only these keys. All other keys have their defaults. The image is
`docker.io/0kaba0/policyd`, with the tag of the chart version.

To verify the signature of the chart:

```sh
cosign verify ghcr.io/yarilomail/charts/policyd:0.1.1 \
  --certificate-identity https://github.com/yarilomail/policyd/.github/workflows/ci.yaml@refs/heads/main \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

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

The first message of a mailbox in a direction opens a window of
`limit_window`. The counter is a Redis key with the lifetime of the window.
The next messages only increase it. When the key expires, the window ends,
and the next message opens a new window from zero. The time of day has no
effect: a mailbox cannot send the limit at 10:59 and again at 11:00.

At RCPT policyd refuses a recipient when the limit of the window is already
reached. At the end of the message it adds `recipient_count` and refuses the
whole message when the total goes over the limit. A refusal is
`send_refused_action` (`450 4.7.1 ...`): the client can try again later.

On the receiving relay policyd counts each recipient at RCPT on the mailbox
it goes to, and refuses that recipient with `receive_refused_action` when
the mailbox is over its limit. With `alias_sql_query` (the alias query of
that relay) policyd follows the aliases: the alias row of the address, else
the mailbox itself, else the `@domain` row. A mailbox needs no alias row to
itself. The counter key comes from the user database, never from the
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

The query can also return `policyd_send_blocked`. This column stops all
sending of one mailbox. If the column is absent, NULL or 0, the mailbox is
not blocked. Any other number blocks it. A blocked mailbox gets
`send_blocked_action` (default `554 5.7.1 Sending is disabled for this
mailbox, contact the administrator`) at RCPT and at the end of the message.
policyd does this check first, before the limits and before Redis. Thus the
block stays in effect while Redis is not available, and it applies also
when `policyd_enabled` is 0. `send_blocked_action` must start with a 4xx or
a 5xx code; the other actions take a 4xx code only. The row comes through
the same cache as the limits: a block and its removal take effect on each
pod within `sql_cache_ttl`. While the database does not answer, policyd
uses the last row it knows. The block does not change receiving or logins.
Mail that Sieve sends (a vacation reply, a redirect) does not go through
policyd, so the block does not stop it.

## Log

Each line is one JSON object on standard output, with `time`, `level` and
`msg`. The lines of the Redis client library use the same format.
`log_level` sets the lowest level that policyd writes: `debug`, `info`
(default), `warn` or `error`.

- INFO: each refusal by a limit and each request of a blocked mailbox, one
  line for each request. A
  change of the Redis master is also INFO. When Redis answers again after a
  failure, policyd writes one INFO line.
- Debug: one line for each other decision. This includes the RCPT check of
  the sending relay, which writes no counter, and each request that gets
  `on_redis_error` without a call to Redis.
- ERROR: a failure of Redis or of the database, at most one line in
  `error_log_interval`. The first Redis failure of an outage always writes
  one line.

A decision line has `msg` `policyd: decision` and these fields: `direction`,
`protocol_state`, `result`, `mailbox` (the counter key), `recipient`,
`sasl_username`, `client_address`, `queue_id`, `instance`. When the limit is
known, the line also has `limit` and `level` (`mailbox`, `domain` or
`global`). When Redis answered, the line also has `used`, `left` and
`window_end`. The values of `result` are `refused`, `blocked`, `allowed`,
`exempt`, `unlimited`, `error`, `unauthenticated` and `misconfigured`. The
same values are the `result` label of `yarilo_policyd_requests_total`.

Examples, one for each result:

```json
{"time":"2026-12-25T17:05:12.4Z","level":"INFO","msg":"policyd: decision","direction":"send","protocol_state":"END-OF-MESSAGE","result":"refused","mailbox":"u41@d00001.test","recipient":"","sasl_username":"u41@d00001.test","client_address":"10.1.4.7","queue_id":"3F2A1286CFB","instance":"9c.6770a1b2.4e21.0","limit":3,"level":"mailbox","used":3,"left":0,"window_end":"2026-12-25T17:58:40Z"}
{"time":"2026-12-26T09:12:40.2Z","level":"INFO","msg":"policyd: decision","direction":"send","protocol_state":"RCPT","result":"blocked","mailbox":"u43@d00001.test","recipient":"u2@d00001.test","sasl_username":"u43@d00001.test","client_address":"10.1.4.7","queue_id":"","instance":"9c.6770a1b6.4e26.0"}
{"time":"2026-12-25T17:05:10.1Z","level":"DEBUG","msg":"policyd: decision","direction":"receive","protocol_state":"RCPT","result":"allowed","mailbox":"u40@d00001.test","recipient":"limit40@d00001.test","sasl_username":"","client_address":"203.0.113.7","queue_id":"","instance":"a1.6770a1b0.1b2.0","limit":3,"level":"mailbox","used":1,"left":2,"window_end":"2026-12-25T18:05:10Z"}
{"time":"2026-12-25T17:05:11.0Z","level":"DEBUG","msg":"policyd: decision","direction":"send","protocol_state":"RCPT","result":"exempt","mailbox":"noc@d00001.test","recipient":"u2@d00001.test","sasl_username":"noc@d00001.test","client_address":"10.1.4.7","queue_id":"","instance":"9c.6770a1b1.4e22.0"}
{"time":"2026-12-25T17:05:11.3Z","level":"DEBUG","msg":"policyd: decision","direction":"receive","protocol_state":"RCPT","result":"unlimited","mailbox":"postmaster@d00001.test","recipient":"postmaster@d00001.test","sasl_username":"","client_address":"203.0.113.7","queue_id":"","instance":"a1.6770a1b1.1b3.0","limit":0,"level":"mailbox"}
{"time":"2026-12-25T17:05:13.8Z","level":"DEBUG","msg":"policyd: decision","direction":"send","protocol_state":"RCPT","result":"error","mailbox":"u1@d00001.test","recipient":"u2@d00001.test","sasl_username":"u1@d00001.test","client_address":"10.1.4.7","queue_id":"","instance":"9c.6770a1b3.4e23.0","limit":300,"level":"global"}
{"time":"2026-12-25T17:05:14.2Z","level":"DEBUG","msg":"policyd: decision","direction":"send","protocol_state":"RCPT","result":"unauthenticated","mailbox":"","recipient":"u2@d00001.test","sasl_username":"","client_address":"10.1.4.9","queue_id":"","instance":"9c.6770a1b4.4e24.0"}
{"time":"2026-12-25T17:05:14.9Z","level":"DEBUG","msg":"policyd: decision","direction":"relay","protocol_state":"RCPT","result":"misconfigured","mailbox":"","recipient":"","sasl_username":"","client_address":"10.1.4.9","queue_id":"","instance":"9c.6770a1b5.4e25.0"}
```

## Admin port

`admin_listen` (default `:12342`) serves `yarctl policyd` over HTTPS:

| Route | Answer |
|:--|:--|
| `GET /api/policyd/status?user=A` | both directions of `A` for their current windows: the mailbox, domain and global limits, the level that applies, used, left, state (`blocked` for sending when `policyd_send_blocked` is set), `window_end` (now plus the remaining lifetime of the counter; `null` when no window is open) and `free_at` (the same time, when the state is `limited`); for receiving also the key `A` counts on after the aliases |
| `POST /api/policyd/reset` `{"user": A, "send": bool, "receive": bool}` | deletes the counter of the current window of each direction named; the next message opens a new window |
| `GET /api/policyd/stats` | the counters of this pod since its start |

The port does not start without TLS. It needs `admin_tls_cert`,
`admin_tls_key`, `admin_tls_ca` and `admin_token`, all together. A client
needs a certificate from that CA with one role in `admin_tls_roles`
(`<role>.role.yarilo.internal`), and `Authorization: Bearer` with the token.
The token is only `${ENV}`. An empty `admin_listen` turns the port off;
then no other admin key is needed. No log line shows the token or a path.
The chart makes the token Secret once (`<release>-policyd-api-token`) and
the certificate from an existing Secret, cert-manager, or the internal CA
Secret of yarilo (`admin.tls`). When the certificate, key or CA file changes,
policyd reads it again on the next connection, with no restart; a file that
cannot be used keeps the last good set, with one log line in
`error_log_interval`.

## Layout

| Path | Content |
|:--|:--|
| `app/go` | the Go module and the `Dockerfile` |
| `app/go/internal/config` | the configuration file and its checks |
| `app/go/internal/policy` | the policy protocol, with its size limits |
| `app/go/internal/counter` | the counters in Redis |
| `app/go/internal/admin` | the admin port: TLS, roles, token, routes |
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
