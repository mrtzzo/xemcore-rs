# Security policy

xemcore handles exchange API keys and can place real orders on Binance USD-M
Futures. Security reports are taken seriously. The project is currently in BETA.

## Supported versions

Security fixes target the latest `0.2.x` code on the `main` branch. Older
commits and forks are not maintained by this repository.

## Reporting a vulnerability

Do not open a public issue, discussion or pull request for a vulnerability or
for leaked credentials.

Use GitHub private vulnerability reporting:

**https://github.com/mrtzzo/xemcore-rs/security/advisories/new**

Include:

- the affected component or file (engine, execution, reconciliation,
  supervisor/shim, web dashboard, SDK, etc.);
- the version or commit you tested;
- reproduction steps or a proof of concept;
- the impact you believe it has;
- any suggested fix.

Never include live API keys, account credentials, session cookies, production
databases or real account data in a report. Use demo/test keys, redacted values
or a local reproduction.

You should receive an acknowledgement on a best-effort basis, usually within a
few days. Please allow time for a fix and coordinated disclosure before writing
about the issue publicly.

## Scope

In scope:

- Engine, risk checks, order placement, protection orders, reconciliation and
  accounting logic.
- Strategy sandbox, rlimits, uid/gid dropping, seccomp filter, process group
  handling and journal delivery.
- Web dashboard authentication, session handling, IP allowlist and read-only
  API enforcement.
- SQLite persistence and backtest storage.
- Python SDK and daemon/CLI socket permissions.
- Credential handling, validation and log redaction.

Out of scope:

- Vulnerabilities in Binance itself or in third-party dependencies that are
  already fixed upstream.
- Misconfigured deployments, such as exposing the dashboard without login,
  running untrusted strategies with `network: allow`, or giving a strategy
  account more permissions than it needs.
- Reports that require the attacker to already have full control of the host.

## Operational security reminders

- Keep `/var/lib/xemcore/credentials.json` at mode `0600` and never commit it.
- Use a read-only key for `SIMULATED` and a Futures-only key with withdrawals
  disabled for `REAL`.
- Keep the dashboard on localhost or behind a reverse proxy with TLS and login
  enabled.
- Run `xemcore kill` / `xemcore kill --close` if you suspect unwanted activity,
  and check the audit and reconciliation logs.
- Back up the SQLite database with `xemcore backup`; backups contain account
  and trade history even though API keys live in a separate file.
