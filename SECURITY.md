# Security Policy

## Supported versions

Tollgate is pre-1.0. Security fixes land on `main` and in the next tagged release.

| Version | Supported |
|---|---|
| `main` / latest release | Yes |
| older releases | No |

## Reporting a vulnerability

**Please do not open a public issue.** Report privately through GitHub:
[Security → Report a vulnerability](https://github.com/raorupesh/tollgate/security/advisories/new).

Include what you can of:

- affected version or commit, and configuration (with secrets removed);
- the impact (for example: data leaks past redaction, auth bypass, memory exhaustion, crash);
- steps or a proof of concept to reproduce.

What to expect:

- acknowledgement within **3 working days**;
- an initial assessment and severity within **7 days**;
- a fix or mitigation plan for confirmed High/Critical issues within **30 days**, with
  coordinated disclosure through a GitHub Security Advisory crediting you (unless you prefer
  otherwise).

## Scope

In scope: everything in this repository, including redaction bypasses (sensitive data
reaching an exporter or the disk queue), authentication bypasses, unbounded memory or disk
growth from client input, and crashes triggered by crafted OTLP payloads.

Out of scope: vulnerabilities in third-party backends Tollgate exports to, and findings that
require an attacker to already control the config file or the host.

## Security design

See [docs/THREAT_MODEL.md](docs/THREAT_MODEL.md) for the threat model and the controls behind
each threat, and [docs/OPERATIONS.md](docs/OPERATIONS.md#hardening-checklist) for the
deployment hardening checklist.
