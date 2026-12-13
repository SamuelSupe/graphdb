# Security Policy

## Release lines

The `3.0` branch carries object-storage releases. Use the [v3.1.0 release](https://github.com/SamuelSupe/graphdb/releases/tag/v3.1.0) and include the exact build commit in reports. See [version boundaries](docs/naming-and-compatibility.md) for migration details.

### Local-disk series on main

| Version | Security fixes |
| --- | --- |
| 2.x | Yes; use the latest 2.x release |
| 1.x / local prereleases | Superseded by 2.x; no migration support |
| Older | No |

The [Latest release](https://github.com/SamuelSupe/graphdb/releases/latest) follows 2.x. Separate patch backports to older minor versions are not promised.

## Reporting A Vulnerability

Do not open a public issue containing an exploit, credential, tenant data, or
unpatched vulnerability detail. Use the repository host's private security
advisory channel or contact the project maintainers through the private
engineering support channel. Include:

- affected version and build commit from `graphdb version`;
- deployment mode and storage/coordinator type;
- minimal reproduction and impact;
- whether the data/admin listeners were reachable without the gateway;
- proposed disclosure timing, if applicable.

Maintainers should acknowledge a report, assign severity and owner, reproduce
it in an isolated environment, and coordinate a fixed release before public
disclosure.

## Deployment Boundary

Follow the [production deployment guide](deploy/production/README.md) for the gateway and private listeners. A configured service token authenticates a shared caller. The gateway is responsible for user identity, tenant scoping and role checks. Derive `X-Tenant-ID` from the authenticated request. Keep the storage and coordination services private.

Never attach object-store data, access tokens, or
customer graph exports to a public report.
