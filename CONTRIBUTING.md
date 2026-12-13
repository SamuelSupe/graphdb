# Contributing to GGraphDB 3.x

Use the `3.0` branch and the Go module `github.com/SamuelSupe/graphdb/v3` for object-storage changes. Keep the `/v1` HTTP contract, SDK examples and [OpenAPI](docs/openapi.yaml) aligned. See [version boundaries](docs/naming-and-compatibility.md) before changing persisted data.

Build and test on Linux with Go 1.27.3, Node 24 and Python 3. Use OrbStack on macOS. The console tests rely on lossless JSON handling in Node 24. Keep generated state, test credentials, profiling data and customer data outside version control.

```sh
RELEASE_GATE_VERIFY_ONLY=1 scripts/release_gate.sh
```

Verification-only mode runs workspace checks, version checks, module verification, build, vet, both Go suites, console tests, Python tooling and SDK tests. S3-backed backup tests require the test variables in the [release checklist](docs/release-checklist.md). The Python live-server tests run during the integration phase.

Use a disposable S3-compatible bucket for integration. Include a regression at the observable boundary of each fix. For write changes check publication, idempotent retry and restart. For lifecycle changes check interrupted work, historical retention and tenant isolation. For console changes exercise the affected flows in Chrome.

The [release checklist](docs/release-checklist.md) describes the extended gate, packaging and GitHub verification.
