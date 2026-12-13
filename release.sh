#!/usr/bin/env bash
set -euo pipefail
cat <<'HELP'
GGraphDB 3.x releases use the object-storage branch 3.0.
1. Follow docs/release-checklist.md and complete scripts/release_gate.sh.
2. Commit the reviewed tree, run scripts/package_v3.sh and verify the archives.
3. Re-run integration tests with GRAPHDB_GATE_BINARY set to the extracted server.
4. Push the verified 3.0 branch and annotated v3.x tag to GitHub together.
5. Verify the six GitHub assets, publish with --latest=false and recheck the refs.
This helper only displays instructions.
HELP
