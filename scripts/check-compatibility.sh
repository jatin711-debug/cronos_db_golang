#!/usr/bin/env bash
# Compares this checkout with an earlier release, for what docs/COMPATIBILITY.md
# promises: the Go client's API, the gRPC messages and the server's flags.
#
#   scripts/check-compatibility.sh v1.0.0
#
# Fails if something was removed or changed. Needs the release's tag, and
# network access for the two tools it installs in a temporary directory.
set -euo pipefail
[[ $# -eq 1 ]] || { echo "usage: $0 <tag of the earlier release>" >&2; exit 2; }
cd "$(dirname "$0")/.."
tag=$(git rev-parse --verify --quiet "refs/tags/$1^{commit}") || { echo "$0: no tag $1" >&2; exit 2; }

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export CGO_ENABLED=0
GOBIN="$tmp/bin" go install golang.org/x/exp/cmd/apidiff@v0.0.0-20261221221335-b60be12c2001
GOBIN="$tmp/bin" go install github.com/bufbuild/buf/cmd/buf@v1.50.0
mkdir "$tmp/old"
git archive "$tag" | tar -x -C "$tmp/old"
failed=0

echo "== pkg/client"
(cd "$tmp/old" && "$tmp/bin/apidiff" -w "$tmp/client" ./pkg/client)
removed=$("$tmp/bin/apidiff" -incompatible "$tmp/client" ./pkg/client)
[[ -z $removed ]] || { echo "$removed"; failed=1; }

echo "== proto"
printf 'version: v2\nbreaking:\n  use:\n    - WIRE_JSON\n' > "$tmp/old/proto/buf.yaml"
mkdir "$tmp/new" && cp proto/*.proto "$tmp/old/proto/buf.yaml" "$tmp/new/"
(cd "$tmp/new" && "$tmp/bin/buf" breaking --against "$tmp/old/proto") || failed=1

echo "== flags of the server"
flags() { "$1" --help 2>&1 | grep -oE '^ +-[a-z0-9-]+' | tr -d ' ' | sort -u; }
(cd "$tmp/old" && go build -o "$tmp/server-old" ./cmd/api)
go build -o "$tmp/server-new" ./cmd/api
missing=$(comm -23 <(flags "$tmp/server-old") <(flags "$tmp/server-new"))
[[ -z $missing ]] || { echo "removed: $missing"; failed=1; }

[[ $failed -eq 0 ]] && echo "compatible with $1"
exit "$failed"
