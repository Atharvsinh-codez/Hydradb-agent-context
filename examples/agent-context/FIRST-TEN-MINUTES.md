# First ten minutes with HydraDB private preview

Run this local exercise from the repository root with Bash, `curl`, Node.js 24
and a runnable `graph-node` built from this checkout. No npm install, external
account, provider, or real data is needed. Do not use an existing project or
point this exercise at a shared or remote node.

## Cold setup (not part of the ten minutes)

If you do not already have a runnable binary, install the
[native build prerequisites](../../README.md#prerequisites), including `just`
and the repository-pinned Rust toolchain. On Ubuntu 24.04, install `just` from
apt if needed (`sudo apt-get install -y just`), then build the pinned LAGraph
archive:

```bash
bash scripts/install_lagraph.sh "$HOME/.local/hydradb-lagraph"
export LAGRAPH_LIB_DIR="$HOME/.local/hydradb-lagraph/lib"
```

```bash
just native-check
just build-agent-context-node
```

This source build downloads pinned dependencies and can take several minutes.
The default binary is `target/debug/graph-node`. If using a custom Cargo target
directory, set `HYDRADB_GRAPH_NODE` to the absolute path of its `debug/graph-node`.

## Boot an empty local node

The block below uses ports 18443 (API), 17687 (Bolt), and 19091 (admin), all on
`127.0.0.1`. Make sure they are free before running it. It creates fresh, private
temporary storage, initializes an empty preview manifest with the operator
console, and waits for the admin readiness endpoint. The subshell stops the node
and removes the fixture and its credentials on exit.

## From an empty project on the ready node

Run the whole block below. The timed part starts after the node is ready:

1. Use the supported operator `invite` to create project `pilot` in `cell-0`
   and issue Alice a read/write bundle with publisher rights on the write key.
   Use `grant` for Bob, a non-publisher in the same project. The operator writes
   both bundles to private files; do not open or print them.
2. Run the [TypeScript example](onboarding.ts). It imports the real
   [`PreviewClient`](preview.ts) directly, reads the bundles server-side,
   and uses three-dimensional fixture vectors. Each call to `session` makes a
   new SDK client; the memory belongs to the authenticated subject, not a client
   instance.
3. Check the four `OK` lines. Wrong-scope requests are denied, a new Alice
   session recalls the fact while Bob cannot, and forgetting it removes it from
   both recall and listing. Bob's knowledge search returns `r1` while `r2` is
   staged, then only `r2` with its URI, version, and chunk after publication.
   The citation URI is a fixture label; no request is made to it.

```bash
env -i PATH="$PATH" HOME="$HOME" \
  HYDRADB_GRAPH_NODE="${HYDRADB_GRAPH_NODE:-$PWD/target/debug/graph-node}" bash <<'BASH'
set -euo pipefail
umask 077
test -x "$HYDRADB_GRAPH_NODE" || { echo "Build graph-node or set HYDRADB_GRAPH_NODE" >&2; exit 1; }
root=$(mktemp -d)
cleanup() {
  if [ -n "${pid:-}" ]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  rm -rf "$root"
}
trap cleanup EXIT
mkdir "$root/store" "$root/cache"
node -e 'process.stdout.write(require("node:crypto").randomBytes(36).toString("base64url"))' > "$root/graph-token"

export RUST_MIN_STACK=33554432
export CLOUD_PROVIDER=local LOCAL_PATH="$root/store"
export GRAPH_NAMESPACE=onboarding-fixture GRAPH_ID=default GRAPH_CELLS=cell-0 GRAPH_CELL_ID=cell-0
export GRAPH_NODE_ID=node-0 GRAPH_DATA_PATH=graph-data
export GRAPH_DATA_CACHE_BYTES=67108864 GRAPH_DATA_CACHE_DIR="$root/cache"
export GRAPH_HTTP_ADDR=127.0.0.1:18443 GRAPH_ADMIN_ADDR=127.0.0.1:19091
export GRAPH_BOLT_ADDR=127.0.0.1:17687 GRAPH_ADVERTISED_BOLT_ADDR=127.0.0.1:17687
export GRAPH_BOLT_NODE_ADDRESSES=node-0=127.0.0.1:17687
export GRAPH_ALLOW_PLAINTEXT=true GRAPH_USAGE_REPORT_ENABLED=false GRAPH_AUTH_TOKEN_FILE="$root/graph-token"
export GRAPH_AGENT_CONTEXT=true GRAPH_AGENT_CONTEXT_PRINCIPALS_FILE="$root/principals.json"
export GRAPH_AGENT_CONTEXT_PREVIEW_GUARD_DIR="$root/guard"

operator() {
  node examples/agent-context/operator.ts \
    "$GRAPH_AGENT_CONTEXT_PRINCIPALS_FILE" "$GRAPH_AGENT_CONTEXT_PREVIEW_GUARD_DIR" "$@"
}
operator init
"$HYDRADB_GRAPH_NODE" > "$root/node.log" 2>&1 &
pid=$!
ready=false
for ((i=0; i<120; i++)); do
  kill -0 "$pid" 2>/dev/null || break
  if curl --fail --silent --max-time 0.5 "http://$GRAPH_ADMIN_ADDR/readyz" >/dev/null; then
    ready=true
    break
  fi
  sleep 0.1
done
if [ "$ready" != true ]; then
  echo "Fixture node did not become ready; check the binary and the three loopback ports" >&2
  exit 1
fi

time {
  operator invite pilot cell-0 fixture-v1 3 alice "$root/alice.json" publisher
  operator grant pilot bob "$root/bob.json"
  node examples/agent-context/onboarding.ts "http://$GRAPH_HTTP_ADDR" \
    "$root/alice.json" "$root/bob.json"
}
BASH
```

To repeat, rerun the whole block in a fresh fixture. The project ID, memory key,
and publication job IDs are intentionally fixed. This is not a deployment
recipe: plaintext is allowed only for this isolated loopback run. For managed
state, TLS, and the preview's credential rules, see [Private preview](PREVIEW.md).
