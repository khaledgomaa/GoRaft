#!/usr/bin/env bash
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

TEST_NAME="${1:-TestInitialElection3A}"
TRACE_JSONL="/tmp/raft_events.jsonl"
VIEWER_HTML="$SCRIPT_DIR/viewer.html"
TRACE_JS="$SCRIPT_DIR/raft_events.js"

# 1. Clear previous trace and rebuild raft1d
rm -f "$TRACE_JSONL"
go build -o main/raft1d main/raft1d.go

# 2. Run the test (continue to open viewer even if test fails!)
go test -race -count=1 -run "$TEST_NAME" ./raft1 || true

# 3. Wrap the JSONL into a JS variable so viewer.html can auto-load it locally
if [ -f "$TRACE_JSONL" ]; then
  {
    echo 'window.RAFT_TRACE = `'
    sed 's/`/\\`/g' "$TRACE_JSONL"
    echo '`;'
  } > "$TRACE_JS"
  # 4. Open viewer.html in your default browser on macOS
  open "$VIEWER_HTML"
else
  echo "No trace file found at $TRACE_JSONL"
fi