#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# Streaming system — manual test script
# Run from the streaming/ directory after `docker compose up --build`
# ─────────────────────────────────────────────────────────────────────────────
set -euo pipefail

GREEN='\033[0;32m'; YELLOW='\033[1;33m'; RED='\033[0;31m'; NC='\033[0m'
ok()   { echo -e "${GREEN}  ✓ $*${NC}"; }
warn() { echo -e "${YELLOW}  ! $*${NC}"; }
fail() { echo -e "${RED}  ✗ $*${NC}"; }

http_get() { curl -sf --max-time 4 "$1"; }
http_post(){ curl -sf --max-time 4 -X POST "$1"; }

echo "══════════════════════════════════════════════════════════"
echo "  Streaming system — component test"
echo "══════════════════════════════════════════════════════════"
echo ""

# ─── 1. Service health ────────────────────────────────────────────────────────
echo "▶ 1. Service reachability"

for svc in "http://localhost:8080/ (api-service)" \
           "http://localhost:8081/ (camera-simulator)" \
           "http://localhost:8083/health (stream-tester)" \
           "http://localhost:9997/v3/paths/list (mediamtx API)"; do
  url=$(echo "$svc" | cut -d' ' -f1)
  name=$(echo "$svc" | cut -d' ' -f2-)
  if http_get "$url" > /dev/null 2>&1; then
    ok "$name — reachable"
  else
    fail "$name — NOT reachable"
  fi
done
echo ""

# ─── 2. Camera list ───────────────────────────────────────────────────────────
echo "▶ 2. Camera list from api-service (GET /cameras)"
CAMERAS=$(http_get "http://localhost:8080/cameras")
echo "$CAMERAS" | python3 -m json.tool 2>/dev/null || echo "$CAMERAS"
echo ""

# ─── 3. Debug state ──────────────────────────────────────────────────────────
echo "▶ 3. api-service debug (GET /debug)"
DEBUG=$(http_get "http://localhost:8080/debug")
echo "$DEBUG" | python3 -m json.tool 2>/dev/null || echo "$DEBUG"
echo ""

# ─── 4. MediaMTX active paths ────────────────────────────────────────────────
echo "▶ 4. MediaMTX active paths"
MTX=$(http_get "http://localhost:9997/v3/paths/list")
echo "$MTX" | python3 -m json.tool 2>/dev/null || echo "$MTX"
echo ""

# ─── 5. Start all 4 cameras ───────────────────────────────────────────────────
echo "▶ 5. Starting all 4 cameras via camera-simulator..."
for cam in cam1 cam2 cam3 cam4; do
  if http_post "http://localhost:8081/cameras/$cam/start" > /dev/null 2>&1; then
    ok "Started $cam"
  else
    fail "Could not start $cam"
  fi
done

echo ""
echo "   Waiting 4 s for FFmpeg to connect to MediaMTX..."
sleep 4

# ─── 6. Check cameras are streaming ──────────────────────────────────────────
echo ""
echo "▶ 6. Camera simulator live stats (GET /stats)"
STATS=$(http_get "http://localhost:8081/stats")
echo "$STATS" | python3 -m json.tool 2>/dev/null || echo "$STATS"

# Count active
ACTIVE=$(echo "$STATS" | python3 -c "
import json, sys
cams = json.load(sys.stdin)
active = [c for c in cams if c.get('active')]
print(len(active))
" 2>/dev/null || echo "?")
echo ""
if [ "$ACTIVE" = "4" ]; then
  ok "All 4 cameras are streaming"
elif [ "$ACTIVE" != "?" ] && [ "$ACTIVE" -gt 0 ]; then
  warn "$ACTIVE / 4 cameras are streaming"
else
  fail "No cameras are streaming — check camera-simulator logs"
fi

# ─── 7. MediaMTX paths after cameras started ─────────────────────────────────
echo ""
echo "▶ 7. MediaMTX active paths (after camera start)"
http_get "http://localhost:9997/v3/paths/list" | python3 -c "
import json, sys
data = json.load(sys.stdin)
paths = data.get('items', [])
if not paths:
    print('  (no active paths)')
for p in paths:
    src  = p.get('source') or {}
    rdr  = len(p.get('readers', []))
    ready= p.get('ready', False)
    print(f'  path={p[\"name\"]:12s}  ready={str(ready):5s}  source_type={src.get(\"type\",\"none\"):15s}  readers={rdr}')
" 2>/dev/null || echo "(python3 not available — raw JSON follows)"
echo ""

# ─── 8. WHEP connectivity test (requires curl with SDP support) ──────────────
echo "▶ 8. WHEP endpoint check (camera1 → camera3)"
for path in camera1 camera2 camera3 camera4; do
  url="http://localhost:8889/${path}/whep"
  # A minimal SDP offer — just checks that the endpoint exists (200 or 201)
  STATUS=$(curl -sf --max-time 4 -o /dev/null -w "%{http_code}" \
    -X POST "$url" \
    -H "Content-Type: application/sdp" \
    -d "v=0
o=- 0 0 IN IP4 127.0.0.1
s=-
t=0 0
m=video 0 RTP/AVP 96
a=rtpmap:96 H264/90000" 2>/dev/null || echo "000")
  if [ "$STATUS" = "201" ] || [ "$STATUS" = "200" ]; then
    ok "WHEP /${path} → HTTP $STATUS"
  elif [ "$STATUS" = "000" ]; then
    fail "WHEP /${path} → connection refused (is port 8889 mapped?)"
  else
    warn "WHEP /${path} → HTTP $STATUS (stream may not be active yet)"
  fi
done
echo ""

# ─── 9. Stop all cameras ─────────────────────────────────────────────────────
echo "▶ 9. Stopping all cameras..."
for cam in cam1 cam2 cam3 cam4; do
  http_post "http://localhost:8081/cameras/$cam/stop" > /dev/null 2>&1 && ok "Stopped $cam"
done
echo ""

# ─── 10. HLS startup latency (stream-tester) ─────────────────────────────────
echo "▶ 10. HLS startup latency (stream-tester → POST watch → playlist ready)"
LATENCY=$(curl -sf --max-time 60 "http://localhost:8083/test/latency?camera_id=cam1" 2>/dev/null || echo "")
if [ -n "$LATENCY" ]; then
  echo "$LATENCY" | python3 -m json.tool 2>/dev/null || echo "$LATENCY"
  TOTAL=$(echo "$LATENCY" | python3 -c "import json,sys; print(json.load(sys.stdin).get('total_ms','?'))" 2>/dev/null || echo "?")
  OK=$(echo "$LATENCY" | python3 -c "import json,sys; print(json.load(sys.stdin).get('ok',False))" 2>/dev/null || echo "False")
  if [ "$OK" = "True" ]; then
    ok "Playlist ready in ${TOTAL} ms total"
  else
    warn "Latency test did not complete — is stream-tester running?"
  fi
else
  warn "stream-tester not reachable on :8083"
fi
echo ""

echo "══════════════════════════════════════════════════════════"
echo "  Test complete.  Open http://localhost:8080 to view UI"
echo "  Latency API: http://localhost:8083/test/latency?camera_id=cam1"
echo "══════════════════════════════════════════════════════════"
