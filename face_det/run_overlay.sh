#!/usr/bin/env bash
# Start the RTSP test stream and the NX overlay pusher together, and stop both
# on Ctrl-C (or if either one dies).
#
#   ./run_overlay.sh            # use the LATENCY_OFFSET_MS default in the script
#   ./run_overlay.sh -300       # override the latency offset (ms) for tuning
#
# The two programs need different interpreters:
#   - rtsp_videotestsrc.py  -> system python3 (/usr/bin/python3, has gi/GStreamer)
#   - to_nx_circle.py       -> venv python    (myenv/bin/python3, has websockets/cv2)

set -u
cd "$(dirname "$0")"

SERVER_PY="/usr/bin/python3"
CLIENT_PY="myenv/bin/python3"
[ -x "$CLIENT_PY" ] || CLIENT_PY="python3"   # fall back if venv missing

SERVER_PID=""
CLIENT_PID=""

cleanup() {
    echo
    echo "[run_overlay] stopping..."
    [ -n "$CLIENT_PID" ] && kill "$CLIENT_PID" 2>/dev/null
    [ -n "$SERVER_PID" ] && kill "$SERVER_PID" 2>/dev/null
    wait 2>/dev/null
}
trap cleanup EXIT INT TERM

# 1. Start the RTSP stream server.
echo "[run_overlay] starting rtsp_videotestsrc.py ..."
"$SERVER_PY" rtsp_videotestsrc.py &
SERVER_PID=$!

# 2. Wait until it is actually listening on 8555 (up to ~15s).
echo "[run_overlay] waiting for the stream on :8555 ..."
for _ in $(seq 1 30); do
    if ss -ltn 2>/dev/null | grep -q ':8555'; then
        echo "[run_overlay] stream is up."
        break
    fi
    # bail out early if the server already died
    kill -0 "$SERVER_PID" 2>/dev/null || { echo "[run_overlay] server exited early"; exit 1; }
    sleep 0.5
done

# 3. Start the detector/pusher, forwarding any latency-offset argument.
echo "[run_overlay] starting to_nx_circle.py $* ..."
"$CLIENT_PY" to_nx_circle.py "$@" &
CLIENT_PID=$!

# 4. Wait for either process to exit, then cleanup() (via the trap) stops both.
wait -n
