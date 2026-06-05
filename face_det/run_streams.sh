#!/usr/bin/env bash
# Publish three videotestsrc "ball" streams (white, red, green) to MediaMTX, one
# per RTSP path, so NX can show three cameras and to_nx_circle.py can push a
# distinct colored box per camera. Stops all three on Ctrl-C (or if any dies).
#
#   ./run_streams.sh
#
# MediaMTX must be up first (cd media && sudo docker compose up). Its `all` path
# uses source: publisher, so /video1../video3 are accepted without extra config.
#
# Each publisher mirrors the known-good single-stream gst-launch form, only the
# ball colour (foreground-color) and the destination path change.

set -u

RTSP_HOST="rtsp://127.0.0.1:554"
W=640; H=360; FPS=30

PIDS=()

cleanup() {
    echo
    echo "[run_streams] stopping ${#PIDS[@]} publishers..."
    for pid in "${PIDS[@]}"; do
        kill "$pid" 2>/dev/null
    done
    wait 2>/dev/null
}
trap cleanup EXIT INT TERM

publish() {
    local color="$1" path="$2"
    echo "[run_streams] publishing $path (foreground-color=$color)"
    gst-launch-1.0 -e \
        videotestsrc pattern=18 is-live=true foreground-color="$color" \
        ! "video/x-raw,width=$W,height=$H,framerate=$FPS/1" \
        ! videoconvert \
        ! timeoverlay halignment=left valignment=top font-desc="Sans, 28" \
        ! x264enc tune=zerolatency key-int-max="$FPS" speed-preset=ultrafast \
        ! h264parse \
        ! rtspclientsink location="$RTSP_HOST/$path" protocols=tcp \
        >/dev/null 2>&1 &
    PIDS+=($!)
}

publish 0xFFFFFF video1   # white ball
publish 0xFF0000 video2   # red ball
publish 0x00FF00 video3   # green ball

echo "[run_streams] all publishers started — Ctrl-C to stop."
echo "[run_streams] verify e.g.: ffprobe -rtsp_transport tcp $RTSP_HOST/video2"

# Wait for any publisher to exit, then cleanup() (via the trap) stops the rest.
wait -n
