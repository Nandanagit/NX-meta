"""
gen_streams.py — pre-generate stream.json and device agent manifest files
for the NX Meta Stub Analytics Plugin (object_streamer).

Mirrors the exact BBoxAnimator ping-pong physics for both streams and
writes the bounding box positions for every frame so the plugin can
play them back as native NX Meta analytics overlays.

Usage:
    python3 gen_streams.py [--frames 3000] [--out-dir .]
"""

import argparse
import json
import os


# ---------------------------------------------------------------------------
# Physics — mirrors BBoxAnimator._step() exactly
# ---------------------------------------------------------------------------

class PingPong:
    BBOX_W = 120
    BBOX_H = 80

    def __init__(self, out_w, out_h, startx, starty, vx, vy):
        self.out_w = float(out_w)
        self.out_h = float(out_h)
        self.x  = max(0.0, min(float(startx), out_w  - self.BBOX_W))
        self.y  = max(0.0, min(float(starty), out_h - self.BBOX_H))
        self.vx = float(vx)
        self.vy = float(vy)

    def step(self):
        self.x += self.vx
        self.y += self.vy

        if self.x <= 0:
            self.x  = 0.0
            self.vx = abs(self.vx)
        elif self.x + self.BBOX_W >= self.out_w:
            self.x  = self.out_w - self.BBOX_W
            self.vx = -abs(self.vx)

        if self.y <= 0:
            self.y  = 0.0
            self.vy = abs(self.vy)
        elif self.y + self.BBOX_H >= self.out_h:
            self.y  = self.out_h - self.BBOX_H
            self.vy = -abs(self.vy)

    def normalized_bbox(self):
        return {
            "x":      round(self.x / self.out_w, 6),
            "y":      round(self.y / self.out_h, 6),
            "width":  round(self.BBOX_W / self.out_w, 6),
            "height": round(self.BBOX_H / self.out_h, 6),
        }


# ---------------------------------------------------------------------------
# Manifest — declares the object type the plugin will emit
# ---------------------------------------------------------------------------

DEVICE_AGENT_MANIFEST = {
    "typeLibrary": {
        "objectTypes": []
    },
    "supportedTypes": [
        {
            "objectTypeId": "nx.base.Vehicle",
            "attributes":   ["Color", "Brand"]
        }
    ]
}


# ---------------------------------------------------------------------------
# Stream generators
# ---------------------------------------------------------------------------

STREAMS = [
    {
        "key":      "stream1",
        "track_id": "$$1",
        "startx":   50,
        "starty":   50,
        "vx":       2.0,
        "vy":       1.5,
        "label":    "stream1",
    },
    {
        "key":      "stream2",
        "track_id": "$$2",
        "startx":   1180,
        "starty":   360,
        "vx":       -1.8,
        "vy":       2.2,
        "label":    "stream2",
    },
]


FRAME_DURATION_US = 40_000   # 25 fps
START_TIMESTAMP_US = 0       # JSON-relative; plugin computes the delta on first frame.


def generate_stream(cfg: dict, n_frames: int) -> list:
    """Return a list of per-frame object entries for the stub plugin."""
    pp = PingPong(1280, 720, cfg["startx"], cfg["starty"], cfg["vx"], cfg["vy"])
    entries = []
    for frame_no in range(n_frames):
        pp.step()
        entries.append({
            "trackId":     cfg["track_id"],
            "frameNumber": frame_no,
            "timestampUs": START_TIMESTAMP_US + frame_no * FRAME_DURATION_US,
            "typeId":      "nx.base.Vehicle",
            "boundingBox": pp.normalized_bbox(),
            "attributes":  {"Color": "Blue", "Brand": cfg["label"]},
        })
    return entries


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Generate stub plugin stream files")
    parser.add_argument("--frames",  type=int, default=100000,
                        help="Number of frames to pre-calculate (default 100000 = 66min @25fps)")
    parser.add_argument("--out-dir", default=None,
                        help="Output directory (default: POC_nxmeta folder)")
    args = parser.parse_args()

    base    = os.path.dirname(os.path.abspath(__file__))
    out_dir = args.out_dir or base
    os.makedirs(out_dir, exist_ok=True)

    # Write device agent manifest (shared by both streams)
    manifest_path = os.path.join(out_dir, "device_agent_manifest.json")
    with open(manifest_path, "w") as f:
        json.dump(DEVICE_AGENT_MANIFEST, f, indent=2)
    print(f"Written: {manifest_path}")

    # Write per-stream stream.json files
    for cfg in STREAMS:
        stream_path = os.path.join(out_dir, f"{cfg['key']}_stream.json")
        entries = generate_stream(cfg, args.frames)
        with open(stream_path, "w") as f:
            json.dump(entries, f, separators=(",", ":"))   # compact — no whitespace
        size_kb = os.path.getsize(stream_path) / 1024
        print(f"Written: {stream_path}  ({args.frames} frames, {size_kb:.0f} KB)")

    print(f"\nDone. {args.frames} frames @ 25fps = {args.frames/25:.0f}s of animation per stream.")
    print("\nNext steps:")
    print("  1. Run nx_setup.py to enable the stub plugin on both cameras")
    print("  2. In NX Meta Desktop → Camera settings → Plugins → Stub Analytics Plugin")
    print(f"     Set 'Stream File' to: {os.path.join(out_dir, 'STREAMNAME_stream.json')}")
    print(f"     Set 'Manifest File' to: {manifest_path}")


if __name__ == "__main__":
    main()
