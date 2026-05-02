"""
Bounding box ping-pong animation engine.

Reads frames from a video file, draws an animated bouncing bounding box
on top, and exposes get_canvas() — compatible with enc_cpu.py's Cap_Gstremer.
"""

import threading
import time

import cv2
import numpy as np


class BBoxAnimator:
    """
    Wraps a video file and overlays a ping-pong bouncing bounding box.

    Motion model (per frame):
        x += vx,  y += vy

    Wall bounce:
        x <= 0  or  x + bbox_w >= W  →  vx = -vx
        y <= 0  or  y + bbox_h >= H  →  vy = -vy
    """

    BBOX_W = 120
    BBOX_H = 80

    def __init__(
        self,
        video_path: str,
        vx: float = 2.0,
        vy: float = 1.5,
        startx: float = 50.0,
        starty: float = 50.0,
        fps: int = 25,
        stream_id: int = 1,
        out_width: int = 1280,
        out_height: int = 720,
        start_frame: int = 0,
    ):
        self.video_path = video_path
        self.vx = vx
        self.vy = vy
        self.fps = fps
        self.stream_id = stream_id
        self.out_w = out_width
        self.out_h = out_height
        self.frame_index = 0

        self.x = max(0.0, min(float(startx), out_width  - self.BBOX_W))
        self.y = max(0.0, min(float(starty), out_height - self.BBOX_H))

        # Fast-forward physics to match the stub plugin's current frame position.
        # _step() is safe to call here before the background thread starts.
        for _ in range(start_frame):
            self._step()

        self._lock  = threading.Lock()
        self._frame = np.zeros((out_height, out_width, 3), dtype=np.uint8)

        thread = threading.Thread(target=self._run, daemon=True)
        thread.start()

    # ------------------------------------------------------------------
    # Public interface (same as Cap_Gstremer)
    # ------------------------------------------------------------------

    def isOpened(self) -> bool:
        return True

    def get_canvas(self) -> np.ndarray:
        with self._lock:
            return self._frame.copy()

    def get_bbox_state(self) -> tuple:
        """Return (x, y, frame_index) as a consistent snapshot."""
        with self._lock:
            return (self.x, self.y, self.frame_index)

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _run(self):
        cap = cv2.VideoCapture(self.video_path)
        interval = 1.0 / self.fps
        next_tick = time.monotonic()

        while True:
            ret, frame = cap.read()
            if not ret:
                # loop video
                cap.set(cv2.CAP_PROP_POS_FRAMES, 0)
                ret, frame = cap.read()
                if not ret:
                    next_tick += interval
                    time.sleep(max(0, next_tick - time.monotonic()))
                    continue

            if frame.shape[1] != self.out_w or frame.shape[0] != self.out_h:
                frame = cv2.resize(frame, (self.out_w, self.out_h))

            with self._lock:
                self._step()
                rendered = self._draw(frame)
                self._frame = rendered

            next_tick += interval
            sleep_for = next_tick - time.monotonic()
            if sleep_for > 0:
                time.sleep(sleep_for)

    def _step(self):
        self.x += self.vx
        self.y += self.vy
        self.frame_index += 1

        if self.x <= 0:
            self.x  = 0.0
            self.vx = abs(self.vx)
        elif self.x + self.BBOX_W >= self.out_w:
            self.x  = float(self.out_w - self.BBOX_W)
            self.vx = -abs(self.vx)

        if self.y <= 0:
            self.y  = 0.0
            self.vy = abs(self.vy)
        elif self.y + self.BBOX_H >= self.out_h:
            self.y  = float(self.out_h - self.BBOX_H)
            self.vy = -abs(self.vy)

    def get_preview_frame(self) -> np.ndarray:
        """
        Returns the current frame with the green metadata bbox drawn on top.
        For local cv2 display only — never goes into the RTSP stream.
        """
        with self._lock:
            out = self._frame.copy()
            x1, y1 = int(self.x), int(self.y)
            x2, y2 = x1 + self.BBOX_W, y1 + self.BBOX_H

        overlay = out.copy()
        cv2.rectangle(overlay, (x1, y1), (x2, y2), (0, 200, 0), -1)
        cv2.addWeighted(overlay, 0.15, out, 0.85, 0, out)

        cv2.rectangle(out, (x1, y1), (x2, y2), (0, 255, 0), 2)

        label = f"stream{self.stream_id} [metadata]"
        (tw, th), _ = cv2.getTextSize(label, cv2.FONT_HERSHEY_SIMPLEX, 0.5, 1)
        cv2.rectangle(out, (x1, y1 - th - 6), (x1 + tw + 4, y1), (0, 0, 0), -1)
        cv2.putText(out, label, (x1 + 2, y1 - 4),
                    cv2.FONT_HERSHEY_SIMPLEX, 0.5, (0, 255, 0), 1)
        return out

    def _draw(self, frame: np.ndarray) -> np.ndarray:
        # RTSP stream gets clean frames — no burned-in overlay
        return frame.copy()


# ---------------------------------------------------------------------------
# Standalone: write test clip or show live preview
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import argparse, os

    parser = argparse.ArgumentParser(description="BBoxAnimator test")
    parser.add_argument("--show",   action="store_true", help="live preview window")
    parser.add_argument("--output", default="/tmp/bbox_test.mp4")
    parser.add_argument("--frames", type=int, default=150)
    args = parser.parse_args()

    base = os.path.dirname(os.path.abspath(__file__))
    v1   = os.path.join(base, "1.mp4")
    v2   = os.path.join(base, "4.mp4")

    anim1 = BBoxAnimator(v1, vx=2.0,  vy=1.5,  startx=50,   starty=50,  stream_id=1)
    anim2 = BBoxAnimator(v2, vx=-1.8, vy=2.2,  startx=1180, starty=360, stream_id=2)

    # give threads a moment to read first frame
    time.sleep(0.3)

    if args.show:
        print("Metadata preview — green box = bbox sent as metadata (not in RTSP). Press 'q' to quit.")
        while True:
            f1 = anim1.get_preview_frame()
            f2 = anim2.get_preview_frame()
            preview = cv2.resize(np.hstack([f1, f2]), (1280, 360))
            cv2.imshow("metadata preview", preview)
            if cv2.waitKey(40) & 0xFF == ord("q"):
                break
        cv2.destroyAllWindows()
    else:
        fourcc = cv2.VideoWriter_fourcc(*"mp4v")
        out    = cv2.VideoWriter(args.output, fourcc, 25, (1280 * 2, 720))
        print(f"Writing {args.frames} frames → {args.output}")
        for _ in range(args.frames):
            out.write(np.hstack([anim1.get_preview_frame(), anim2.get_preview_frame()]))
            time.sleep(1 / 25)
        out.release()
        print("Done.")
