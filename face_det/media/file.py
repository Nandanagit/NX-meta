import gi
gi.require_version('Gst', '1.0')
from gi.repository import Gst, GLib

# Initialize GStreamer
Gst.init(None)

# Create pipeline with pattern=18 and videoconvert
pipeline_str = "videotestsrc pattern=18 ! videoconvert ! x264enc ! rtspclientsink location=rtsp://127.0.0.1:554/video protocols=tcp"
pipeline = Gst.parse_launch(pipeline_str)

# Start playing
pipeline.set_state(Gst.State.PLAYING)

# Run main loop
loop = GLib.MainLoop()
try:
    loop.run()
except KeyboardInterrupt:
    print("Stopping...")
finally:
    pipeline.set_state(Gst.State.NULL)