# rtsp_videotestsrc.py
#
# Replica of rtsp.py, but the frame source is a GStreamer test pattern instead
# of face.mp4. Equivalent to:
#     gst-launch-1.0 videotestsrc pattern=18 ! videoconvert ! autovideosink
# Frames are pulled through OpenCV's GStreamer backend, encoded to H.264 and
# served over RTSP so the stream can be added to NX VMS.
#
# Default endpoint: rtsp://<host>:8555/video1

"""
This module will provide encoder functionality
"""

import sys
import numpy as np
import logging
import threading
import gi
from logging.handlers import RotatingFileHandler

gi.require_version('Gst', '1.0')
gi.require_version('GstRtspServer', '1.0')

from gi.repository import Gst, GstRtspServer, GObject, GLib
import cv2
import subprocess
import time


GObject.threads_init()
Gst.init(None)


def on_debug(category, level, dfile, dfctn, dline, source, message, user_data):
    if source:
        print('Debug {} {}'.format(
            Gst.DebugLevel.get_name(level), message.get()))
    else:
        print('Debug {}: {}'.format(
            Gst.DebugLevel.get_name(level), message.get()))


def set_gst_logger(enable=False, verbosity=None):
    result = True
    try:
        if enable:
            Gst.debug_set_active(True)
            if verbosity and isinstance(verbosity, int) and (verbosity in range(0, 7)):
                Gst.debug_set_default_threshold(verbosity)
            else:
                result = False
                logging.error("GST verbosity allowed to be in 0-6")

            Gst.debug_add_log_function(on_debug, None)
            Gst.debug_remove_log_function(Gst.debug_log_default)
        else:
            Gst.debug_set_active(False)

    except Exception as e:
        result = False

    return result


DEFAULT_BITRATE = 1200


class SensorFactory(GstRtspServer.RTSPMediaFactory):
    def __init__(self, fps, img_shape, cols, verbosity=1, cap=None, speed_preset='medium', properties={}):
        super(SensorFactory, self).__init__(**properties)
        logging.info("sensory factory")
        self.rtsp_media = None
        self.height = int(img_shape[0])
        self.width = int(img_shape[1] * cols)
        self.number_frames = 0
        self.stream_timestamp = 0.0
        self.timestamp = time.time()
        self.dt = 0.0
        self.streamed_frames = 0
        self.verbosity = verbosity
        self.fps = int(fps)
        self.cap = cap
        self.appsrc = None
        # duration of a frame in nanoseconds nvh264enc x264enc
        self.INIT_TIME = time.time()
        self.SentFrames_N = 0
        self.duration = 1.0 / fps * Gst.SECOND
        bitrate = 10000 if self.width >= 3840 else DEFAULT_BITRATE
        # Direct videotestsrc → x264enc → rtph264pay. GStreamer generates and
        # paces the frames itself, so there is no appsrc back-pressure and the
        # stream runs continuously for any number of clients (the old appsrc +
        # on_need_data path stalled after a few seconds under NX + ffmpeg).
        self.launch_string = (
            'videotestsrc pattern={pat} is-live=true '
            ' ! video/x-raw,width={w},height={h},framerate={fps}/1'
            ' ! videoconvert'
            ' ! video/x-raw,format=I420'
            ' ! x264enc bitrate={br} speed-preset=ultrafast tune=zerolatency'
            ' key-int-max={fps}'
            ' ! rtph264pay config-interval=1 pt=96 name=pay0'
        ).format(pat=VIDEOTESTSRC_PATTERN, w=self.width, h=self.height,
                 fps=self.fps, br=bitrate)

    def set_cap(self, cap):
        self.cap = cap

    def on_need_data(self, src, length):
        # this method executes when client requests data
        Needed_Frames_tobesent = int(self.fps * (time.time() - self.INIT_TIME))
        while self.SentFrames_N >= Needed_Frames_tobesent:
            time.sleep(0.003)
            Needed_Frames_tobesent = int(self.fps * (time.time() - self.INIT_TIME))

        self.SentFrames_N = self.SentFrames_N + 1
        frame = self.cap.get_canvas()
        if frame.shape[:2] != (self.height, self.width):
            frame = cv2.resize(frame, (self.width, self.height))
        data = frame.tostring()
        buf = Gst.Buffer.new_allocate(None, len(data), None)
        buf.fill(0, data)
        buf.duration = self.duration
        timestamp = self.number_frames * self.duration
        buf.pts = buf.dts = int(timestamp)
        buf.offset = timestamp
        self.number_frames += 1
        retval = self.appsrc.emit('push-buffer', buf)

        if retval != Gst.FlowReturn.OK:
            logging.info("[INFO]: retval not OK: {}".format(retval))
        if retval == Gst.FlowReturn.FLUSHING:
            logging.info('Offline')

    def do_create_element(self, url):
        if self.verbosity > 0:
            request_uri = url.get_request_uri()
            logging.info('[INFO]: stream request on {}'.format(request_uri))
        return Gst.parse_launch(self.launch_string)

    def do_configure(self, rtsp_media):
        self.rtsp_media = rtsp_media
        rtsp_media.set_reusable(True)
        self.number_frames = 0
        # Only present if the pipeline uses appsrc (the legacy frame-injection
        # path). The direct videotestsrc pipeline has no 'source' element.
        self.appsrc = rtsp_media.get_element().get_child_by_name('source')
        if self.appsrc is not None:
            # executes when client requests data
            self.appsrc.connect('need-data', self.on_need_data)

    def get_rtsp_media(self):
        if self.rtsp_media:
            return self.rtsp_media


class RTSP_utility_server(GstRtspServer.RTSPServer):
    def __init__(self, fps_list=[], suffix='test', rtp_port=8554,
                 ip='12.0.0.0', caps=(None,), Sizes=[[1080, 1920]],
                 speed_preset='medium', verbosity=1, Indexes=[]):
        GObject.threads_init()
        Gst.init(None)
        super(RTSP_utility_server, self).__init__(**{})
        self.verbosity = verbosity
        self.rtp_port = "{}".format(rtp_port)
        if int(self.rtp_port) < 1024 and self.verbosity > 0:
            logging.info(
                '[INFO]: Note, admin privileges are required because port number < 1024.')
        self.set_service(self.rtp_port)
        self.speed_preset = speed_preset
        self.caps = caps
        self.factory = [None] * len(self.caps)
        self.suffix = suffix
        self.fps_list = fps_list
        self.Sizes = Sizes
        self.Indexes = Indexes
        self.ip = self.get_ip()
        self.media_path_list = [None] * len(self.caps)
        self.clients_list = []

        if len(self.suffix):
            self.full_suffix = '/' + self.suffix.lstrip('/')
        else:
            self.full_suffix = ''

        self.connect("client-connected", self.client_connected)
        logging.warning(
            '[INFO]: streaming on:\n\trtsp://{}:{}/{}#'.format(self.ip, self.rtp_port, self.suffix))

        self.loop = GObject.MainLoop()
        self.context_id = self.attach(None)

        self.status_thread = threading.Thread(target=self.loop.run)
        self.status_thread.daemon = True
        self.status_thread.start()
        self.create_media_factories()

    def create_media_factories(self):
        mount_points = self.get_mount_points()
        media_path_list = []
        for i, cap in enumerate(self.caps):
            img_shape = self.Sizes[i]
            fps = self.fps_list[i]
            if len(self.Indexes) == 0:
                N_Index = str(i + 1)
            else:
                N_Index = str(self.Indexes[i])
            factory = SensorFactory(fps=fps, img_shape=img_shape, speed_preset=self.speed_preset,
                                    cols=1, verbosity=self.verbosity, cap=cap)
            factory.set_shared(True)
            # Keep the media running across client churn: with stop_on_disconnect
            # True, any client dropping (ffprobe test, NX reconnect) tore down the
            # shared pipeline for everyone, stalling the stream.
            factory.set_stop_on_disconnect(False)

            logging.info('inside media_factories Stream on ' +
                         self.full_suffix + N_Index)
            logging.info('inside media_factories Stream on ' +
                         self.full_suffix + N_Index)

            mount_points.add_factory(self.full_suffix + N_Index, factory)
            self.factory[i] = factory
            media_path_list.append(self.full_suffix + N_Index)
            self.media_path_list = media_path_list

    def destroy_media_factories(self):
        session_pool = self.get_session_pool()
        logging.info("Number of sessions are :" +
                     str(session_pool.get_n_sessions()))
        sessions_list = session_pool.filter()
        for session in sessions_list:
            for path in self.get_paths():
                media_matched, _ = session.get_media(path)
                if media_matched:
                    rtsp_media = media_matched.get_media()
                    rtsp_media.set_eos_shutdown(True)
                    rtsp_media.unprepare()
                    logging.debug("media removed for path " + path)
        number_of_disconnects = session_pool.cleanup()
        if number_of_disconnects > 0:
            logging.info("number of disconnects:" + str(number_of_disconnects))

    def disconnect_all(self, a, b):
        return GstRtspServer.RTSPFilterResult.REMOVE

    def destroy_media_factories_by_path(self, path_to_remove="/video1"):
        session_pool = self.get_session_pool()
        logging.info("Number of sessions are :" +
                     str(session_pool.get_n_sessions()))
        sessions_list = session_pool.filter()
        for session in sessions_list:
            for path in self.get_paths():
                media_matched, _ = session.get_media(path)
                if media_matched and path == path_to_remove:
                    rtsp_media = media_matched.get_media()
                    rtsp_media.set_eos_shutdown(True)
                    rtsp_media.unprepare()
                    logging.debug("media removed for path " + path)
        number_of_disconnects = session_pool.cleanup()
        if number_of_disconnects > 0:
            logging.info("number of disconnects:" + str(number_of_disconnects))

    def client_connected(self, gst_server_obj, rtsp_client_obj):
        self.clients_list.append(rtsp_client_obj)
        if self.verbosity > 0:
            logging.info('[INFO]: Client has connected')

    def stop(self):
        self.loop.quit()

    def stop_all(self):
        self.destroy_media_factories()

    def stop_by_index(self, path):
        self.destroy_media_factories_by_path(path)

    def get_paths(self):
        return self.media_path_list

    def get_status(self):
        mount_points = self.get_mount_points()
        session_pool = self.get_session_pool()
        number_of_disconnects = session_pool.cleanup()
        if number_of_disconnects > 0:
            logging.info("number of disconnects:" + str(number_of_disconnects))
        for path in self.get_paths():
            sessions_list = session_pool.filter()
            for session in sessions_list:
                session.set_timeout(1)
                media_matched, _ = session.get_media(path)
                if media_matched:
                    rtsp_media = media_matched.get_media()
                    status = rtsp_media.get_status()

                    if "GST_RTSP_MEDIA_STATUS_UNPREPARING" in str(status):
                        logging.critical(f'{path} - Improper Teardown !!')
                        print("Improper Teardown")

    def get_current_encoders_details(self):
        enc_details = dict()
        for i, cap in enumerate(self.caps):
            enc_details[i] = {"path": self.media_path_list[i], "empty_screen_filler": cap, "factory": self.factory[i]}
        return enc_details

    def shutdown(self):
        self.loop.quit()
        logging.info("Encoder main loop ended")

    @staticmethod
    def get_ip():
        return subprocess.check_output("hostname -I", shell=True).decode('utf-8').split(' ')[0]


class encoders():
    """
    This is the containter for multiple encoders
    """
    _default_resolutions = (60, 90)
    _default_fps = 30

    def __init__(self, empty_screen_fillers=[], head=[], resolutions=[], suffix="video", fps_list=[], rtp_port=8554, Indexes=[]) -> None:

        self.encoder_list = []
        self.caps = []
        self.Sizes = []
        self.fps_list = []

        if len(Indexes) != len(empty_screen_fillers):
            logging.error(f'Number of Indexes and Cap objects does not match, Please fix it')
            sys.exit(1)
        for i, capobj in enumerate(empty_screen_fillers):
            self.caps.append(capobj)

            if i < len(resolutions):
                self.Sizes.append(resolutions[i])
            else:
                logging.warning(f'Number of resolutions and Cap objects does not match, default values will be applied for missing resoltions accordingly')
                self.Sizes.append(encoders._default_resolutions)

            if i < len(fps_list):
                self.fps_list.append(fps_list[i])
            else:
                logging.warning(f'Number of fps and Cap objects does not match, default values will be applied for missing fps accordingly')
                self.fps_list.append(encoders._default_fps)

        self.rtp_port = rtp_port
        self.enc_obj = RTSP_utility_server(fps_list=self.fps_list, Sizes=self.Sizes, caps=empty_screen_fillers, suffix=suffix,
                                           verbosity=1, rtp_port=self.rtp_port, Indexes=Indexes)

    def get_encoders(self):
        return self.enc_obj.get_current_encoders_details()

    def stop_all(self):
        logging.warning('Request to stop all encoders initated..')
        self.enc_obj.stop_all()
        logging.info('All encoders stopped.')

    def get_status(self):
        self.enc_obj.get_status()

    def shutdown(self):
        logging.warning('Requested to shutdown the Encoder')
        self.enc_obj.stop_all()
        logging.info('Stoppped all the encoder resources')
        self.enc_obj.shutdown()
        logging.info('Encoder has stopped.')


# ---------------------------------------------------------------------------
# Frame source: GStreamer test pattern (replaces the face.mp4 cv2 source).
# Equivalent to: gst-launch-1.0 videotestsrc pattern=18 ! videoconvert ! autovideosink
# pattern 18 = moving ball (good for confirming the feed is live); 3 = solid white.
# ---------------------------------------------------------------------------
VIDEOTESTSRC_PATTERN = 18
SRC_W, SRC_H, SRC_FPS = 640, 360, 30

GST_SRC_PIPELINE = (
    "videotestsrc pattern={pat} is-live=true ! "
    "video/x-raw,width={w},height={h},framerate={fps}/1 ! "
    "videoconvert ! video/x-raw,format=BGR ! "
    "appsink drop=true max-buffers=2 sync=false"
).format(pat=VIDEOTESTSRC_PATTERN, w=SRC_W, h=SRC_H, fps=SRC_FPS)


class Cap_Gstremer:
    def __init__(self):
        self.k = 0
        image = np.zeros((SRC_H, SRC_W, 3)).astype('uint8')
        self.Last = image.copy()
        A = threading.Thread(target=self.image_create)
        A.daemon = True
        A.start()
        self.cap = None

    def image_create(self):
        self.cap = cv2.VideoCapture(GST_SRC_PIPELINE, cv2.CAP_GSTREAMER)
        if not self.cap.isOpened():
            logging.error("Could not open videotestsrc GStreamer pipeline")
        while True:
            ret, image = self.cap.read()
            if ret:
                cv2.putText(image, str(self.k), (50, 50), cv2.FONT_HERSHEY_SIMPLEX, 1, (255, 0, 0), 2)
                self.k = self.k + 1
                self.Last = image.copy()
            else:
                logging.warning("videotestsrc read failed, reopening pipeline")
                self.cap.release()
                self.cap = cv2.VideoCapture(GST_SRC_PIPELINE, cv2.CAP_GSTREAMER)
            time.sleep(1 / SRC_FPS)

    def isOpened(self):
        return True

    def get_canvas(self):
        A = self.Last
        return A


if __name__ == '__main__':
    Cam1 = Cap_Gstremer()

    # Single stream on port 8555, mount path /video1 -> rtsp://<host>:8555/video1
    rtsp_server = RTSP_utility_server(fps_list=[SRC_FPS], Sizes=[[SRC_H, SRC_W]],
                                      caps=[Cam1], suffix='video', verbosity=1,
                                      rtp_port=8555, ip='127.0.0.1')

    while True:
        print("sleeping 40 secs")
        time.sleep(40)
