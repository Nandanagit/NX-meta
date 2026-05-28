"""
This module will provide encoder functionality
"""

from queue import Empty, Full
import sys
import itertools
import numpy as np
import logging
import threading
import multiprocessing as mp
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
            if verbosity and isinstance(verbosity, int) and (verbosity in range(0,7)):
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


# if not Gst.debug_is_active():
#     Gst.debug_set_active(True)
#     level = Gst.debug_get_default_threshold()
#     Gst.debug_set_default_threshold(Gst.DebugLevel.INFO)
#     if level < Gst.DebugLevel.ERROR:
#         Gst.debug_set_default_threshold(Gst.DebugLevel.WARNING)
#     Gst.debug_add_log_function(on_debug, None)
#     Gst.debug_remove_log_function(Gst.debug_log_default)


# logging.basicConfig(
# level=logging.INFO,
# format='%(asctime)s:%(levelname)s:%(name)s:%(message)s',
# handlers=[RotatingFileHandler('GPU_enabled_frame_encode.log',maxBytes=1000000,backupCount=20)])

DEFAULT_BITRATE = 500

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
        self.INIT_TIME=time.time()
        self.SentFrames_N=0
        self.duration = 1.0 / fps * Gst.SECOND
        key_int_max = ' key-int-max={} '.format(fps)
        caps_str = 'caps=video/x-raw,format=BGR,width={},height={},framerate={}/1 '.format(self.width,
                                                                                           self.height,
                                                                                           fps)
        bitrate = 10000 if self.width >= 3840 else DEFAULT_BITRATE
        self.launch_string = 'appsrc name=source is-live=true block=true \
            format=GST_FORMAT_TIME ' + caps_str + \
                             ' ! queue' \
                             ' ! videoconvert' \
                             ' ! video/x-raw,format=I420' \
                             ' ! x264enc bitrate={} tune=zerolatency speed-preset=ultrafast ' \
                             ' ! rtph264pay config-interval=1 pt=96 name=pay0' \
                             ''.format(str(bitrate))
        # self.launch_string = 'appsrc name=source is-live=true block=true do-timestamp=true \
        #     format=GST_FORMAT_TIME ' + caps_str + \
        #                      ' ! queue' \
        #                      ' ! videoconvert' \
        #                      ' ! video/x-raw,format=I420' \
        #                      ' ! x264enc' \
        #                      ' ! rtph264pay config-interval=1 pt=96 name=pay0'



    def set_cap(self, cap):
        self.cap = cap

    def _push_loop(self):
        # This loop runs in a dedicated thread to avoid blocking the GLib main loop.
        # It pushes frames at the target FPS exactly.
        interval = 1.0 / self.fps
        next_tick = time.time()
        
        # Give the pipeline a moment to transition to PLAYING
        time.sleep(0.5)

        while True:
            try:
                frame = self.cap.get_canvas()
                if frame.shape[:2] != (self.height, self.width):
                    frame = cv2.resize(frame, (self.width, self.height))
                
                data = frame.tobytes()
                buf = Gst.Buffer.new_allocate(None, len(data), None)
                buf.fill(0, data)
                buf.duration = self.duration
                timestamp = self.number_frames * self.duration
                buf.pts = buf.dts = int(timestamp)
                buf.offset = timestamp
                self.number_frames += 1
                
                retval = self.appsrc.emit('push-buffer', buf)

                if retval != Gst.FlowReturn.OK:
                    if retval == Gst.FlowReturn.FLUSHING:
                        logging.info('Stream offline, stopping push thread')
                    else:
                        logging.info("[INFO]: appsrc push-buffer returned: {}".format(retval))
                    break

                next_tick += interval
                sleep_for = next_tick - time.time()
                if sleep_for > 0:
                    time.sleep(sleep_for)
                else:
                    # If we fell behind, reset the clock to avoid bursting frames
                    next_tick = time.time()
                    
            except Exception as e:
                logging.error("Error in push_loop: {}".format(e))
                break

    def do_create_element(self, url):
        if self.verbosity > 0:
            request_uri = url.get_request_uri()
            logging.info('[INFO]: stream request on {}'.format(request_uri))
        return Gst.parse_launch(self.launch_string)

    def do_configure(self, rtsp_media):
        self.rtsp_media = rtsp_media
        rtsp_media.set_reusable(True)
        self.number_frames = 0
        self.INIT_TIME = time.time()
        self.appsrc = rtsp_media.get_element().get_child_by_name('source')

        rtpbin = rtsp_media.get_element().get_child_by_name('manager')
        if rtpbin:
            rtpbin.set_property('ntp-time-source', 1)  # 1 = unix (system clock = UTC)

        # Start a dedicated thread for pushing frames to avoid blocking GLib main loop
        self.push_thread = threading.Thread(target=self._push_loop)
        self.push_thread.daemon = True
        self.push_thread.start()

    def get_rtsp_media(self):
        if self.rtsp_media:
            return self.rtsp_media


class RTSP_utility_server(GstRtspServer.RTSPServer):
    def __init__(self, fps_list=[], suffix='test', rtp_port=8554,
                 ip='12.0.0.0', caps=(None,), Sizes=[[1080, 1920]],
                 speed_preset='medium', verbosity=1, Indexes=[],
                 preferred_subnet=""):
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
        # self.attach(None)
        self.ip = self.get_ip(preferred_subnet)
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
                    logging.debug("media removed for path "+path)
        number_of_disconnects = session_pool.cleanup()
        if number_of_disconnects > 0:
            logging.info("number of disconnects:"+str(number_of_disconnects))


    def disconnect_all(self, a, b):
        return GstRtspServer.RTSPFilterResult.REMOVE
        
    def destroy_media_factories_by_path(self,path_to_remove="/video1"):
        session_pool = self.get_session_pool()
        logging.info("Number of sessions are :" +
                     str(session_pool.get_n_sessions()))
        sessions_list = session_pool.filter()
        for session in sessions_list:
            for path in self.get_paths():
                media_matched, _ = session.get_media(path)
                if media_matched and path==path_to_remove:
                    rtsp_media = media_matched.get_media()
                    rtsp_media.set_eos_shutdown(True)
                    rtsp_media.unprepare()
                    logging.debug("media removed for path "+path)
        number_of_disconnects = session_pool.cleanup()
        if number_of_disconnects > 0:
            logging.info("number of disconnects:"+str(number_of_disconnects))

    def client_connected(self, gst_server_obj, rtsp_client_obj):
        self.clients_list.append(rtsp_client_obj)
        if self.verbosity > 0:
            logging.info('[INFO]: Client has connected')


    def stop(self):
        self.loop.quit()


    def stop_all(self):
        self.destroy_media_factories()

    def stop_by_index(self,path):
        self.destroy_media_factories_by_path(path)

    def get_paths(self):
        return self.media_path_list

    def get_status(self):

        mount_points = self.get_mount_points()
        session_pool = self.get_session_pool()
        # logging.info("Number of sessions are :" +
        #              str(session_pool.get_n_sessions()))
        number_of_disconnects = session_pool.cleanup()
        if number_of_disconnects > 0:
            logging.info("number of disconnects:"+str(number_of_disconnects))          
        for path in self.get_paths():
            sessions_list = session_pool.filter()
            for session in sessions_list:
                session.set_timeout(1)
                media_matched, _ = session.get_media(path)
                if media_matched:
                    rtsp_media = media_matched.get_media()
                    status = rtsp_media.get_status() #<enum GST_RTSP_MEDIA_STATUS_PREPARED of type GstRtspServer.RTSPMediaStatus>
                    
                    if "GST_RTSP_MEDIA_STATUS_UNPREPARING" in str(status):
                        logging.critical(f'{path} - Improper Teardown !!')
                        print("Improper Teardown")



    def get_current_encoders_details(self):
        enc_details = dict()
        for i,cap in enumerate(self.caps):
            enc_details[i]={"path":self.media_path_list[i],"empty_screen_filler":cap,"factory":self.factory[i]}
        return enc_details

    
    def shutdown(self):
        self.loop.quit()
        logging.info("Encoder main loop ended")

    @staticmethod
    def get_ip(preferred_subnet: str = "") -> str:
        """Return the local IP on the same /24 subnet as preferred_subnet, else the first IP."""
        try:
            ips = [s for s in
                   subprocess.check_output("hostname -I", shell=True).decode().split()
                   if s and not s.startswith("172.")]
            if preferred_subnet:
                prefix = ".".join(preferred_subnet.split(".")[:3]) + "."
                match = next((ip for ip in ips if ip.startswith(prefix)), None)
                if match:
                    return match
            return ips[0] if ips else "127.0.0.1"
        except Exception:
            return "127.0.0.1"


class encoders():
    """
    This is the containter for multiple encoders
    """
    _default_resolutions = (60, 90)
    _default_fps = 30

    def __init__(self,empty_screen_fillers=[],head=[],resolutions=[],suffix="video",fps_list=[],rtp_port=8554,Indexes=[]) -> None:
        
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
                                           verbosity=1, rtp_port=self.rtp_port,Indexes=Indexes)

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



import numpy as np


class Cap_Gstremer:
    def __init__(self, vid='4.mp4'):
        self.k=0
        self.vid=vid
        image=np.zeros((300,300,3)).astype('uint8')
        self.Last=image.copy()
        A = threading.Thread(target=self.image_create)
        A.daemon = True
        A.start()
        self.cap = None


    def image_create(self):
        self.cap = cv2.VideoCapture(self.vid)
        while True:
            ret, image=self.cap.read()
            if ret:
                cv2.putText(image, str(self.k), (100, 100), cv2.FONT_HERSHEY_SIMPLEX, 5, (255, 0, 0), 5)
                self.k=self.k+1
                self.Last=image.copy()
            else:
                self.cap.release()
                self.cap = cv2.VideoCapture(self.vid)
            time.sleep(1/30)


    def isOpened(self):
        return True

    def get_canvas(self):
        A=self.Last
        return A

if __name__ == '__main__':
    import json
    import os
    from bbox_gen import BBoxAnimator

    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')

    base = os.path.dirname(os.path.abspath(__file__))
    sync_path = os.path.join(base, 'sync_state.json')

    # Prefer the IP on the same subnet as the NX Meta server so the logged
    # RTSP URL is the one NX Meta actually uses to connect.
    _nx_host = ""
    try:
        with open(os.path.join(base, 'config.json')) as _f:
            _nx_host = json.load(_f).get("nx_meta", {}).get("host", "")
    except Exception:
        pass

    # The stub plugin only advances its frame counter when RTSP frames arrive.
    # When enc_cpu.py is down, the plugin is paused at the last frame it received.
    # On restart, resume both animators from that saved position so the physics
    # stays in sync with the plugin without needing to reset the device agents
    # (which would clear the manually-configured stream file paths).
    start_frame1 = start_frame2 = 0
    if os.path.exists(sync_path):
        try:
            with open(sync_path) as f:
                state = json.load(f)
            start_frame1 = int(state.get('stream1_frame', 0))
            start_frame2 = int(state.get('stream2_frame', 0))
            logging.info(
                'Resuming from saved state: stream1 frame=%d  stream2 frame=%d',
                start_frame1, start_frame2,
            )
        except Exception as exc:
            logging.warning('Could not read sync_state.json (%s) — starting from frame 0', exc)

    anim1 = BBoxAnimator(
        os.path.join(base, '1.mp4'),
        vx=2.0, vy=1.5, startx=50, starty=50,
        fps=25, stream_id=1, out_width=1280, out_height=720,
        start_frame=start_frame1,
    )
    anim2 = BBoxAnimator(
        os.path.join(base, '4.mp4'),
        vx=-1.8, vy=2.2, startx=1180, starty=360,
        fps=25, stream_id=2, out_width=1280, out_height=720,
        start_frame=start_frame2,
    )

    rtsp_server = RTSP_utility_server(
        fps_list=[25, 25],
        Sizes=[[180, 320], [180, 320]],
        caps=[anim1, anim2],
        suffix='stream',
        verbosity=1,
        rtp_port=8555,
        Indexes=[1, 2],
        preferred_subnet=_nx_host,
    )

    logging.info(
        'RTSP streams live on  rtsp://%s:8555/stream1  and  rtsp://%s:8555/stream2',
        rtsp_server.ip, rtsp_server.ip,
    )
    try:
        while True:
            time.sleep(10)
    except KeyboardInterrupt:
        pass
    finally:
        # Save frame positions so the next run resumes in sync with the stub plugin.
        try:
            with open(sync_path, 'w') as f:
                json.dump({
                    'stream1_frame': anim1.get_bbox_state()[2],
                    'stream2_frame': anim2.get_bbox_state()[2],
                }, f)
            logging.info(
                'Saved sync state: stream1=%d  stream2=%d',
                anim1.frame_index, anim2.frame_index,
            )
        except Exception as exc:
            logging.warning('Could not save sync_state.json: %s', exc)
        logging.info('Shutting down...')
        rtsp_server.shutdown()
