import unittest

import numpy as np

from luxai.magpie.frames import ImageFrameJpeg
from luxai.magpie.transport.webrtc.webrtc_stream_writer import WebRtcStreamWriter


class TestWebRtcVideoConversion(unittest.TestCase):
    def test_bgr_jpeg_is_not_swapped_after_rgb_decode(self):
        """JPEG metadata describes source pixels, not decoder output order."""
        source_bgr = np.zeros((32, 32, 3), dtype=np.uint8)
        source_bgr[:, :] = (10, 20, 230)
        frame = ImageFrameJpeg.from_np_image(
            source_bgr,
            quality=100,
            pixel_format="BGR",
        )

        av_frame = WebRtcStreamWriter._image_frame_to_av(frame)
        converted_bgr = av_frame.to_ndarray(format="bgr24")
        mean_bgr = converted_bgr.mean(axis=(0, 1))

        self.assertGreater(mean_bgr[2], 200)
        self.assertLess(mean_bgr[0], 30)


if __name__ == "__main__":
    unittest.main()
