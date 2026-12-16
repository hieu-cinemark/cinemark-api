"""Video -> các "track" khuôn mặt (cùng một người xuất hiện liên tục trong một đoạn thời gian).

Lấy mẫu khung hình, tái sử dụng phát hiện trong cảnh tĩnh và ghép mặt theo embedding.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from collections.abc import Iterator
from dataclasses import dataclass, replace
from math import ceil, isfinite

import cv2
import numpy as np

from app.core.logging import get_logger
from app.vision.faces.pipeline import MAX_SIDE, analyze_image
from app.vision.faces.quality import is_core
from app.vision.faces.types import Face, FaceThresholds

logger = get_logger(__name__)

# Chỉ cảnh báo "không có ffmpeg" một lần cho mỗi tiến trình.
_warned_no_ffmpeg = False

# Ảnh xám thu nhỏ để so khung gần trùng: chênh trung bình (thang 0-255) dưới ngưỡng thì bỏ khung.
DIFF_SIZE = (64, 36)
DIFF_THRESHOLD = 4.0

# Cosine tối thiểu giữa mặt mới và embedding trung bình của track để nối vào track đó.
TRACK_SIM = 0.5

# Quá khoảng này (ms) kể từ lần thấy cuối thì track đóng, mặt mới phải mở track mới.
MAX_GAP_MS = 3000


@dataclass
class VideoFaceTrack:
    """Một người trong một đoạn video. Đại diện = mặt quality cao nhất (bbox tỉ lệ 0-1 + thời điểm ms để cắt thumbnail)."""

    t_start_ms: int
    t_end_ms: int
    hits: int
    embedding: np.ndarray
    best_face: Face
    best_t_ms: int
    crop_jpeg: bytes


@dataclass
class _OpenTrack:
    """Track đang mở trong lúc quét (nội bộ)."""

    t_start_ms: int
    t_last_ms: int
    embedding_sum_all: np.ndarray
    embedding_sum_frontal: np.ndarray
    hits: int
    best_face: Face
    best_t_ms: int
    crop_jpeg: bytes
    # Track có ít nhất một mặt đủ chuẩn "core" theo ngưỡng video.
    has_core: bool = False
    # Track có ít nhất một mặt nhìn thẳng (không profile).
    has_frontal: bool = False

    def mean_embedding(self) -> np.ndarray:
        """Embedding trung bình, chuẩn hoá lại L2. Có mặt nhìn thẳng thì chỉ dùng các mặt đó, không thì dùng tất cả."""

        if self.has_frontal:
            total = self.embedding_sum_frontal
        else:
            total = self.embedding_sum_all

        norm = float(np.linalg.norm(total))

        if norm == 0.0:
            return total

        return (total / norm).astype(np.float32)


def _is_similar_frame(small_gray: np.ndarray, previous: np.ndarray | None) -> bool:
    """True nếu khung gần như giống khung đã giữ trước đó (cảnh tĩnh).

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """

    if previous is None:
        return False

    diff = float(np.mean(cv2.absdiff(small_gray, previous)))

    return diff < DIFF_THRESHOLD


def _to_track(open_track: _OpenTrack) -> VideoFaceTrack:
    """Đổi track đang mở thành kết quả cuối. Mặt đại diện mang cờ của cả track (core / profile)."""
    best_face = replace(
        open_track.best_face,
        is_core=open_track.has_core,
        profile=not open_track.has_frontal,
    )

    return VideoFaceTrack(
        t_start_ms=open_track.t_start_ms,
        t_end_ms=open_track.t_last_ms,
        hits=open_track.hits,
        embedding=open_track.mean_embedding(),
        best_face=best_face,
        best_t_ms=open_track.best_t_ms,
        crop_jpeg=open_track.crop_jpeg,
    )


def _crop_face(frame: np.ndarray, face: Face) -> bytes:
    """Cắt mặt đại diện từ đúng khung đã dò và mã hóa ảnh JPEG."""
    height, width = frame.shape[:2]
    left, top, box_width, box_height = face.bbox
    crop = frame[
        max(0, round(top * height)) : min(height, round((top + box_height) * height)),
        max(0, round(left * width)) : min(width, round((left + box_width) * width)),
    ]

    if not crop.size:
        raise ValueError("Face crop is empty")
    scale = 320 / max(crop.shape[:2])

    if scale < 1:
        crop = cv2.resize(crop, None, fx=scale, fy=scale, interpolation=cv2.INTER_AREA)
    ok, jpeg = cv2.imencode(".jpg", crop)

    if not ok:
        raise ValueError("Could not encode face crop")

    return jpeg.tobytes()


def _is_video_core(frame: np.ndarray, face: Face, th: FaceThresholds) -> bool:
    """Như is_core của ảnh nhưng dùng ngưỡng nét của video (khung video nhoè hơn ảnh).

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """
    height, width = frame.shape[:2]

    # Đo cỡ mặt trên ảnh đã thu về MAX_SIDE như pipeline ảnh, không phải khung 4K gốc
    # (không thì mặt trong video 4K được tính to gấp ~2,4 lần so với cùng mặt trong ảnh).
    scale = MAX_SIDE / max(height, width)

    if scale > 1:
        scale = 1.0

    size = min(face.bbox[2] * width, face.bbox[3] * height) * scale
    video_th = replace(th, min_blur=th.video_min_blur)

    return is_core(size, face.blur, face.profile, video_th)


def _add_face(
    open_tracks: list[_OpenTrack], frame: np.ndarray, face: Face, t_ms: int, th: FaceThresholds
) -> _OpenTrack:
    """Nối mặt vào track giống nhất (nếu đủ giống), không thì mở track mới."""
    face_is_core = _is_video_core(frame, face, th)
    face_is_frontal = not face.profile
    best_track: _OpenTrack | None = None
    best_sim = TRACK_SIM

    for track in open_tracks:
        if track.t_last_ms == t_ms:
            continue
        sim = float(np.dot(track.mean_embedding(), face.embedding))

        if sim >= best_sim:
            best_sim = sim
            best_track = track

    if best_track is None:
        best_track = _OpenTrack(
            t_start_ms=t_ms,
            t_last_ms=t_ms,
            embedding_sum_all=face.embedding.copy(),
            embedding_sum_frontal=face.embedding.copy() if face_is_frontal else np.zeros_like(face.embedding),
            hits=1,
            best_face=face,
            best_t_ms=t_ms,
            crop_jpeg=_crop_face(frame, face),
            has_core=face_is_core,
            has_frontal=face_is_frontal,
        )
        open_tracks.append(best_track)

        return best_track

    best_track.t_last_ms = t_ms
    best_track.embedding_sum_all = best_track.embedding_sum_all + face.embedding
    best_track.hits += 1

    if face_is_frontal:
        best_track.embedding_sum_frontal = best_track.embedding_sum_frontal + face.embedding
        best_track.has_frontal = True

    if face_is_core:
        best_track.has_core = True

    if face.quality > best_track.best_face.quality:
        best_track.best_face = face
        best_track.best_t_ms = t_ms
        best_track.crop_jpeg = _crop_face(frame, face)

    return best_track


def _output_size(width: int, height: int, rotation: int) -> tuple[int, int]:
    """Kích thước khung ra: xoay 90/270 thì đổi chỗ rộng/cao, cạnh dài thu về tối đa MAX_SIDE, làm tròn về số chẵn."""

    if abs(rotation) % 180 == 90:
        width, height = height, width

    long_side = max(width, height)
    scale = 1.0

    if long_side > MAX_SIDE:
        scale = MAX_SIDE / long_side

    out_width = max(2, 2 * round(width * scale / 2))
    out_height = max(2, 2 * round(height * scale / 2))

    return out_width, out_height


def _parse_rate(value: object) -> float | None:
    """Chuyển chuỗi frame rate '30000/1001' hoặc '25' sang float dương.

    Returns:
        Giá trị số xác định được hoặc `None` khi không tạo được kết quả.
    """

    if not isinstance(value, str) or not value:
        return None

    if "/" in value:
        num, _, den = value.partition("/")

        try:
            n, d = float(num), float(den)
        except ValueError:
            return None

        return n / d if d > 0 and n > 0 else None

    try:
        rate = float(value)
    except ValueError:
        return None

    return rate if rate > 0 else None


def _probe_video(path: str) -> tuple[int, int, int, int | None]:
    """Dùng ffprobe lấy (rộng, cao, rotation, duration_ms) của luồng video đầu tiên."""
    command = [
        "ffprobe",
        "-v",
        "error",
        "-select_streams",
        "v:0",
        "-show_entries",
        "stream=width,height,r_frame_rate,nb_frames,duration:stream_tags=rotate:stream_side_data=rotation:format=duration",
        "-of",
        "json",
        path,
    ]
    result = subprocess.run(command, capture_output=True, timeout=60, check=False)

    if result.returncode != 0:
        raise ValueError("Could not open video")

    try:
        payload = json.loads(result.stdout)
        streams = payload.get("streams") or []
        stream = streams[0]
        width = int(stream["width"])
        height = int(stream["height"])
    except ValueError, KeyError, IndexError, TypeError:
        raise ValueError("Could not open video")

    rotation = 0

    for side_data in stream.get("side_data_list") or []:
        if "rotation" in side_data:
            rotation = round(float(side_data["rotation"]))
            break
    else:
        raw_rotate = (stream.get("tags") or {}).get("rotate")

        if raw_rotate is not None:
            try:
                rotation = round(float(raw_rotate))
            except ValueError:
                rotation = 0

    duration_ms: int | None = None
    raw_duration = stream.get("duration") or (payload.get("format") or {}).get("duration")

    if raw_duration is not None:
        try:
            sec = float(raw_duration)
            if sec > 0 and isfinite(sec):
                duration_ms = ceil(sec * 1000)
        except ValueError:  # metadata duration không hợp lệ -> thử suy từ nb_frames / r_frame_rate
            pass

    if duration_ms is None and stream.get("nb_frames") is not None:
        rate = _parse_rate(stream.get("r_frame_rate"))

        try:
            frames = int(stream["nb_frames"])
        except ValueError, TypeError:
            frames = 0

        if rate and frames > 0:
            duration_ms = ceil(frames * 1000 / rate)

    return width, height, rotation, duration_ms


def _frames_ffmpeg(
    path: str,
    sample_every_ms: int,
    max_frames: int,
    probe: tuple[int, int, int] | None = None,
) -> Iterator[tuple[int, np.ndarray]]:
    """Giải mã bằng ffmpeg, xuất mỗi sample_every_ms một khung BGR đã thu nhỏ. Khung thứ i có t_ms = i * sample_every_ms."""

    if probe is None:
        width, height, rotation, _ = _probe_video(path)
    else:
        width, height, rotation = probe
    out_width, out_height = _output_size(width, height, rotation)
    frame_bytes = out_width * out_height * 3
    command = [
        "ffmpeg",
        "-nostdin",
        "-v",
        "error",
        "-i",
        path,
        "-an",
        "-sn",
        "-vf",
        f"fps=1000/{sample_every_ms},scale={out_width}:{out_height}",
        "-frames:v",
        str(max_frames),
        "-f",
        "rawvideo",
        "-pix_fmt",
        "bgr24",
        "pipe:1",
    ]
    process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    frames_done = 0

    try:
        while frames_done < max_frames:
            data = process.stdout.read(frame_bytes)

            if len(data) < frame_bytes:
                break

            frame = np.frombuffer(data, dtype=np.uint8).reshape(out_height, out_width, 3)
            yield frames_done * sample_every_ms, frame
            frames_done += 1
    finally:
        if process.poll() is None:
            process.kill()

        process.stdout.close()
        process.wait()

    # Không ra được khung nào (lỗi giải mã hoặc video rỗng) thì báo lỗi như nhánh OpenCV.
    if frames_done == 0:
        raise ValueError("Could not decode video")


def _frames_opencv(path: str, sample_every_ms: int, max_frames: int) -> Iterator[tuple[int, np.ndarray]]:
    """Dự phòng khi không có ffmpeg: seek từng mốc bằng OpenCV (chậm với video 4K HEVC)."""
    capture = cv2.VideoCapture(path)

    if not capture.isOpened():
        capture.release()
        raise ValueError("Could not open video")

    frames_done = 0
    t_ms = 0

    try:
        while frames_done < max_frames:
            if not capture.set(cv2.CAP_PROP_POS_MSEC, t_ms):
                raise ValueError("Could not seek video")

            ok, frame = capture.read()

            if not ok:
                if not frames_done:
                    raise ValueError("Could not decode video")
                break

            yield t_ms, frame
            frames_done += 1
            t_ms += sample_every_ms
    finally:
        capture.release()


def _sample_interval(path: str, sample_every_ms: int, max_frames: int) -> int:
    """Khoảng cách giữa hai mốc lấy mẫu: video dài thì giãn ra để trải đều trong ngân sách max_frames."""
    capture = cv2.VideoCapture(path)

    try:
        if not capture.isOpened():
            raise ValueError("Could not open video")

        fps = capture.get(cv2.CAP_PROP_FPS)
        frame_count = capture.get(cv2.CAP_PROP_FRAME_COUNT)
    finally:
        capture.release()

    interval = sample_every_ms

    if fps > 0 and frame_count > 0 and isfinite(fps) and isfinite(frame_count):
        duration_ms = ceil(frame_count * 1000 / fps)
        interval = max(sample_every_ms, ceil(duration_ms / max_frames))

    return interval


def _warn_no_ffmpeg() -> None:
    """Cảnh báo một lần: không có ffmpeg/ffprobe nên phải dùng seek OpenCV (chậm)."""
    global _warned_no_ffmpeg

    if _warned_no_ffmpeg:
        return

    _warned_no_ffmpeg = True
    logger.warning("face_video_no_ffmpeg")


def analyze_video(
    path: str,
    th: FaceThresholds | None = None,
    sample_every_ms: int = 1000,
    max_frames: int = 600,
    min_hits: int = 2,
) -> list[VideoFaceTrack]:
    """Video -> các track mặt. Hàm đồng bộ, tốn CPU: gọi qua asyncio.to_thread.

    Sau đó mỗi track được xử lý như một mặt ảnh (embedding trung bình đi qua assign giống ảnh),
    rồi lưu media_faces với t_start_ms / t_end_ms.
    """

    if min(sample_every_ms, max_frames, min_hits) <= 0:
        raise ValueError("Sampling options must be positive")
    th = th or FaceThresholds()

    if shutil.which("ffmpeg") and shutil.which("ffprobe"):
        width, height, rotation, duration_ms = _probe_video(path)
        interval = max(sample_every_ms, ceil(duration_ms / max_frames)) if duration_ms else sample_every_ms
        gap_limit = max(MAX_GAP_MS, 2 * interval)
        frames = _frames_ffmpeg(path, interval, max_frames, probe=(width, height, rotation))
    else:
        _warn_no_ffmpeg()
        interval = _sample_interval(path, sample_every_ms, max_frames)
        gap_limit = max(MAX_GAP_MS, 2 * interval)
        frames = _frames_opencv(path, interval, max_frames)

    open_tracks: list[_OpenTrack] = []
    finished: list[VideoFaceTrack] = []
    previous_gray: np.ndarray | None = None
    visible_tracks: list[_OpenTrack] = []

    try:
        for t_ms, frame in frames:
            current_ms = t_ms

            # Bỏ khung gần trùng khung đã giữ để cảnh tĩnh không quét lặp.
            gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
            small_gray = cv2.resize(gray, DIFF_SIZE, interpolation=cv2.INTER_AREA)

            # Khung tĩnh chỉ tiếp tục các mặt thật sự có trong khung được giữ gần nhất.
            if _is_similar_frame(small_gray, previous_gray):
                for track in visible_tracks:
                    track.t_last_ms = current_ms
                    track.hits += 1
                continue

            previous_gray = small_gray
            visible_tracks = []

            # Đóng các track đã quá max_gap kể từ lần thấy cuối.
            still_open: list[_OpenTrack] = []

            for track in open_tracks:
                if current_ms - track.t_last_ms > gap_limit:
                    if track.hits >= min_hits:
                        finished.append(_to_track(track))
                else:
                    still_open.append(track)

            open_tracks = still_open

            # Nhận mọi mặt đã qua ngưỡng phát hiện; cờ core/profile được tổng hợp theo track
            # (track nghiêng/mờ vẫn được giữ nhưng không tạo nhóm, chỉ gán vào nhóm có sẵn).
            for face in analyze_image(frame, th):
                visible_tracks.append(_add_face(open_tracks, frame, face, current_ms, th))
    finally:
        frames.close()

    for track in open_tracks:
        if track.hits >= min_hits:
            finished.append(_to_track(track))

    finished.sort(key=lambda item: item.t_start_ms)

    return finished
