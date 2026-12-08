"""Video -> các "track" khuôn mặt (cùng một người xuất hiện liên tục trong một đoạn thời gian).

Lấy mẫu khung hình, tái sử dụng phát hiện trong cảnh tĩnh và ghép mặt theo embedding.
"""

from __future__ import annotations

from dataclasses import dataclass
from math import ceil, isfinite

import cv2
import numpy as np

from app.vision.faces.pipeline import analyze_image
from app.vision.faces.types import Face, FaceThresholds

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
    embedding_sum: np.ndarray
    hits: int
    best_face: Face
    best_t_ms: int
    crop_jpeg: bytes

    def mean_embedding(self) -> np.ndarray:
        """Embedding trung bình, chuẩn hoá lại L2."""
        norm = float(np.linalg.norm(self.embedding_sum))

        if norm == 0.0:
            return self.embedding_sum

        return (self.embedding_sum / norm).astype(np.float32)


def _is_similar_frame(small_gray: np.ndarray, previous: np.ndarray | None) -> bool:
    """True nếu khung gần như giống khung đã giữ trước đó (cảnh tĩnh)."""
    if previous is None:
        return False

    diff = float(np.mean(cv2.absdiff(small_gray, previous)))

    return diff < DIFF_THRESHOLD


def _to_track(open_track: _OpenTrack) -> VideoFaceTrack:
    """Đổi track đang mở thành kết quả cuối."""
    return VideoFaceTrack(
        t_start_ms=open_track.t_start_ms,
        t_end_ms=open_track.t_last_ms,
        hits=open_track.hits,
        embedding=open_track.mean_embedding(),
        best_face=open_track.best_face,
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


def _add_face(open_tracks: list[_OpenTrack], frame: np.ndarray, face: Face, t_ms: int) -> _OpenTrack:
    """Nối mặt vào track giống nhất (nếu đủ giống), không thì mở track mới."""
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
            embedding_sum=face.embedding.copy(),
            hits=1,
            best_face=face,
            best_t_ms=t_ms,
            crop_jpeg=_crop_face(frame, face),
        )
        open_tracks.append(best_track)
        return best_track

    best_track.t_last_ms = t_ms
    best_track.embedding_sum = best_track.embedding_sum + face.embedding
    best_track.hits += 1

    if face.quality > best_track.best_face.quality:
        best_track.best_face = face
        best_track.best_t_ms = t_ms
        best_track.crop_jpeg = _crop_face(frame, face)

    return best_track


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
    capture = cv2.VideoCapture(path)

    if not capture.isOpened():
        capture.release()
        raise ValueError("Could not open video")

    open_tracks: list[_OpenTrack] = []
    finished: list[VideoFaceTrack] = []
    previous_gray: np.ndarray | None = None
    visible_tracks: list[_OpenTrack] = []
    frames_done = 0
    t_ms = 0

    try:
        fps = capture.get(cv2.CAP_PROP_FPS)
        frame_count = capture.get(cv2.CAP_PROP_FRAME_COUNT)
        interval = sample_every_ms
        if fps > 0 and frame_count > 0 and isfinite(fps) and isfinite(frame_count):
            # Phân bố mốc trên cả video dài trong ngân sách lấy mẫu.
            duration_ms = ceil(frame_count * 1000 / fps)
            interval = max(sample_every_ms, ceil(duration_ms / max_frames))
        gap_limit = max(MAX_GAP_MS, 2 * interval)
        while frames_done < max_frames:
            if not capture.set(cv2.CAP_PROP_POS_MSEC, t_ms):
                raise ValueError("Could not seek video")
            ok, frame = capture.read()

            if not ok:
                if not frames_done:
                    raise ValueError("Could not decode video")
                break

            current_ms = t_ms
            t_ms += interval
            frames_done += 1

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

            # Chỉ giữ mặt đủ chất lượng (mặt chính, nhìn rõ) để embedding trung bình sạch.
            for face in analyze_image(frame, th):
                if not face.is_core:
                    continue

                visible_tracks.append(_add_face(open_tracks, frame, face, current_ms))
    finally:
        capture.release()

    for track in open_tracks:
        if track.hits >= min_hits:
            finished.append(_to_track(track))

    finished.sort(key=lambda item: item.t_start_ms)

    return finished
