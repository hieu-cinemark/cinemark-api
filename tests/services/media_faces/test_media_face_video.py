"""Hồi quy quét video, lưu đoạn và giữ kết quả khi ghi batch thất bại."""

import asyncio
import shutil
import sqlite3
import subprocess
from pathlib import Path
from unittest.mock import AsyncMock

import cv2
import numpy as np
import pytest
from sqlalchemy.dialects import sqlite
from sqlalchemy.schema import CreateTable

from app.repositories.d1 import media_faces as repo
from app.services.media_faces import scan
from app.vision.faces import video
from app.vision.faces.types import MODEL_VERSION, MODEL_VIDEO_VERSION, Face


def _face(direction=0, quality=0.9):
    """Tạo mặt giả với một embedding chuẩn hóa."""
    embedding = np.zeros(512, dtype=np.float32)
    embedding[direction] = 1.0
    return Face((0.1, 0.1, 0.3, 0.3), 0.99, 150, 0, 0, quality, True, False, embedding)


def _video_face(direction=0, blur=150, profile=False, quality=0.9):
    """Mặt giả cỡ lớn (bbox 0.9 khung) để kiểm tra cờ core/profile của track video."""
    embedding = np.zeros(512, dtype=np.float32)
    embedding[direction] = 1.0
    return Face((0.0, 0.0, 0.9, 0.9), 0.99, blur, 50 if profile else 0, 0, quality, False, profile, embedding)


def _movie(path, levels):
    """Ghi một video cục bộ để kiểm tra bộ lấy mẫu OpenCV thật."""
    writer = cv2.VideoWriter(str(path), cv2.VideoWriter_fourcc(*"mp4v"), 1.0, (128, 128))
    if not writer.isOpened():
        pytest.skip("OpenCV video writer unavailable")
    try:
        for level in levels:
            writer.write(np.full((128, 128, 3), level, dtype=np.uint8))
    finally:
        writer.release()
    return str(path)


def test_static_video_keeps_track_and_cropped_frame(tmp_path, monkeypatch):
    """Cảnh tĩnh giữ một đoạn đủ dài với ảnh mặt từ đúng khung."""
    path = _movie(tmp_path / "static.mp4", [65] * 7)
    monkeypatch.setattr(video, "analyze_image", lambda *_args: [_face()])
    [track] = video.analyze_video(path)
    assert (track.t_start_ms, track.t_end_ms, track.hits) == (0, 6000, 7)
    crop = cv2.imdecode(np.frombuffer(track.crop_jpeg, np.uint8), cv2.IMREAD_COLOR)
    assert crop.shape[:2] == (38, 38)


def test_blurry_profile_track_is_kept_but_not_core(tmp_path, monkeypatch):
    """Track toàn mặt nghiêng + mờ (blur 30) vẫn được giữ, nhưng profile=True và is_core=False."""
    path = _movie(tmp_path / "profile.mp4", [65] * 4)
    monkeypatch.setattr(video, "analyze_image", lambda *_args: [_video_face(blur=30, profile=True)])
    [track] = video.analyze_video(path)
    assert track.best_face.profile is True
    assert track.best_face.is_core is False


def test_frontal_track_with_video_blur_is_core(tmp_path, monkeypatch):
    """Mặt nhìn thẳng, blur 25 (>= video_min_blur) thì track là core."""
    path = _movie(tmp_path / "frontal.mp4", [65] * 4)
    monkeypatch.setattr(video, "analyze_image", lambda *_args: [_video_face(blur=25)])
    [track] = video.analyze_video(path)
    assert track.best_face.profile is False
    assert track.best_face.is_core is True


def test_track_embedding_uses_frontal_faces_when_available(tmp_path, monkeypatch):
    """Có mặt nhìn thẳng thì embedding track chỉ gồm các mặt đó; mặt nghiêng bị bỏ khỏi trung bình."""
    path = _movie(tmp_path / "mixed.mp4", [30, 100, 200])
    embedding = np.zeros(512, dtype=np.float32)
    embedding[0], embedding[1] = 0.8, 0.6
    side = _video_face(direction=0, profile=True, quality=0.95)
    side.embedding = embedding
    detections = iter([[side], [_video_face(direction=0)], [_video_face(direction=0)]])
    monkeypatch.setattr(video, "analyze_image", lambda *_args: next(detections))
    [track] = video.analyze_video(path)
    assert track.best_face.profile is False
    assert float(track.embedding[0]) == pytest.approx(1.0)


def test_single_frame_cannot_make_two_hits(tmp_path, monkeypatch):
    """Hai phát hiện trên cùng một khung không đủ để tạo đoạn."""
    path = _movie(tmp_path / "single.mp4", [65])
    monkeypatch.setattr(video, "analyze_image", lambda *_args: [_face(), _face()])
    assert video.analyze_video(path) == []


def test_static_empty_scene_does_not_extend_previous_face(tmp_path, monkeypatch):
    """Cảnh trống lặp lại không kéo dài đoạn của người đã rời video."""
    path = _movie(tmp_path / "empty-scene.mp4", [30, 70, 140, 140, 140, 140, 140, 210, 250])
    detections = iter([[_face()], [_face()], [], [_face()], [_face()]])
    monkeypatch.setattr(video, "analyze_image", lambda *_args: next(detections))
    tracks = video.analyze_video(path)
    assert [(track.t_start_ms, track.t_end_ms) for track in tracks] == [(0, 1000), (7000, 8000)]


def test_long_video_samples_late_frames_within_frame_budget(tmp_path, monkeypatch):
    """Ngân sách lấy mẫu được trải đều để vẫn dò ở gần cuối video."""
    path = _movie(tmp_path / "long.mp4", [30, 30, 30, 100, 100, 100, 200, 200, 200])
    monkeypatch.setattr(video, "analyze_image", lambda *_args: [_face()])
    [track] = video.analyze_video(path, max_frames=3)
    assert (track.t_start_ms, track.t_end_ms, track.hits) == (0, 6000, 3)


def test_video_scan_uploads_cropped_jpeg_before_writing_segment(monkeypatch):
    """Uploader và D1 dùng cùng mã đoạn; tempfile được dọn sau khi lưu."""
    files = AsyncMock(return_value=[{"id": "video", "google_modified_at": "version"}])
    save_scan = AsyncMock(return_value=True)
    upload = AsyncMock()
    paths = []

    async def download(file_id, path):
        """Giả tải file cục bộ cho một lượt quét."""
        assert file_id == "video"
        paths.append(path)
        path.write_bytes(b"fixture")
        return True

    def analyze(path):
        """Trả một đoạn đã phân tích từ video mẫu."""
        assert Path(path).read_bytes() == b"fixture"
        face = _face()
        return [video.VideoFaceTrack(1000, 4000, 4, face.embedding, face, 2000, b"jpeg")]

    monkeypatch.setattr(repo, "pending_files", files)
    monkeypatch.setattr(repo, "save_scan", save_scan)
    monkeypatch.setattr(scan.google_drive, "download_file", download)
    monkeypatch.setattr(scan.lake, "put_object", upload)
    monkeypatch.setattr(scan, "analyze_video", analyze)

    assert asyncio.run(scan.scan_videos("project")) == {"files": 1, "faces": 1, "skipped": 0}
    files.assert_awaited_once_with("project", 2, kind="video")
    face_id = repo.scan_face_id("project", "video", "version", "video", 0)
    upload.assert_awaited_once_with(f"frame/face-crops/{face_id}.jpg", b"jpeg", "image/jpeg")
    [saved] = save_scan.await_args.args[3]
    assert (saved.t_start_ms, saved.t_end_ms) == (1000, 4000)
    assert save_scan.await_args.kwargs == {"kind": "video"}
    assert len(paths) == 1 and not paths[0].exists()


def test_save_scan_is_atomic_and_preserves_manual_cover(monkeypatch):
    """Lưu ảnh cũ không cần timestamp, video có mốc và lỗi giữa batch được rollback."""
    database = sqlite3.connect(":memory:")
    for table in (repo.media_faces, repo.media_face_scans, repo.media_face_rejects):
        database.execute(str(CreateTable(table).compile(dialect=sqlite.dialect())))

    async def batch(statements):
        """Thực thi batch như một giao dịch SQLite cô lập."""
        try:
            with database:
                for sql, params in statements:
                    database.execute(sql, params)
        except sqlite3.DatabaseError:
            return False
        return True

    monkeypatch.setattr(repo, "d1_app_batch", batch)
    assert asyncio.run(repo.save_scan("project", "image", "v1", [_face()]))
    database.execute("UPDATE media_faces SET person_id='manual-person', assign_source='manual' WHERE file_id='image'")
    database.commit()
    assert asyncio.run(repo.save_scan("project", "image", "v1", [_face()]))
    assert database.execute("SELECT t_start_ms, t_end_ms, person_id FROM media_faces").fetchall() == [
        (None, None, "manual-person")
    ]
    face = _face()
    face.t_start_ms, face.t_end_ms = 1000, 4000
    assert asyncio.run(repo.save_scan("project", "video", "v1", [face], kind="video"))
    assert database.execute("SELECT model FROM media_face_scans ORDER BY file_id").fetchall() == [
        (MODEL_VERSION,),
        (MODEL_VIDEO_VERSION,),
    ]
    assert database.execute("SELECT t_start_ms, t_end_ms FROM media_faces WHERE file_id='video'").fetchone() == (
        1000,
        4000,
    )

    database.execute(
        "CREATE TRIGGER fail_scan BEFORE UPDATE ON media_face_scans BEGIN SELECT RAISE(ABORT, 'fixture'); END"
    )
    assert not asyncio.run(repo.save_scan("project", "video", "v2", [], kind="video"))
    assert database.execute("SELECT t_start_ms, t_end_ms FROM media_faces WHERE file_id='video'").fetchone() == (
        1000,
        4000,
    )
    database.close()


def test_output_size_scales_long_side_and_swaps_rotation():
    """Cạnh dài thu về MAX_SIDE, rotation 90/270 đổi chỗ rộng/cao, ảnh nhỏ giữ nguyên."""
    assert video._output_size(2160, 3840, 0) == (900, 1600)
    assert video._output_size(3840, 2160, -90) == (900, 1600)
    assert video._output_size(640, 480, 0) == (640, 480)


@pytest.mark.skipif(shutil.which("ffmpeg") is None or shutil.which("ffprobe") is None, reason="ffmpeg not installed")
def test_frames_ffmpeg_samples_one_frame_per_interval(tmp_path):
    """Video 3 giây lấy mẫu 1000ms ra ~3 khung đúng kích thước, mốc thời gian cách đều."""
    path = str(tmp_path / "test.mp4")
    command = ["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "testsrc=duration=3:size=320x240:rate=25", path]
    subprocess.run(command, check=True)

    frames = list(video._frames_ffmpeg(path, 1000, 600))

    assert 2 <= len(frames) <= 4
    assert [t_ms for t_ms, _ in frames] == [index * 1000 for index in range(len(frames))]
    assert frames[0][1].shape == (240, 320, 3)
    assert frames[0][1].dtype == np.uint8


@pytest.mark.skipif(shutil.which("ffmpeg") is None or shutil.which("ffprobe") is None, reason="ffmpeg not installed")
def test_frames_ffmpeg_rejects_non_video(tmp_path):
    """File không phải video thì báo lỗi, không trả khung."""
    path = tmp_path / "bad.mp4"
    path.write_bytes(b"not a video")

    with pytest.raises(ValueError):
        list(video._frames_ffmpeg(str(path), 1000, 10))


def test_analyze_video_falls_back_to_opencv_without_ffmpeg(tmp_path, monkeypatch):
    """Không có ffmpeg thì vẫn quét được bằng OpenCV."""
    path = _movie(tmp_path / "fallback.mp4", [65] * 4)
    monkeypatch.setattr(video.shutil, "which", lambda _name: None)
    monkeypatch.setattr(video, "analyze_image", lambda *_args: [_face()])
    [track] = video.analyze_video(path)
    assert (track.t_start_ms, track.hits) == (0, 4)


def test_probe_video_reads_tags_rotate_and_duration(monkeypatch):
    """Đọc rotation từ tags.rotate khi thiếu side_data_list và tính duration_ms."""
    payload = b'{"streams":[{"width":1920,"height":1080,"tags":{"rotate":"-90"},"duration":"4.5"}]}'
    fake = subprocess.CompletedProcess(args=[], returncode=0, stdout=payload, stderr=b"")
    monkeypatch.setattr(video.subprocess, "run", lambda *_a, **_kw: fake)
    assert video._probe_video("clip.mp4") == (1920, 1080, -90, 4500)


def test_apply_assignments_batches_updates_via_d1_batch(monkeypatch):
    """Gom các gán cùng (person_id, source, score) và clear_suggest vào d1_app_batch."""
    batches: list[list[tuple[str, list]]] = []

    async def fake_batch(statements):
        batches.append(statements)
        return True

    monkeypatch.setattr(repo, "d1_app_batch", fake_batch)
    asyncio.run(
        repo.apply_assignments(
            [("f1", "p1", "auto", 0.9), ("f2", "p1", "auto", 0.9), ("f3", "p2", "suggest", 0.7)],
            ["f4", "f5"],
        )
    )
    assert len(batches) == 1
    assert len(batches[0]) == 3
