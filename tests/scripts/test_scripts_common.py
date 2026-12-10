"""Phần dùng chung của scripts/ (scripts/common) và runner Social Topic gộp: giữ nguyên SQL và tham số dòng lệnh như trước khi gộp."""

from scripts.common.labeling import chunked, json_update_sql, since_iso
from scripts.common.torch_runtime import train_steps
from scripts.jobs.social_topic_reports import build_parser


def test_json_update_sql_matches_the_old_aspect_statement() -> None:
    sql = json_update_sql(
        "comments", "aspects = j.a, aspects_source = 'model'", {"id": "id", "a": "a"}, "+comments.aspects IS NULL"
    )
    assert sql == (
        "UPDATE comments SET aspects = j.a, aspects_source = 'model' "
        "FROM (SELECT value ->> 'id' AS id, value ->> 'a' AS a FROM json_each(?1)) AS j "
        "WHERE comments.id = j.id AND +comments.aspects IS NULL"
    )


def test_json_update_sql_without_extra_condition_matches_the_old_stage_statement() -> None:
    sql = json_update_sql(
        "comments",
        "audience_stage = COALESCE(j.s, comments.audience_stage), stage_source = j.src",
        {"id": "id", "s": "s", "src": "src"},
    )
    assert sql == (
        "UPDATE comments SET audience_stage = COALESCE(j.s, comments.audience_stage), stage_source = j.src "
        "FROM (SELECT value ->> 'id' AS id, value ->> 's' AS s, value ->> 'src' AS src FROM json_each(?1)) AS j "
        "WHERE comments.id = j.id"
    )


def test_chunked_keeps_order_and_last_partial_chunk() -> None:
    assert list(chunked([1, 2, 3, 4, 5], 2)) == [[1, 2], [3, 4], [5]]
    assert list(chunked([], 3)) == []


def test_since_iso_is_none_without_days() -> None:
    assert since_iso(None) is None
    assert since_iso(0) is None
    assert since_iso(0.25) is not None


def test_train_steps_rounds_batches_up() -> None:
    assert train_steps(epochs=2, rows=65, batch_size=32) == 6


def test_systemd_arguments_still_parse_in_the_merged_runner() -> None:
    reports = build_parser("reports").parse_args(["--max-films", "3"])
    assert (reports.mode, reports.max_films) == ("reports", 3)

    clusters = build_parser("clusters").parse_args([])
    assert (clusters.mode, clusters.max_films, clusters.min_age_hours, clusters.k) == ("clusters", 3, 24, 30)

    top_topics = build_parser("top-topics").parse_args(["--movie-id", "m1", "--dry-run"])
    assert (top_topics.mode, top_topics.movie_id, top_topics.dry_run) == ("top-topics", "m1", True)
