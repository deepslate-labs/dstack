from datetime import datetime, timezone
from pathlib import Path
from textwrap import dedent

import pytest
from freezegun import freeze_time

from dstack._internal.proxy.gateway.schemas.stats import Stat
from dstack._internal.proxy.gateway.services.stats import StatsCollector, extract_path


@pytest.mark.asyncio
@freeze_time(datetime(2024, 12, 6, 12, 10, tzinfo=timezone.utc))
@pytest.mark.parametrize(
    ("access_log", "expected_result"),
    [
        pytest.param(
            dedent(
                """
                2024-12-06T12:08:00+00:00 srv-0.gtw.test 200 0.100 1
                2024-12-06T12:08:00+00:00 srv-1.gtw.test 200 1.100 1
                2024-12-06T12:09:15+00:00 srv-0.gtw.test 200 0.200 1
                2024-12-06T12:09:15+00:00 srv-1.gtw.test 200 1.200 1
                2024-12-06T12:09:45+00:00 srv-0.gtw.test 200 0.300 1
                """
            ),
            {
                "srv-0.gtw.test": {
                    30: Stat(requests=1, request_time=0.3),
                    60: Stat(requests=2, request_time=0.25),
                    300: Stat(requests=3, request_time=0.2),
                },
                "srv-1.gtw.test": {
                    30: Stat(requests=0, request_time=0.0),
                    60: Stat(requests=1, request_time=1.2),
                    300: Stat(requests=2, request_time=1.15),
                },
            },
            id="multiple-services",
        ),
        pytest.param(
            dedent(
                """
                2024-12-06T12:08:00+00:00 srv.gtw.test 200 0.100 1
                2024-12-06T12:08:00+00:00 srv.gtw.test 200 0.200 1
                2024-12-06T12:08:00+00:00 srv.gtw.test 200 0.300 1
                2024-12-06T12:08:01+00:00 srv.gtw.test 200 0.400 1
                2024-12-06T12:08:01+00:00 srv.gtw.test 200 0.500 1
                """
            ),
            {
                "srv.gtw.test": {
                    30: Stat(requests=0, request_time=0.0),
                    60: Stat(requests=0, request_time=0.0),
                    300: Stat(requests=5, request_time=0.3),
                },
            },
            id="multiple-entries-per-second",
        ),
        pytest.param(
            dedent(
                """
                2024-12-06T12:04:50+00:00 srv.gtw.test 200 0.400 1
                2024-12-06T12:08:00+00:00 srv.gtw.test 200 0.300 1
                2024-12-06T12:09:15+00:00 srv.gtw.test 200 0.200 1
                2024-12-06T12:09:45+00:00 srv.gtw.test 200 0.100 1
                """
            ),
            {
                "srv.gtw.test": {
                    30: Stat(requests=1, request_time=0.1),
                    60: Stat(requests=2, request_time=0.15),
                    300: Stat(requests=3, request_time=0.2),
                },
            },
            id="ignores-out-of-window",
        ),
        pytest.param(
            dedent(
                """
                2024-12-06T12:08:01+00:00 srv.gtw.test 200 0.100 1
                2024-12-06T12:08:02+00:00 srv.gtw.test 200 0.200 0
                2024-12-06T12:08:03+00:00 srv.gtw.test 200 0.300 1
                """
            ),
            {
                "srv.gtw.test": {
                    30: Stat(requests=0, request_time=0.0),
                    60: Stat(requests=0, request_time=0.0),
                    300: Stat(requests=2, request_time=0.2),
                },
            },
            id="ignores-replica-not-hit",
        ),
        pytest.param(
            dedent(
                """
                2024-12-06T12:08:01+00:00 srv.gtw.test 200 0.100
                2024-12-06T12:08:02+00:00 srv.gtw.test 303 0.200
                2024-12-06T12:08:03+00:00 srv.gtw.test 401 0.300
                2024-12-06T12:08:04+00:00 srv.gtw.test 502 0.400
                2024-12-06T12:08:05+00:00 srv.gtw.test 403 0.500
                2024-12-06T12:08:06+00:00 srv.gtw.test 404 0.600
                """
            ),
            {
                "srv.gtw.test": {
                    30: Stat(requests=0, request_time=0.0),
                    60: Stat(requests=0, request_time=0.0),
                    300: Stat(requests=4, request_time=0.25),
                },
            },
            id="ignores-irrelevant-statuses-in-legacy-pre-0.19.11-log",
        ),
        pytest.param(
            "",
            {},
            id="empty-log",
        ),
    ],
)
async def test_collect_stats(access_log: str, expected_result: dict, tmp_path: Path) -> None:
    access_log_path = tmp_path / "dstack.access.log"
    access_log_path.write_text(access_log.lstrip())
    collector = StatsCollector(access_log_path)
    result = await collector.collect()
    assert result == expected_result


@pytest.mark.asyncio
@freeze_time(datetime(2024, 12, 6, 12, 10, tzinfo=timezone.utc))
async def test_collect_stats_after_log_update(tmp_path: Path) -> None:
    access_log_path = tmp_path / "dstack.access.log"
    collector = StatsCollector(access_log_path)
    first_chunk = dedent(
        """
        2024-12-06T12:09:15+00:00 srv.gtw.test 200 0.100
        2024-12-06T12:09:20+00:00 srv.gtw.test 200 0.200
        """
    ).lstrip()
    second_chunk = dedent(
        """
        2024-12-06T12:09:40+00:00 srv.gtw.test 200 0.300
        2024-12-06T12:09:45+00:00 srv.gtw.test 200 0.400
        2024-12-06T12:09:50+00:00 srv.gtw.test 200 0.500
        """
    ).lstrip()
    first_chunk_stats = {
        "srv.gtw.test": {
            30: Stat(requests=0, request_time=0.0),
            60: Stat(requests=2, request_time=0.15),
            300: Stat(requests=2, request_time=0.15),
        },
    }
    both_chunks_stats = {
        "srv.gtw.test": {
            30: Stat(requests=3, request_time=0.4),
            60: Stat(requests=5, request_time=0.3),
            300: Stat(requests=5, request_time=0.3),
        },
    }
    with open(access_log_path, "w") as f:
        f.write(first_chunk)
        f.flush()
        result = await collector.collect()
        assert result == first_chunk_stats
        f.write(second_chunk)
        f.flush()
        result = await collector.collect()
        assert result == both_chunks_stats


class TestExtractPath:
    def test_single_key(self) -> None:
        assert extract_path({"queue_depth": 42}, "queue_depth") == 42.0

    def test_nested_keys(self) -> None:
        assert extract_path({"data": {"metrics": {"value": 7.5}}}, "data.metrics.value") == 7.5

    def test_numeric_string(self) -> None:
        assert extract_path({"count": "12"}, "count") == 12.0

    def test_missing_key(self) -> None:
        with pytest.raises(KeyError):
            extract_path({"foo": 1}, "bar")

    def test_missing_nested_key(self) -> None:
        with pytest.raises(KeyError):
            extract_path({"data": {"foo": 1}}, "data.bar")

    def test_non_dict_traversal(self) -> None:
        with pytest.raises(KeyError):
            extract_path({"data": 42}, "data.value")

    def test_non_numeric_value(self) -> None:
        with pytest.raises(ValueError):
            extract_path({"value": "not_a_number"}, "value")

    def test_integer_value(self) -> None:
        assert extract_path({"value": 10}, "value") == 10.0

    def test_zero_value(self) -> None:
        assert extract_path({"value": 0}, "value") == 0.0

    def test_empty_path(self) -> None:
        with pytest.raises(KeyError, match="must not be empty"):
            extract_path({"value": 1}, "")

    def test_path_with_empty_segments(self) -> None:
        with pytest.raises(KeyError, match="empty segments"):
            extract_path({"a": {"b": 1}}, "a..b")

    def test_path_leading_dot(self) -> None:
        with pytest.raises(KeyError, match="empty segments"):
            extract_path({"a": 1}, ".a")

    def test_path_trailing_dot(self) -> None:
        with pytest.raises(KeyError, match="empty segments"):
            extract_path({"a": 1}, "a.")

    def test_list_value_not_numeric(self) -> None:
        with pytest.raises((TypeError, ValueError)):
            extract_path({"value": [1, 2, 3]}, "value")

    def test_negative_value(self) -> None:
        assert extract_path({"value": -5.5}, "value") == -5.5

    def test_boolean_value(self) -> None:
        # bool is a subclass of int in Python, so float(True) == 1.0
        assert extract_path({"value": True}, "value") == 1.0

    def test_nan_rejected(self) -> None:
        with pytest.raises(ValueError, match="finite"):
            extract_path({"value": float("nan")}, "value")

    def test_infinity_rejected(self) -> None:
        with pytest.raises(ValueError, match="finite"):
            extract_path({"value": float("inf")}, "value")

    def test_negative_infinity_rejected(self) -> None:
        with pytest.raises(ValueError, match="finite"):
            extract_path({"value": float("-inf")}, "value")
