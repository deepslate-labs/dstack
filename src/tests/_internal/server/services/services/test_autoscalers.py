import datetime
from unittest.mock import patch

import pytest

from dstack._internal.proxy.gateway.schemas.stats import PerWindowStats, Stat
from dstack._internal.server.services.services.autoscalers import (
    BaseServiceScaler,
    CustomMetricAutoscaler,
    RPSAutoscaler,
)


@pytest.fixture
def rps_scaler():
    return RPSAutoscaler(0, 5, 10, 5 * 60, 10 * 60)


@pytest.fixture
def time():
    dt = datetime.datetime(2024, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc)
    with patch("dstack._internal.utils.common.get_current_datetime") as mock:
        mock.return_value = dt
        yield dt


def stats(rps: float) -> PerWindowStats:
    return {60: Stat(requests=int(rps * 60), request_time=0.1)}


class TestRPSAutoscaler:
    def test_do_not_scale(self, rps_scaler: BaseServiceScaler, time: datetime.datetime) -> None:
        assert (
            rps_scaler.get_desired_count(
                current_desired_count=1,
                stats=stats(rps=10),
                last_scaled_at=time - datetime.timedelta(seconds=3600),
            )
            == 1
        )

    def test_scale_up(self, rps_scaler: BaseServiceScaler, time: datetime.datetime) -> None:
        assert (
            rps_scaler.get_desired_count(
                current_desired_count=1,
                stats=stats(rps=20),
                last_scaled_at=time - datetime.timedelta(seconds=3600),
            )
            == 2
        )

    def test_scale_up_high_load(
        self, rps_scaler: BaseServiceScaler, time: datetime.datetime
    ) -> None:
        assert (
            rps_scaler.get_desired_count(
                current_desired_count=2,
                stats=stats(rps=50),
                last_scaled_at=time - datetime.timedelta(seconds=3600),
            )
            == 5
        )

    def test_scale_up_replicas_limit(
        self, rps_scaler: BaseServiceScaler, time: datetime.datetime
    ) -> None:
        assert (
            rps_scaler.get_desired_count(
                current_desired_count=2,
                stats=stats(rps=1000),
                last_scaled_at=time - datetime.timedelta(seconds=3600),
            )
            == 5
        )

    def test_scale_down(self, rps_scaler: BaseServiceScaler, time: datetime.datetime) -> None:
        assert (
            rps_scaler.get_desired_count(
                current_desired_count=2,
                stats=stats(rps=5),
                last_scaled_at=time - datetime.timedelta(seconds=3600),
            )
            == 1
        )

    def test_scale_up_delayed(
        self, rps_scaler: BaseServiceScaler, time: datetime.datetime
    ) -> None:
        assert (
            rps_scaler.get_desired_count(
                current_desired_count=1,
                stats=stats(rps=20),
                # last scaled 1 minute ago, but the delay is 5 minutes
                last_scaled_at=time - datetime.timedelta(seconds=60),
            )
            == 1
        )

    def test_scale_down_delayed(
        self, rps_scaler: BaseServiceScaler, time: datetime.datetime
    ) -> None:
        assert (
            rps_scaler.get_desired_count(
                current_desired_count=2,
                stats=stats(rps=5),
                # last scaled 5 minutes ago, but the delay is 10 minutes
                last_scaled_at=time - datetime.timedelta(seconds=5 * 60),
            )
            == 2
        )

    def test_scale_from_zero_first_time(
        self, rps_scaler: BaseServiceScaler, time: datetime.datetime
    ) -> None:
        assert (
            rps_scaler.get_desired_count(
                current_desired_count=0,
                stats=stats(rps=5),
                last_scaled_at=None,
            )
            == 1
        )

    def test_scale_from_zero_immediately(
        self, rps_scaler: BaseServiceScaler, time: datetime.datetime
    ) -> None:
        assert (
            rps_scaler.get_desired_count(
                current_desired_count=0,
                stats=stats(rps=5),
                # last scaled 1 second ago, but there are requests
                last_scaled_at=time - datetime.timedelta(seconds=1),
            )
            == 1
        )

    def test_scale_to_zero(self, rps_scaler: BaseServiceScaler, time: datetime.datetime) -> None:
        assert (
            rps_scaler.get_desired_count(
                current_desired_count=2,
                stats=stats(rps=0),
                last_scaled_at=time - datetime.timedelta(seconds=3600),
            )
            == 0
        )


@pytest.fixture
def custom_scaler():
    return CustomMetricAutoscaler(1, 10, 5.0, 5 * 60, 10 * 60)


class TestCustomMetricAutoscaler:
    def test_no_metric_value(
        self, custom_scaler: CustomMetricAutoscaler, time: datetime.datetime
    ) -> None:
        """No metric set -> maintain current count"""
        assert (
            custom_scaler.get_desired_count(
                current_desired_count=3,
                stats=None,
                last_scaled_at=None,
            )
            == 3
        )

    def test_scale_up(
        self, custom_scaler: CustomMetricAutoscaler, time: datetime.datetime
    ) -> None:
        custom_scaler.set_metric_value(12.0)  # ceil(12/5) = 3
        assert (
            custom_scaler.get_desired_count(
                current_desired_count=2,
                stats=None,
                last_scaled_at=time - datetime.timedelta(seconds=3600),
            )
            == 3
        )

    def test_scale_down(
        self, custom_scaler: CustomMetricAutoscaler, time: datetime.datetime
    ) -> None:
        custom_scaler.set_metric_value(3.0)  # ceil(3/5) = 1
        assert (
            custom_scaler.get_desired_count(
                current_desired_count=3,
                stats=None,
                last_scaled_at=time - datetime.timedelta(seconds=3600),
            )
            == 1
        )

    def test_no_change(
        self, custom_scaler: CustomMetricAutoscaler, time: datetime.datetime
    ) -> None:
        custom_scaler.set_metric_value(10.0)  # ceil(10/5) = 2
        assert (
            custom_scaler.get_desired_count(
                current_desired_count=2,
                stats=None,
                last_scaled_at=time - datetime.timedelta(seconds=3600),
            )
            == 2
        )

    def test_scale_up_delayed(
        self, custom_scaler: CustomMetricAutoscaler, time: datetime.datetime
    ) -> None:
        custom_scaler.set_metric_value(50.0)  # ceil(50/5) = 10
        assert (
            custom_scaler.get_desired_count(
                current_desired_count=2,
                stats=None,
                # last scaled 1 minute ago, but scale_up_delay is 5 minutes
                last_scaled_at=time - datetime.timedelta(seconds=60),
            )
            == 2
        )

    def test_scale_down_delayed(
        self, custom_scaler: CustomMetricAutoscaler, time: datetime.datetime
    ) -> None:
        custom_scaler.set_metric_value(3.0)  # ceil(3/5) = 1
        assert (
            custom_scaler.get_desired_count(
                current_desired_count=3,
                stats=None,
                # last scaled 5 minutes ago, but scale_down_delay is 10 minutes
                last_scaled_at=time - datetime.timedelta(seconds=5 * 60),
            )
            == 3
        )

    def test_clamp_to_max(
        self, custom_scaler: CustomMetricAutoscaler, time: datetime.datetime
    ) -> None:
        custom_scaler.set_metric_value(1000.0)  # ceil(1000/5) = 200, but max=10
        assert (
            custom_scaler.get_desired_count(
                current_desired_count=5,
                stats=None,
                last_scaled_at=time - datetime.timedelta(seconds=3600),
            )
            == 10
        )

    def test_clamp_to_min(
        self, custom_scaler: CustomMetricAutoscaler, time: datetime.datetime
    ) -> None:
        custom_scaler.set_metric_value(0.0)  # ceil(0/5) = 0, but min=1
        assert (
            custom_scaler.get_desired_count(
                current_desired_count=3,
                stats=None,
                last_scaled_at=time - datetime.timedelta(seconds=3600),
            )
            == 1
        )

    def test_first_scaling_no_delay(
        self, custom_scaler: CustomMetricAutoscaler, time: datetime.datetime
    ) -> None:
        """First scaling (last_scaled_at=None) should scale immediately."""
        custom_scaler.set_metric_value(25.0)  # ceil(25/5) = 5
        assert (
            custom_scaler.get_desired_count(
                current_desired_count=1,
                stats=None,
                last_scaled_at=None,
            )
            == 5
        )

    def test_reset_metric_value_maintains_count(
        self, custom_scaler: CustomMetricAutoscaler, time: datetime.datetime
    ) -> None:
        """After set_metric_value(None), scaler should maintain current count."""
        custom_scaler.set_metric_value(25.0)
        custom_scaler.set_metric_value(None)
        assert (
            custom_scaler.get_desired_count(
                current_desired_count=3,
                stats=None,
                last_scaled_at=time - datetime.timedelta(seconds=3600),
            )
            == 3
        )
