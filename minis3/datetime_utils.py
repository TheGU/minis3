"""UTC timestamps for S3 request signing."""

from datetime import UTC, datetime


def get_utc_datetime():
    return datetime.now(UTC)
