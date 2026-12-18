"""Backfill a range of delivery days with one request per dataset and zone.

Two things differ from the daily path in run.py, both deliberately:

- Every day is published, complete or not. A day that is incomplete in history
  is permanently incomplete, so withholding it would only discard data. What
  was not ok is reported instead of being used as a gate.
- The private helpers of extract.py are reused rather than reimplemented, so
  that a backfilled day is byte-for-byte what the daily path would have
  written. That is why this module reaches for underscored names.

This module is not on the daily path. Once the history is loaded it serves only
the monthly re-fetch that picks up revisions.
"""

import logging
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pandas as pd
from entsoe import EntsoePandasClient
from entsoe.exceptions import NoMatchingDataError
from google.cloud import storage

from italy_power_market_pipeline.ingest.client import (
    call_with_retry,
    utc_month_pieces,
)
from italy_power_market_pipeline.ingest.extract import (
    DATASETS,
    DatasetSpec,
    ZoneResult,
    _coverage_gap,
    _output_path,
    _validate,
    _write_parquet,
)
from italy_power_market_pipeline.ingest.run import each_day
from italy_power_market_pipeline.ingest.storage import upload_day
from italy_power_market_pipeline.ingest.timewindow import clip_to_window, day_window_utc
from italy_power_market_pipeline.ingest.zones import active_zones

logger = logging.getLogger(__name__)

REPORT_COLUMNS = (
    "delivery_date", "dataset", "zone", "status", "intervals", "rows", "detail",
)

# One zone's raw data for a range, in one piece or several.
Fetched = dict[tuple[str, str], list[pd.Series | pd.DataFrame]]


@dataclass(frozen=True)
class MonthOutcome:
    first_day: date
    last_day: date
    published: int
    problems: tuple[tuple[date, ZoneResult], ...] = ()

    def report_rows(self) -> list[tuple]:
        """The problems as flat rows, in REPORT_COLUMNS order."""
        return [
            (day, z.dataset, z.zone, z.status, z.intervals, z.rows, z.detail)
            for day, z in self.problems
        ]


def backfill_month(
    first_day: date,
    last_day: date,
    client: EntsoePandasClient,
    bucket: storage.Bucket,
    seed_path: Path,
    out_dir: Path,
) -> MonthOutcome:
    """Fetch the whole range in one request per zone, then publish every day."""
    if last_day < first_day:
        raise ValueError(f"empty range: {first_day} .. {last_day}")
    window_start, _ = day_window_utc(first_day)
    _, window_end = day_window_utc(last_day)
    zones = active_zones(seed_path, first_day)
    logger.info("%s..%s: window %s -> %s, %d zones",
                first_day, last_day, window_start, window_end, len(zones))

    fetched = _fetch_range(client, zones, window_start, window_end)

    problems: list[tuple[date, ZoneResult]] = []
    published = 0
    for day in each_day(first_day, last_day):
        problems.extend(_publish_day(day, zones, fetched, bucket, out_dir))
        published += 1

    logger.info("%s..%s: %d day(s) published, %d problem row(s)",
                first_day, last_day, published, len(problems))
    return MonthOutcome(first_day, last_day, published, tuple(problems))


def _fetch_range(
    client: EntsoePandasClient,
    zones: list[str],
    window_start: pd.Timestamp,
    window_end: pd.Timestamp,
) -> Fetched:
    """Fetch the whole range, one or more requests per dataset and zone.
    """
    fetched: Fetched = {}
    for spec in DATASETS:
        windows = (
            utc_month_pieces(window_start, window_end)
            if spec.name == "actual_generation"
            else [(window_start, window_end)]
        )

        for zone in zones:
            pieces = []
            for start, end in windows:
                label = f"{spec.name} {zone} from {start.date()}"
                query = getattr(client, spec.method)
                try:
                    raw = call_with_retry(
                        lambda: query(zone, start=start, end=end), label
                    )
                except NoMatchingDataError:
                    logger.warning("%s: no data", label)
                    continue
                pieces.append(raw.tz_convert("UTC"))
                logger.info("%s: %d intervals fetched", label, len(raw.index))
            fetched[(spec.name, zone)] = pieces
    return fetched


def _publish_day(
    day: date,
    zones: list[str],
    fetched: Fetched,
    bucket: storage.Bucket,
    out_dir: Path,
) -> list[tuple[date, ZoneResult]]:
    """Slice one delivery day out of the fetched range, write it and upload it.

    Unlike run_day, this publishes the day whatever its coverage: the returned
    problems are a record, not a gate.
    """
    start, end = day_window_utc(day)
    problems: list[tuple[date, ZoneResult]] = []
    files: dict[str, Path] = {}

    for spec in DATASETS:
        frames = []
        for zone in zones:
            pieces = fetched[(spec.name, zone)]
            if not pieces:
                problems.append((day, ZoneResult(
                    spec.name, zone, "no_data", detail="no data in the range")))
                continue

            # A day is assembled from every piece that overlaps it. Only the
            # range's first day draws on more than one; for every other day the
            # leading piece clips to nothing, which is why an empty slice is
            # skipped rather than reshaped.
            day_frames = []
            for raw in pieces:
                sliced = clip_to_window(raw, start, end)
                if len(sliced.index) == 0:
                    continue
                piece = spec.to_frame(sliced)
                piece.insert(1, "zone", zone)  # column order: ts_utc, zone, ...
                day_frames.append(piece)

            frame = pd.concat(day_frames, ignore_index=True)
            frames.append(frame)

            # Taken from the assembled frame, so a day drawn from two pieces is
            # judged on their union rather than on either piece alone.
            index = pd.DatetimeIndex(frame["ts_utc"].drop_duplicates().sort_values())
            gap = _coverage_gap(index, start, end)
            if gap:
                logger.warning("%s %s %s: %s", day, spec.name, zone, gap)
                problems.append((day, ZoneResult(
                    spec.name, zone, "partial", rows=len(frame),
                    intervals=len(index), detail=gap)))

        table = pd.concat(frames, ignore_index=True)
        _validate(table, spec, start, end)
        path = _output_path(out_dir, spec.name, day)
        _write_parquet(table, path)
        files[spec.name] = path

    upload_day(bucket, files, day)
    return problems