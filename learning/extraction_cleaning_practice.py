"""Prepare MySQL readings on a one-minute grid without changing the database.

Database DATETIME values are assumed to be UTC, matching health_config.json.
Defaults retain the practice period, 24–31 August 2026, but include ALL sensors
and ALL rows. Use --start and --end for another period; the end is exclusive.
Average each sensor into minutes, then interpolate bounded gaps of up to three
missing minutes and assess eligibility using health_config.json quality gates.
Calculate capability, outlier rate, stability, and signed drift for eligible
data. Normalization and the final health score are later stages.
"""

import argparse
import csv
import json
import math
import os
from collections import Counter
from datetime import UTC, datetime, timedelta
from itertools import groupby
from pathlib import Path
from statistics import stdev

from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from sqlalchemy.exc import SQLAlchemyError

REPO_ROOT = Path(__file__).resolve().parents[1]
READING_FIELDS = ("datetime", "channel_name", "temperature", "humidity")
MEASUREMENTS = ("temperature", "humidity")
MINUTE_FIELDS = (
    "datetime", "channel_name",
    "temperature_observed", "temperature", "temperature_reading_count", "temperature_imputed",
    "humidity_observed", "humidity", "humidity_reading_count", "humidity_imputed",
)
QUALITY_FIELDS = (
    "channel_name", "measurement", "start_inclusive", "end_exclusive",
    "expected_minutes", "observed_minutes", "interpolated_minutes", "usable_minutes",
    "remaining_missing_minutes", "observed_coverage_pct", "adjacent_valid_pairs",
    "longest_remaining_gap_minutes", "min_valid_observations", "min_observed_coverage",
    "max_missing_run_minutes", "is_preview", "quality_status", "eligible_for_scoring",
    "scoring_status", "failure_reasons",
)
RAW_METRIC_FIELDS = ("capability", "outlier_rate", "mean_moving_range", "slope")
RAW_REPORT_FIELDS = (
    "channel_name", "measurement", "measurement_unit", "start_inclusive", "end_exclusive",
    "lsl", "usl", "valid_minutes", "quality_status", *RAW_METRIC_FIELDS,
    "metrics_status", "ready_for_scoring", "scoring_status", "failure_reasons",
)


def create_db_engine():
    """Build a lazy engine; the caller must dispose it after extraction."""
    load_dotenv(REPO_ROOT / ".env", override=False)
    required = ("DB_USER", "DB_PASSWORD", "DB_HOST", "DB_NAME")
    missing = [name for name in required if not os.getenv(name)]
    if missing:
        raise ValueError(f"Missing database settings: {', '.join(missing)}")

    raw_port = os.getenv("DB_PORT")
    if raw_port is None or raw_port.strip() == "":
        port = 3306
    else:
        try:
            port = int(raw_port.strip())
        except ValueError:
            raise ValueError("DB_PORT must be an integer between 1 and 65535") from None
    if not 1 <= port <= 65535:
        raise ValueError("DB_PORT must be between 1 and 65535")

    url = URL.create(
        "mysql+pymysql",
        username=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        host=os.getenv("DB_HOST"),
        port=port,
        database=os.getenv("DB_NAME"),
    )
    return create_engine(
        url,
        pool_pre_ping=True,
        echo=False,
        hide_parameters=True,
        connect_args={"connect_timeout": 10, "read_timeout": 120},
    )


def parse_date(value):
    """Accept an ISO date/time or datetime; interpret naive timestamps as UTC."""
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            raise ValueError("Dates must use ISO format, for example 2026-08-24 or 2026-08-24T00:00:00Z") from None
    if not isinstance(value, datetime):
        raise ValueError("Dates must be ISO strings or datetime objects")
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def extract_readings(engine, channel_name, start_date, end_date, limit=None):
    """Read a bounded UTC interval; channel_name=None selects all sensors.

    No row limit is applied unless explicitly requested for a preview. Bound SQL
    parameters keep channel names and dates separate from SQL syntax.
    """
    if limit is not None and (isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0):
        raise ValueError("Limit must be a positive integer or None")
    start, end = parse_date(start_date), parse_date(end_date)
    if start >= end:
        raise ValueError("Start must be earlier than end")
    if channel_name is not None and clean_channel_name(channel_name) is None:
        raise ValueError("Channel must be a nonempty name or None for all sensors")

    query = """SELECT datetime, channel_name, temperature, humidity
               FROM sensor.sensor_readings_with_ah
               WHERE datetime >= :start_date AND datetime < :end_date"""
    params = {
        "start_date": start.replace(tzinfo=None),
        "end_date": end.replace(tzinfo=None),
    }
    if channel_name is not None:
        query += " AND channel_name = :channel_name"
        params["channel_name"] = channel_name
    query += " ORDER BY channel_name, datetime, temperature, humidity"
    if limit is not None:
        query += " LIMIT :limit"
        params["limit"] = limit

    with engine.connect() as conn:
        result = conn.execution_options(stream_results=True).execute(text(query), params)
        try:
            return [dict(row) for row in result.mappings()]
        finally:
            result.close()


def parse_temperature(value):
    """Return a finite number, or None for invalid/missing input."""
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (ValueError, TypeError, OverflowError):
        return None


def clean_channel_name(value):
    if not isinstance(value, str):
        return None
    return value.strip() or None


def clean_reading(row):
    """Require identity and valid temperature; missing humidity remains None.

    Finite temperatures outside specification limits are retained for analysis.
    This temperature workflow rejects rows with invalid temperatures rather than
    inventing a replacement. Later regularization will expose missing time slots.
    """
    if not isinstance(row, dict):
        return None, "not_a_dict"
    timestamp = row.get("datetime")
    if not isinstance(timestamp, datetime):
        return None, "invalid_datetime"
    channel_name = clean_channel_name(row.get("channel_name"))
    if channel_name is None:
        return None, "invalid_channel_name"
    temperature = parse_temperature(row.get("temperature"))
    if temperature is None:
        return None, "invalid_temperature"
    return {
        "datetime": parse_date(timestamp),
        "channel_name": channel_name,
        "temperature": temperature,
        "humidity": parse_temperature(row.get("humidity")),
    }, None


def remove_exact_duplicates(rows):
    """Keep the first occurrence of each complete CLEANED reading."""
    seen = set()
    unique_rows = []
    duplicate_count = 0
    for row in rows:
        key = tuple(row[field] for field in READING_FIELDS)
        if key in seen:
            duplicate_count += 1
        else:
            seen.add(key)
            unique_rows.append(row)
    return unique_rows, duplicate_count


def average_conflicting_readings(rows):
    """Merge unique rows at the same sensor and exact timestamp.

    Remove exact duplicates BEFORE calling this function so copies do not bias
    the mean. Average humidity over available values; all missing stays None.
    Different sensors or timestamps never get combined. Inputs are not mutated.
    """
    def identity(row):
        return row["channel_name"], row["datetime"]

    cleaned = []
    conflict_count = 0
    merged_count = 0
    for _, group in groupby(sorted(rows, key=identity), key=identity):
        readings = list(group)
        row = readings[0].copy()
        if len(readings) > 1:
            conflict_count += 1
            merged_count += len(readings) - 1
            for field in ("temperature", "humidity"):
                values = [reading[field] for reading in readings if reading[field] is not None]
                # Divide first to avoid overflowing the sum of large finite values.
                row[field] = math.fsum(value / len(values) for value in values) if values else None
        cleaned.append(row)
    return cleaned, conflict_count, merged_count


def clean_readings(rows):
    """Validate, deduplicate, resolve conflicts, and account for every input row."""
    valid_rows = []
    rejected = Counter()
    input_count = 0
    for row in rows:
        input_count += 1
        cleaned, reason = clean_reading(row)
        if cleaned is None:
            rejected[reason] += 1
        else:
            valid_rows.append(cleaned)

    unique_rows, duplicates = remove_exact_duplicates(valid_rows)
    cleaned_rows, conflicts, merged = average_conflicting_readings(unique_rows)
    summary = {
        "input_rows": input_count,
        "valid_rows_before_deduplication": len(valid_rows),
        "rejected_rows": sum(rejected.values()),
        "rejected_by_reason": dict(rejected),
        "exact_duplicates_removed": duplicates,
        "conflicting_sensor_timestamps": conflicts,
        "rows_merged_into_conflicts": merged,
        "output_rows": len(cleaned_rows),
        "valid_rows_by_sensor": dict(Counter(row["channel_name"] for row in valid_rows)),
        "output_rows_by_sensor": dict(Counter(row["channel_name"] for row in cleaned_rows)),
    }
    assert input_count == summary["rejected_rows"] + duplicates + merged + len(cleaned_rows)
    return cleaned_rows, summary


def validate_minute_window(start_date, end_date):
    """Require whole-minute boundaries so no partial minutes enter analysis."""
    start, end = parse_date(start_date), parse_date(end_date)
    if start >= end:
        raise ValueError("Start must be earlier than end")
    if any(value.second or value.microsecond for value in (start, end)):
        raise ValueError("Start and end must fall on whole minutes")
    return start, end


def regularize_readings(rows, start_date, end_date, channels=None):
    """Average cleaned readings into a complete minute grid for each sensor.

    A reading at 10:00:59 belongs to 10:00, not 10:01. Each distinct cleaned
    timestamp has equal weight in the mean. Include missing leading/trailing
    minutes; never borrow readings outside [start, end). Counts refer to valid
    cleaned readings contributing to a mean, not the number of raw duplicates.
    Explicit channels allow an entirely missing sensor to retain its grid.
    """
    start, end = validate_minute_window(start_date, end_date)
    if channels is None:
        channels = sorted({row["channel_name"] for row in rows})
    else:
        if isinstance(channels, str) or any(clean_channel_name(name) is None for name in channels):
            raise ValueError("channels must be a collection of nonempty sensor names")
        channels = sorted({name.strip() for name in channels})
    selected = set(channels)
    buckets = {}
    for row in rows:
        timestamp = parse_date(row["datetime"])
        channel = row["channel_name"]
        if channel not in selected or not start <= timestamp < end:
            continue
        minute = timestamp.replace(second=0, microsecond=0)
        bucket = buckets.setdefault((channel, minute), {name: [] for name in MEASUREMENTS})
        for name in MEASUREMENTS:
            if row[name] is not None:
                bucket[name].append(row[name])

    minute_count = (end - start) // timedelta(minutes=1)
    grid = [start + timedelta(minutes=index) for index in range(minute_count)]
    minute_rows = []
    for channel in channels:
        for minute in grid:
            row = {"datetime": minute, "channel_name": channel}
            bucket = buckets.get((channel, minute), {})
            for name in MEASUREMENTS:
                values = bucket.get(name, [])
                row[name] = math.fsum(value / len(values) for value in values) if values else None
                row[f"{name}_reading_count"] = len(values)
            minute_rows.append(row)
    return minute_rows


def fill_short_gaps(minute_rows, max_gap_minutes=3):
    """Fill entire bounded missing runs of at most three minute slots.

    Work separately for each sensor and measurement. Keep original averages
    in *_observed and flag replacements with *_imputed. A four-minute gap
    remains wholly missing; edge gaps are never extrapolated. Pass one period
    at a time to avoid interpolation across a benchmark/current boundary.
    """
    if isinstance(max_gap_minutes, bool) or not isinstance(max_gap_minutes, int) or not 0 <= max_gap_minutes <= 3:
        raise ValueError("max_gap_minutes must be an integer from 0 to 3")
    result = [row.copy() for row in minute_rows]
    result.sort(key=lambda row: (row["channel_name"], row["datetime"]))
    for _, group in groupby(result, key=lambda row: row["channel_name"]):
        readings = list(group)
        for index, row in enumerate(readings):
            timestamp = row["datetime"]
            if timestamp.tzinfo is None or timestamp.second or timestamp.microsecond:
                raise ValueError("Interpolation requires timezone-aware, whole-minute timestamps")
            if index and timestamp - readings[index - 1]["datetime"] != timedelta(minutes=1):
                raise ValueError("Interpolation requires a complete one-minute grid for each sensor")
            for name in MEASUREMENTS:
                row[f"{name}_observed"] = row[name]
                row[f"{name}_imputed"] = False

        for name in MEASUREMENTS:
            index = 0
            while index < len(readings):
                if readings[index][name] is not None:
                    index += 1
                    continue
                gap_start = index
                while index < len(readings) and readings[index][name] is None:
                    index += 1
                gap_length = index - gap_start
                if gap_start == 0 or index == len(readings) or gap_length > max_gap_minutes:
                    continue
                left = readings[gap_start - 1][name]
                right = readings[index][name]
                for offset in range(gap_length):
                    fraction = (offset + 1) / (gap_length + 1)
                    row = readings[gap_start + offset]
                    row[name] = (1 - fraction) * left + fraction * right
                    row[f"{name}_imputed"] = True
    return result


def summarize_minute_readings(minute_rows, start_date, end_date, max_gap_minutes):
    """Keep observed coverage separate from interpolated availability."""
    start, end = validate_minute_window(start_date, end_date)
    by_sensor = {}
    for channel, group in groupby(minute_rows, key=lambda row: row["channel_name"]):
        readings = list(group)
        by_sensor[channel] = {}
        for name in MEASUREMENTS:
            observed = sum(row[f"{name}_observed"] is not None for row in readings)
            interpolated = sum(row[f"{name}_imputed"] for row in readings)
            longest_gap = current_gap = 0
            for row in readings:
                current_gap = current_gap + 1 if row[name] is None else 0
                longest_gap = max(longest_gap, current_gap)
            by_sensor[channel][name] = {
                "expected_minutes": len(readings),
                "observed_minutes": observed,
                "interpolated_minutes": interpolated,
                "usable_minutes": observed + interpolated,
                "remaining_missing_minutes": len(readings) - observed - interpolated,
                "observed_coverage_pct": 100 * observed / len(readings),
                "longest_remaining_gap_minutes": longest_gap,
            }
    return {
        "start_inclusive": start.isoformat(),
        "end_exclusive": end.isoformat(),
        "expected_minutes_per_sensor": (end - start) // timedelta(minutes=1),
        "max_gap_minutes": max_gap_minutes,
        "output_rows": len(minute_rows),
        "by_sensor": by_sensor,
    }


def validate_quality_settings(min_valid_observations, min_observed_coverage, max_missing_run_minutes):
    """Reject invalid policy settings before any database extraction."""
    if (
        isinstance(min_valid_observations, bool)
        or not isinstance(min_valid_observations, int)
        or min_valid_observations < 2
    ):
        raise ValueError("min_valid_observations must be an integer of at least 2")
    if (
        isinstance(min_observed_coverage, bool)
        or not isinstance(min_observed_coverage, (int, float))
        or not math.isfinite(min_observed_coverage)
        or not 0 <= min_observed_coverage <= 1
    ):
        raise ValueError("min_observed_coverage must be a finite fraction from 0 to 1")
    if max_missing_run_minutes is not None and (
        isinstance(max_missing_run_minutes, bool)
        or not isinstance(max_missing_run_minutes, int)
        or max_missing_run_minutes < 0
    ):
        raise ValueError("max_missing_run_minutes must be a nonnegative integer or null")


def load_quality_settings(config_path):
    """Read only the quality rules; other configuration fields are unchanged."""
    try:
        config = json.loads(Path(config_path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise ValueError("Cannot read the quality configuration; provide an existing, valid JSON file") from error
    required = ("min_valid_observations", "min_observed_coverage")
    if not isinstance(config, dict) or any(name not in config for name in required):
        raise ValueError("Quality configuration requires min_valid_observations and min_observed_coverage")
    settings = {name: config[name] for name in required}
    settings["max_missing_run_minutes"] = config.get("max_missing_run_minutes")
    validate_quality_settings(**settings)
    return settings


def assess_quality(
    minute_rows, start_date, end_date, *,
    min_valid_observations=60, min_observed_coverage=0.8,
    max_missing_run_minutes=None, is_preview=False,
):
    """Decide eligibility independently for each sensor/measurement/period.

    Count observations BEFORE filling. Adjacent pairs and remaining outages
    use the values AFTER filling. Retain every failure reason and never assign
    a numerical score. A preview cannot authorize scoring of a full period.
    Invalid grids or changed observations raise an error instead of producing
    an apparently valid quality result.
    """
    validate_quality_settings(min_valid_observations, min_observed_coverage, max_missing_run_minutes)
    start, end = validate_minute_window(start_date, end_date)
    expected = (end - start) // timedelta(minutes=1)
    results = []
    ordered = sorted(minute_rows, key=lambda row: (row["channel_name"], row["datetime"]))
    for channel, group in groupby(ordered, key=lambda row: row["channel_name"]):
        readings = list(group)
        if len(readings) != expected or any(
            row["datetime"] != start + timedelta(minutes=index) for index, row in enumerate(readings)
        ):
            raise ValueError("Quality checks require the complete one-minute grid for the selected period")
        for name in MEASUREMENTS:
            observed_values = [parse_temperature(row[f"{name}_observed"]) for row in readings]
            values = [parse_temperature(row[name]) for row in readings]
            for row, original, value in zip(readings, observed_values, values, strict=True):
                if original is not None and original != value:
                    raise ValueError("Quality checks require observed values to remain unchanged")
                filled = original is None and value is not None
                flag = row[f"{name}_imputed"]
                if not isinstance(flag, bool) or flag != filled:
                    raise ValueError("Interpolation flags must match the observed and filled values")

            observed = sum(value is not None for value in observed_values)
            usable = sum(value is not None for value in values)
            coverage = observed / expected
            adjacent = sum(
                left is not None and right is not None for left, right in zip(values, values[1:], strict=False)
            )
            longest_gap = current_gap = 0
            for value in values:
                current_gap = current_gap + 1 if value is None else 0
                longest_gap = max(longest_gap, current_gap)

            reasons = []
            if observed < min_valid_observations:
                reasons.append("insufficient_observations")
            if coverage < min_observed_coverage:
                reasons.append("low_observed_coverage")
            if adjacent == 0:
                reasons.append("no_adjacent_valid_pairs")
            if max_missing_run_minutes is not None and longest_gap > max_missing_run_minutes:
                reasons.append("outage_too_long")
            if is_preview:
                reasons.append("preview_only")
            eligible = not reasons
            results.append({
                "channel_name": channel,
                "measurement": name,
                "start_inclusive": start.isoformat(),
                "end_exclusive": end.isoformat(),
                "expected_minutes": expected,
                "observed_minutes": observed,
                "interpolated_minutes": usable - observed,
                "usable_minutes": usable,
                "remaining_missing_minutes": expected - usable,
                "observed_coverage_pct": 100 * coverage,
                "adjacent_valid_pairs": adjacent,
                "longest_remaining_gap_minutes": longest_gap,
                "min_valid_observations": min_valid_observations,
                "min_observed_coverage": min_observed_coverage,
                "max_missing_run_minutes": max_missing_run_minutes,
                "is_preview": is_preview,
                "quality_status": "PASS" if eligible else "FAIL",
                "eligible_for_scoring": eligible,
                "scoring_status": "Pending metrics" if eligible else "Not scored",
                "failure_reasons": reasons,
            })
    return results


def validate_spec_limits(spec_limits):
    """Require finite engineering limits for the two prepared measurements."""
    if not isinstance(spec_limits, dict):
        raise ValueError("spec_limits must contain temperature and humidity limits")
    for name in MEASUREMENTS:
        limits = spec_limits.get(name)
        if not isinstance(limits, (list, tuple)) or len(limits) != 2:
            raise ValueError(f"{name}: spec_limits requires [LSL, USL]")
        if any(isinstance(value, bool) or not isinstance(value, (int, float)) for value in limits):
            raise ValueError(f"{name}: specification limits must be finite numbers")
        if not all(math.isfinite(value) for value in limits) or limits[0] >= limits[1]:
            raise ValueError(f"{name}: require finite LSL < USL")


def load_spec_limits(config_path):
    """Load configured engineering limits rather than estimating them from data."""
    try:
        config = json.loads(Path(config_path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise ValueError("Cannot read specification limits from the configuration") from error
    limits = config.get("spec_limits") if isinstance(config, dict) else None
    validate_spec_limits(limits)
    return {name: [float(value) for value in limits[name]] for name in MEASUREMENTS}


def _sample_statistics(values):
    """Ignore missing/nonfinite readings; standard deviation uses n - 1."""
    valid = [value for raw in values if (value := parse_temperature(raw)) is not None]
    if not valid:
        return valid, None, None
    try:
        mean = math.fsum(value / len(valid) for value in valid)
        sample_std = stdev(valid) if len(valid) >= 2 else None
    except (ArithmeticError, ValueError):
        return valid, None, None
    if not math.isfinite(mean):
        mean = None
    if sample_std is not None and not math.isfinite(sample_std):
        sample_std = None
    return valid, mean, sample_std


def calculate_capability(values, lsl, usl):
    """Return min(USL - mean, mean - LSL) / (3 * sample SD).

    Negative values are retained when the mean is outside specification.
    A constant signal or fewer than two valid readings produces None, not a
    perfect score. The configured limits are independent of this sample.
    """
    if (
        isinstance(lsl, bool) or isinstance(usl, bool)
        or not isinstance(lsl, (int, float)) or not isinstance(usl, (int, float))
        or not math.isfinite(lsl) or not math.isfinite(usl) or lsl >= usl
    ):
        raise ValueError("Require finite LSL < USL")
    _, mean, sample_std = _sample_statistics(values)
    if mean is None or sample_std is None or sample_std == 0:
        return None
    result = (min(usl - mean, mean - lsl) / sample_std) / 3
    return result if math.isfinite(result) else None


def calculate_outlier_rate(values):
    """Return the percentage with absolute sample Z-score strictly greater than 3.

    Each sensor/measurement/period uses its own mean and sample SD. A constant
    signal has zero Z-score outliers, but its capability remains undefined.
    """
    valid, mean, sample_std = _sample_statistics(values)
    if mean is None or sample_std is None:
        return None
    if sample_std == 0:
        return 0.0
    count = sum(abs(value - mean) / sample_std > 3 for value in valid)
    return 100 * count / len(valid)


def _validate_metric_times(timestamps, values):
    """Allow gaps, but require ordered, unique, timezone-aware timestamps."""
    if len(timestamps) != len(values):
        raise ValueError("Metric timestamps and values must have the same length")
    for index, timestamp in enumerate(timestamps):
        if not isinstance(timestamp, datetime) or timestamp.tzinfo is None:
            raise ValueError("Metrics require timezone-aware datetime values")
        if index and timestamp <= timestamps[index - 1]:
            raise ValueError("Metric timestamps must be unique and increasing")


def calculate_mean_moving_range(timestamps, values):
    """Mean absolute change between valid values exactly one minute apart.

    Missing slots and longer timestamp gaps are never bridged. Units match the
    measurement, for example degrees Celsius for temperature.
    """
    _validate_metric_times(timestamps, values)
    numeric = [parse_temperature(value) for value in values]
    differences = [
        abs(numeric[index] - numeric[index - 1])
        for index in range(1, len(numeric))
        if numeric[index] is not None and numeric[index - 1] is not None
        and timestamps[index] - timestamps[index - 1] == timedelta(minutes=1)
    ]
    if not differences or not all(math.isfinite(value) for value in differences):
        return None
    result = math.fsum(value / len(differences) for value in differences)
    return result if math.isfinite(result) else None


def calculate_slope(timestamps, values):
    """OLS slope against actual elapsed days; preserve missing-period duration.

    Negative means downward drift and positive means upward drift. The result
    is in measurement units/day, including degrees Celsius/day for temperature.
    """
    _validate_metric_times(timestamps, values)
    pairs = [(timestamp, value) for timestamp, raw in zip(timestamps, values, strict=True)
             if (value := parse_temperature(raw)) is not None]
    if len(pairs) < 2:
        return None
    days = [(timestamp - pairs[0][0]).total_seconds() / 86400 for timestamp, _ in pairs]
    numeric = [value for _, value in pairs]
    mean_day = math.fsum(day / len(days) for day in days)
    mean_value = math.fsum(value / len(numeric) for value in numeric)
    try:
        numerator = math.fsum((day - mean_day) * (value - mean_value)
                              for day, value in zip(days, numeric, strict=True))
        denominator = math.fsum((day - mean_day) ** 2 for day in days)
        result = numerator / denominator if denominator else None
    except (ArithmeticError, ValueError):
        return None
    return result if result is not None and math.isfinite(result) else None


def compute_all_raw_metrics(readings, measurement, lsl, usl):
    """Calculate four metrics for one quality-approved sensor and period."""
    if measurement not in MEASUREMENTS:
        raise ValueError("Unknown measurement")
    if len({row["channel_name"] for row in readings}) > 1:
        raise ValueError("Raw metrics require one sensor at a time")
    ordered = sorted(readings, key=lambda row: row["datetime"])
    timestamps = [row["datetime"] for row in ordered]
    values = [row[measurement] for row in ordered]
    return {
        "capability": calculate_capability(values, lsl, usl),
        "outlier_rate": calculate_outlier_rate(values),
        "mean_moving_range": calculate_mean_moving_range(timestamps, values),
        "slope": calculate_slope(timestamps, values),
    }


def calculate_metrics_for_sensors(minute_rows, quality_results, spec_limits):
    """Compute only eligible cases; keep failed/undefined cases in the report.

    Use quality results from the same prepared period. Returned metric rows
    describe readiness for normalization; quality results remain an independent
    record of the preceding gate. No health score is assigned at this stage.
    """
    validate_spec_limits(spec_limits)
    by_sensor = {}
    for row in minute_rows:
        by_sensor.setdefault(row["channel_name"], []).append(row)
    for readings in by_sensor.values():
        readings.sort(key=lambda row: row["datetime"])

    results = []
    for quality in quality_results:
        name = quality["measurement"]
        lsl, usl = spec_limits[name]
        metrics = dict.fromkeys(RAW_METRIC_FIELDS)
        reasons = list(quality["failure_reasons"])
        status = "quality_failed"
        if quality["eligible_for_scoring"]:
            readings = by_sensor.get(quality["channel_name"], [])
            start, end = validate_minute_window(quality["start_inclusive"], quality["end_exclusive"])
            expected = (end - start) // timedelta(minutes=1)
            if len(readings) != expected or any(
                row["datetime"] != start + timedelta(minutes=index) for index, row in enumerate(readings)
            ):
                raise ValueError("Raw metrics must use the same complete grid as the quality assessment")
            metrics = compute_all_raw_metrics(readings, name, lsl, usl)
            undefined = [field for field, value in metrics.items() if value is None]
            reasons.extend(f"undefined_{field}" for field in undefined)
            status = "undefined_metrics" if undefined else "calculated"
        ready = status == "calculated"
        results.append({
            "channel_name": quality["channel_name"],
            "measurement": name,
            "measurement_unit": "°C" if name == "temperature" else "%RH",
            "start_inclusive": quality["start_inclusive"],
            "end_exclusive": quality["end_exclusive"],
            "lsl": lsl,
            "usl": usl,
            "valid_minutes": quality["usable_minutes"],
            "quality_status": quality["quality_status"],
            **metrics,
            "metrics_status": status,
            "ready_for_scoring": ready,
            "scoring_status": "Pending normalization" if ready else "Not scored",
            "failure_reasons": reasons,
        })
    return results


def export_cleaned_readings(rows, summary, output_dir, minute_rows=None, quality_results=None, metric_results=None):
    """Save prepared data, quality, and raw metrics, preserving earlier runs."""
    run_dir = Path(output_dir) / datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    run_dir.mkdir(parents=True, exist_ok=False)
    csv_path = run_dir / "cleaned_readings.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=READING_FIELDS)
        writer.writeheader()
        for row in rows:
            writer.writerow({**row, "datetime": row["datetime"].isoformat()})
    if minute_rows is not None:
        with (run_dir / "minute_readings.csv").open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=MINUTE_FIELDS)
            writer.writeheader()
            for row in minute_rows:
                writer.writerow({**row, "datetime": row["datetime"].isoformat()})
    if quality_results is not None:
        with (run_dir / "quality_report.csv").open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=QUALITY_FIELDS)
            writer.writeheader()
            for row in quality_results:
                writer.writerow({**row, "failure_reasons": "; ".join(row["failure_reasons"])})
    if metric_results is not None:
        with (run_dir / "raw_metrics.csv").open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=RAW_REPORT_FIELDS)
            writer.writeheader()
            for row in metric_results:
                writer.writerow({**row, "failure_reasons": "; ".join(row["failure_reasons"])})
    summary_path = run_dir / "cleaning_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    return csv_path, summary_path


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", default="2026-08-24", help="Inclusive UTC start (default: 2026-08-24)")
    parser.add_argument("--end", default="2026-08-31", help="Exclusive UTC end (default: 2026-08-31)")
    parser.add_argument("--channel", help="Exact database channel name; omit to include all sensors")
    parser.add_argument("--limit", type=int, help="Preview only: cap extracted rows; omit for a full run")
    parser.add_argument("--max-gap-minutes", type=int, choices=range(4), default=3,
                        help="Fill bounded gaps of up to this many missing minutes (0 disables; default: 3)")
    parser.add_argument("--config", type=Path, default=REPO_ROOT / "health_config.json",
                        help="JSON quality settings and specification limits (default: health_config.json)")
    parser.add_argument("--output-dir", type=Path, default=REPO_ROOT / "outputs" / "extraction_cleaning")
    args = parser.parse_args(argv)
    start, end = validate_minute_window(args.start, args.end)
    if args.limit is not None and args.limit <= 0:
        raise ValueError("Limit must be a positive integer")
    quality_settings = load_quality_settings(args.config)
    spec_limits = load_spec_limits(args.config)

    print(f"Reading MySQL: {start.isoformat()} <= datetime < {end.isoformat()}", flush=True)
    print(f"Sensors: {args.channel or 'all'}; UTC database timestamps assumed", flush=True)
    if args.limit is not None:
        print(f"PREVIEW: limited to {args.limit} rows; not a complete assessment period.", flush=True)

    engine = create_db_engine()
    try:
        rows = extract_readings(engine, args.channel, start, end, args.limit)
    finally:
        engine.dispose()

    print(f"Extracted {len(rows):,} rows. Cleaning...", flush=True)
    cleaned_rows, summary = clean_readings(rows)
    # Discover sensor identities BEFORE cleaning so rejected-only sensors remain
    # visible as missing, and an explicitly selected absent sensor is retained.
    channels = sorted({
        name for row in rows if isinstance(row, dict)
        if (name := clean_channel_name(row.get("channel_name"))) is not None
    })
    if args.channel is not None:
        channels = [args.channel.strip()]
    print("Averaging one-minute readings and filling bounded short gaps...", flush=True)
    observed_minutes = regularize_readings(cleaned_rows, start, end, channels=channels)
    minute_rows = fill_short_gaps(observed_minutes, args.max_gap_minutes)
    minute_summary = summarize_minute_readings(minute_rows, start, end, args.max_gap_minutes)
    print("Applying quality gates using original observed coverage...", flush=True)
    quality_results = assess_quality(
        minute_rows, start, end, **quality_settings, is_preview=args.limit is not None,
    )
    quality_totals = {}
    for name in MEASUREMENTS:
        selected = [row for row in quality_results if row["measurement"] == name]
        passed = sum(row["eligible_for_scoring"] for row in selected)
        quality_totals[name] = {"sensors": len(selected), "passed": passed, "failed": len(selected) - passed}
    print("Calculating raw metrics for quality-approved sensor/measurement pairs...", flush=True)
    metric_results = calculate_metrics_for_sensors(minute_rows, quality_results, spec_limits)
    metric_totals = {
        name: {
            status: sum(row["measurement"] == name and row["metrics_status"] == status for row in metric_results)
            for status in ("calculated", "quality_failed", "undefined_metrics")
        }
        for name in MEASUREMENTS
    }
    summary.update({
        "source": "sensor.sensor_readings_with_ah",
        "source_timezone": "UTC",
        "start_inclusive": start.isoformat(),
        "end_exclusive": end.isoformat(),
        "channel_filter": args.channel,
        "preview_limit": args.limit,
        "run_status": "no_usable_readings" if not cleaned_rows else "preview" if args.limit else "complete",
        "measurement_policy": "Temperature required; invalid humidity kept as missing",
        "duplicate_policy": "Remove exact cleaned duplicates, then mean by sensor and exact timestamp",
        "minute_preparation": minute_summary,
        "quality_gate": {
            "config_file": str(args.config.resolve()),
            "settings": quality_settings,
            "by_measurement": quality_totals,
            "results": quality_results,
        },
        "raw_metrics": {
            "spec_limits": spec_limits,
            "sample_standard_deviation_ddof": 1,
            "outlier_z_threshold": 3,
            "by_measurement": metric_totals,
            "results": metric_results,
        },
    })
    csv_path, summary_path = export_cleaned_readings(
        cleaned_rows, summary, args.output_dir, minute_rows, quality_results, metric_results,
    )
    print(f"Rejected: {summary['rejected_rows']:,}")
    print(f"Exact duplicates removed: {summary['exact_duplicates_removed']:,}")
    print(f"Conflicting sensor/timestamp groups averaged: {summary['conflicting_sensor_timestamps']:,}")
    print(f"Rows merged into conflicts: {summary['rows_merged_into_conflicts']:,}")
    print(f"Cleaned rows: {summary['output_rows']:,}; sensors: {len(summary['output_rows_by_sensor'])}")
    print(f"Cleaned CSV: {csv_path}")
    print(f"Minute CSV: {csv_path.with_name('minute_readings.csv')}")
    print(f"Quality CSV: {csv_path.with_name('quality_report.csv')}")
    print(f"Raw metrics CSV: {csv_path.with_name('raw_metrics.csv')}")
    print(f"Cleaning summary: {summary_path}")
    for channel, measurements in minute_summary["by_sensor"].items():
        counts = measurements["temperature"]
        print(
            f"{channel}: {counts['observed_minutes']:,}/{counts['expected_minutes']:,} temperature minutes observed, "
            f"{counts['interpolated_minutes']:,} filled, {counts['remaining_missing_minutes']:,} still missing"
        )
    for result in quality_results:
        if result["measurement"] == "temperature":
            reason = "; ".join(result["failure_reasons"]) or "eligible for metric calculation"
            print(f"{result['channel_name']}: quality {result['quality_status']} ({reason})")
    temperature_quality = quality_totals["temperature"]
    print(f"Temperature quality: {temperature_quality['passed']} PASS; {temperature_quality['failed']} FAIL")
    for result in metric_results:
        if result["measurement"] != "temperature":
            continue
        if result["ready_for_scoring"]:
            print(
                f"{result['channel_name']}: capability={result['capability']:.6f}, "
                f"outliers={result['outlier_rate']:.6f}%, moving range={result['mean_moving_range']:.6f} °C, "
                f"drift={result['slope']:+.6f} °C/day"
            )
        else:
            print(f"{result['channel_name']}: Not scored ({'; '.join(result['failure_reasons'])})")
    if not cleaned_rows:
        print("No usable readings. See the cleaning summary and check the selected dates.")
        return 1
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except SQLAlchemyError:
        raise SystemExit(
            "MySQL extraction failed. Check database access and the .env settings; no report was exported."
        ) from None
    except ValueError as error:
        raise SystemExit(str(error)) from None

