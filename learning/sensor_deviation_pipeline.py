"""Read MySQL, compare four metrics with each sensor's own history, and plot all sensors.

Run from the repository root:
  .venv/bin/python learning/sensor_deviation_pipeline.py --as-of 2026-08-31

Distance is a weighted metric-deviation index, not a 0–100 score or a Z-score.
The sign comes from mean temperature change. The bell is an illustrative guide.
"""

import argparse
import calendar
import csv
import json
import math
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from statistics import fmean, stdev

import extraction_cleaning_practice as prep
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

WEIGHTS = {"capability": 0.40, "outlier_rate": 0.30, "mean_moving_range": 0.15, "slope": 0.15}
COLOURS = {"Typical": "#228553", "Warning": "#D99B19", "Large deviation": "#C94747", "Not assessed": "#737D89"}
SCORE_FIELDS = (
    "sensor_id", "channel_name", "measurement", "deviation_score", "signed_position", "direction",
    "current_mean", "benchmark_mean", "mean_shift", "benchmark_windows", "assessment", "status", "reasons",
)
DETAIL_FIELDS = (
    "channel_name", "metric", "weight", "current_value", "benchmark_metric_mean", "benchmark_metric_sd",
    "standardized_deviation", "weighted_squared_contribution",
)
WINDOW_FIELDS = (
    "period", "window_number", "start_inclusive", "end_exclusive", "channel_name", "measurement",
    "mean_reading", "expected_minutes", "observed_minutes", "interpolated_minutes", "usable_minutes",
    "remaining_missing_minutes", "observed_coverage_pct", "adjacent_valid_pairs", "longest_remaining_gap_minutes",
    "quality_status",
    "metrics_status", *WEIGHTS, "failure_reasons",
)


def build_periods(as_of, current_days=7, benchmark_months=6):
    """Use whole, disjoint benchmark windows of the same length as the current window.

    Anchor backwards from the current start. A leading partial historical window
    is excluded and recorded explicitly; no interpolation crosses any boundary.
    """
    for name, value in (("current_days", current_days), ("benchmark_months", benchmark_months)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError(f"{name} must be a positive integer")
    end = prep.parse_date(as_of)
    step = timedelta(days=current_days)
    current_start, end = prep.validate_minute_window(end - step, end)
    month_index = current_start.year * 12 + current_start.month - 1 - benchmark_months
    year, month_zero = divmod(month_index, 12)
    month = month_zero + 1
    benchmark_start = current_start.replace(
        year=year, month=month, day=min(current_start.day, calendar.monthrange(year, month)[1])
    )
    boundaries = []
    cursor = current_start
    while cursor - step >= benchmark_start:
        boundaries.append((cursor - step, cursor))
        cursor -= step
    if not boundaries:
        raise ValueError("The benchmark must contain at least one complete assessment window")
    boundaries.reverse()
    periods = [
        {"period": "benchmark", "window_number": index + 1, "start": start, "end": stop}
        for index, (start, stop) in enumerate(boundaries)
    ]
    periods.append({"period": "current", "window_number": 1, "start": current_start, "end": end})
    metadata = {
        "current_days": current_days,
        "benchmark_months": benchmark_months,
        "requested_benchmark_start": benchmark_start.isoformat(),
        "effective_benchmark_start": boundaries[0][0].isoformat(),
        "benchmark_end": current_start.isoformat(),
        "current_start": current_start.isoformat(),
        "current_end": end.isoformat(),
        "complete_benchmark_windows": len(boundaries),
        "excluded_leading_partial_days": (boundaries[0][0] - benchmark_start).total_seconds() / 86400,
    }
    return periods, metadata


def discover_channels(engine, start, end, selected=None):
    """Discover sensor identities before cleaning; explicitly selected sensors remain present."""
    if selected is not None:
        if not selected or any(prep.clean_channel_name(name) is None for name in selected):
            raise ValueError("Selected channels must contain nonempty names")
        return sorted({prep.clean_channel_name(name) for name in selected})
    query = text("""SELECT DISTINCT channel_name FROM sensor.sensor_readings_with_ah
                    WHERE datetime >= :start AND datetime < :end""")
    with engine.connect() as connection:
        values = connection.execute(query, {"start": start.replace(tzinfo=None), "end": end.replace(tzinfo=None)})
        return sorted({name for row in values if (name := prep.clean_channel_name(row[0])) is not None})


def stream_readings(engine, start, end, channels=None):
    """Execute one bounded SELECT and stream rows in timestamp order, without a sample limit."""
    query = """SELECT datetime, channel_name, temperature, humidity
               FROM sensor.sensor_readings_with_ah
               WHERE datetime >= :start AND datetime < :end"""
    params = {"start": start.replace(tzinfo=None), "end": end.replace(tzinfo=None)}
    if channels is not None:
        if not channels:
            return
        names = []
        for index, channel in enumerate(channels):
            key = f"channel_{index}"
            names.append(f":{key}")
            params[key] = channel
        query += " AND channel_name IN (" + ", ".join(names) + ")"
    query += " ORDER BY datetime, channel_name, temperature, humidity"
    with engine.connect() as connection:
        result = connection.execution_options(stream_results=True).execute(text(query), params)
        try:
            for row in result.mappings():
                yield dict(row)
        finally:
            result.close()


def split_into_periods(rows, periods):
    """Buffer one period at a time; emit empty windows too, keeping exact boundaries."""
    if not periods:
        return
    for previous, current in zip(periods, periods[1:], strict=False):
        if previous["end"] != current["start"]:
            raise ValueError("Periods must be contiguous and ordered")
    index = 0
    buffer = []
    previous_time = None
    for row in rows:
        timestamp = prep.parse_date(row["datetime"])
        if previous_time is not None and timestamp < previous_time:
            raise ValueError("Streamed readings must be ordered by timestamp")
        previous_time = timestamp
        if not periods[0]["start"] <= timestamp < periods[-1]["end"]:
            raise ValueError("Streamed reading is outside the requested interval")
        while timestamp >= periods[index]["end"]:
            yield periods[index], buffer
            buffer = []
            index += 1
        buffer.append(row)
    while index < len(periods):
        yield periods[index], buffer
        buffer = []
        index += 1


def process_period(raw_rows, period, channels, quality_settings, spec_limits, max_gap_minutes, measurement):
    """Reuse the practiced cleaning, averaging, quality, and four-metric functions."""
    cleaned, cleaning = prep.clean_readings(raw_rows)
    observed = prep.regularize_readings(cleaned, period["start"], period["end"], channels=channels)
    minute_rows = prep.fill_short_gaps(observed, max_gap_minutes)
    quality = prep.assess_quality(minute_rows, period["start"], period["end"], **quality_settings)
    metric_rows = prep.calculate_metrics_for_sensors(minute_rows, quality, spec_limits)
    quality_lookup = {(row["channel_name"], row["measurement"]): row for row in quality}
    values = {channel: [] for channel in channels}
    for row in minute_rows:
        if row[measurement] is not None:
            values[row["channel_name"]].append(row[measurement])
    results = []
    for row in metric_rows:
        if row["measurement"] != measurement:
            continue
        channel = row["channel_name"]
        gate = quality_lookup[(channel, measurement)]
        results.append({
            "period": period["period"], "window_number": period["window_number"],
            "start_inclusive": period["start"].isoformat(), "end_exclusive": period["end"].isoformat(),
            "channel_name": channel, "measurement": measurement,
            "mean_reading": fmean(values[channel]) if values[channel] else None,
            **{key: gate[key] for key in (
                "expected_minutes", "observed_minutes", "interpolated_minutes", "usable_minutes",
                "remaining_missing_minutes", "observed_coverage_pct", "adjacent_valid_pairs",
                "longest_remaining_gap_minutes",
            )},
            "quality_status": row["quality_status"], "metrics_status": row["metrics_status"],
            **{name: row[name] for name in WEIGHTS}, "failure_reasons": row["failure_reasons"],
        })
    audit = {"period": period["period"], "window_number": period["window_number"],
             "start_inclusive": period["start"].isoformat(), "end_exclusive": period["end"].isoformat(), **cleaning}
    return results, audit


def metric_reference(history):
    """Estimate per-metric location/scale; undefined scales are never replaced with an epsilon."""
    reference = {}
    for metric in WEIGHTS:
        values = [row[metric] for row in history]
        if len(values) < 2 or any(value is None or not math.isfinite(value) for value in values):
            raise ValueError(f"undefined_benchmark_scale:{metric}")
        mean, scale = fmean(values), stdev(values)
        if not math.isfinite(scale) or scale <= 1e-12 * max(1, abs(mean)):
            raise ValueError(f"zero_benchmark_scale:{metric}")
        reference[metric] = {"mean": mean, "sd": scale}
    return reference


def deviation_components(row, reference):
    """Weighted RMS standardized deviations; opposite shifts cannot cancel."""
    components = []
    for metric, weight in WEIGHTS.items():
        value = row[metric]
        if value is None or not math.isfinite(value):
            raise ValueError(f"undefined_current_metric:{metric}")
        mean, scale = reference[metric]["mean"], reference[metric]["sd"]
        standardized = (value - mean) / scale
        contribution = weight * standardized ** 2
        if not math.isfinite(contribution):
            raise ValueError(f"nonfinite_deviation:{metric}")
        components.append({
            "channel_name": row["channel_name"], "metric": metric, "weight": weight,
            "current_value": value, "benchmark_metric_mean": mean, "benchmark_metric_sd": scale,
            "standardized_deviation": standardized, "weighted_squared_contribution": contribution,
        })
    magnitude = math.sqrt(math.fsum(row["weighted_squared_contribution"] for row in components))
    return magnitude, components


def build_benchmark_models(window_rows, min_windows=20):
    """Fit each sensor only to valid historical windows; keep calibration out of current data."""
    if isinstance(min_windows, bool) or not isinstance(min_windows, int) or min_windows < 4:
        raise ValueError("min_windows must be an integer of at least 4")
    models = {}
    calibration = []
    channels = sorted({row["channel_name"] for row in window_rows})
    for channel in channels:
        history = [row for row in window_rows if row["channel_name"] == channel
                   and row["period"] == "benchmark" and row["metrics_status"] == "calculated"]
        model = {"valid_windows": len(history), "reasons": [], "reference": None, "mean_reading": None}
        models[channel] = model
        if len(history) < min_windows:
            model["reasons"].append("insufficient_benchmark_windows")
            continue
        try:
            model["reference"] = metric_reference(history)
        except ValueError as error:
            model["reasons"].append(str(error))
            continue
        model["mean_reading"] = fmean(row["mean_reading"] for row in history)
        # Each historical window is compared with a reference excluding itself.
        # Current observations NEVER enter either references or colour bands.
        for index, row in enumerate(history):
            try:
                reference = metric_reference(history[:index] + history[index + 1:])
                magnitude, _ = deviation_components(row, reference)
            except (ValueError, OverflowError):
                continue
            calibration.append({"channel_name": channel, "window_number": row["window_number"],
                                "deviation_score": magnitude})
    return models, calibration


def percentile(values, probability):
    """Linear empirical quantile, explicitly recorded as a reference rather than a fault guarantee."""
    if not values or not 0 <= probability <= 1:
        raise ValueError("Quantiles require values and a probability between 0 and 1")
    ordered = sorted(values)
    location = (len(ordered) - 1) * probability
    lower = math.floor(location)
    upper = math.ceil(location)
    return ordered[lower] + (location - lower) * (ordered[upper] - ordered[lower])


def calibrate_reference_bands(calibration, warning_quantile=0.95, alert_quantile=0.99):
    """Pool dimensionless historical deviations; do not assume normal tail probabilities."""
    if not 0 < warning_quantile < alert_quantile < 1:
        raise ValueError("Require 0 < warning quantile < alert quantile < 1")
    values = [row["deviation_score"] for row in calibration]
    if len(values) < 20:
        return {"available": False, "reason": "insufficient_reference_distances", "sample_count": len(values)}
    warning = percentile(values, warning_quantile)
    alert = percentile(values, alert_quantile)
    if not 0 < warning < alert:
        return {"available": False, "reason": "degenerate_reference_bands", "sample_count": len(values)}
    return {
        "available": True, "sample_count": len(values), "warning_threshold": warning, "alert_threshold": alert,
        "warning_quantile": warning_quantile, "alert_quantile": alert_quantile,
        "method": "Pooled leave-one-window-out historical deviations; current period excluded",
        "validation_status": "Historical reference bands; not validated equipment-failure limits",
    }


def compare_current_sensors(window_rows, models, bands, direction_tolerance=0.0):
    """Keep individual scores, assigning side only from mean reading change."""
    if not math.isfinite(direction_tolerance) or direction_tolerance < 0:
        raise ValueError("Direction tolerance must be finite and nonnegative")
    current = {row["channel_name"]: row for row in window_rows if row["period"] == "current"}
    results, contributions = [], []
    for sensor_id, channel in enumerate(sorted(models), 1):
        model = models[channel]
        row = current.get(channel)
        reasons = list(model["reasons"])
        result = {
            "sensor_id": sensor_id, "channel_name": channel,
            "measurement": row["measurement"] if row else "temperature",
            "deviation_score": None, "signed_position": None, "direction": "Unavailable",
            "current_mean": row["mean_reading"] if row else None, "benchmark_mean": model["mean_reading"],
            "mean_shift": None, "benchmark_windows": model["valid_windows"],
            "assessment": "Not assessed", "status": "not_assessed", "reasons": reasons,
        }
        results.append(result)
        if row is None or row["metrics_status"] != "calculated":
            reasons.extend(row["failure_reasons"] if row else ["no_current_window"])
            if not reasons:
                reasons.append("current_metrics_unavailable")
        if reasons:
            continue
        try:
            magnitude, details = deviation_components(row, model["reference"])
        except (ValueError, OverflowError) as error:
            reasons.append(str(error))
            continue
        contributions.extend(details)
        shift = row["mean_reading"] - model["mean_reading"]
        result.update(deviation_score=magnitude, mean_shift=shift, status="assessed")
        if abs(shift) <= direction_tolerance:
            result.update(direction="Neutral", status="direction_neutral")
        elif shift < 0:
            result.update(direction="Left / below", signed_position=-magnitude)
        else:
            result.update(direction="Right / above", signed_position=magnitude)
        if bands["available"]:
            result["assessment"] = (
                "Large deviation" if magnitude >= bands["alert_threshold"] else
                "Warning" if magnitude >= bands["warning_threshold"] else "Typical"
            )
        else:
            result["assessment"] = "Not assessed"
            reasons.append(bands["reason"])
    return results, contributions


def plot_two_tailed_chart(results, bands, metadata, output_path):
    """One marker per directional result, exact signed positions, all sensors in the table."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np
    from matplotlib.patches import Patch

    positioned = [row for row in results if row["signed_position"] is not None]
    warning = bands.get("warning_threshold", 1.5)
    alert = bands.get("alert_threshold", 2.5)
    extent = max(alert * 1.3, max((abs(row["signed_position"]) * 1.15 for row in positioned), default=0), 1)
    x = np.linspace(-extent, extent, 1601)
    scale = alert / 2.5
    y = np.exp(-0.5 * (x / scale) ** 2)
    table_height = max(1.65, (len(results) + 1) * 0.28)
    fig = plt.figure(figsize=(13, 6.65 + table_height), facecolor="#F7FAFC", layout="constrained")
    grid = fig.add_gridspec(3, 1, height_ratios=[4.2, table_height, 0.65])
    ax = fig.add_subplot(grid[0])
    ax.set_facecolor("#F7FAFC")
    if bands["available"]:
        for left, right, colour in [
            (-extent, -alert, "#F7C9C9"), (-alert, -warning, "#F9E5AC"), (-warning, warning, "#C9EAD7"),
            (warning, alert, "#F9E5AC"), (alert, extent, "#F7C9C9"),
        ]:
            xx = np.linspace(left, right, 300)
            ax.axvspan(left, right, color=colour, alpha=0.20, zorder=0)
            ax.fill_between(xx, np.exp(-0.5 * (xx / scale) ** 2), color=colour)
        for boundary in (-alert, -warning, warning, alert):
            ax.axvline(boundary, color="#A8B3BF", linewidth=0.8, linestyle=":", zorder=0)
    else:
        ax.fill_between(x, y, color="#E4E9EF")
    ax.plot(x, y, color="#34495E", linewidth=2)
    ax.axhline(0, color="#526275", linewidth=1)
    ax.axvline(0, color="#9CA8B5", linewidth=1, linestyle="--")
    levels = []
    for row in sorted(positioned, key=lambda item: item["signed_position"]):
        position = row["signed_position"]
        level = 0
        while level < len(levels) and any(abs(position - previous) < extent * 0.11 for previous in levels[level]):
            level += 1
        if level == len(levels):
            levels.append([])
        levels[level].append(position)
        yy = 0.035 + level * 0.10
        ax.scatter(position, yy, s=330, color=COLOURS[row["assessment"]], edgecolor="white", linewidth=1, zorder=5)
        ax.text(position, yy, str(row["sensor_id"]), ha="center", va="center", color="white", weight="bold", zorder=6)
    ax.text(0, 1.07, "Own benchmark reference", ha="center", color="#34495E", fontsize=11)
    ax.text(-extent * 0.65, 0.73, "LOWER MEAN\nthan own benchmark", ha="center", color="#34495E", fontsize=11)
    ax.text(extent * 0.65, 0.73, "HIGHER MEAN\nthan own benchmark", ha="center", color="#34495E", fontsize=11)
    ax.set_xlim(-extent, extent)
    ax.set_ylim(-0.12, max(1.22, 0.18 + len(levels) * 0.1))
    ax.set_yticks([])
    ax.set_xlabel("Signed four-metric deviation index  •  distance is not a Z-score", labelpad=8)
    for side in ("top", "left", "right"):
        ax.spines[side].set_visible(False)
    start, end = metadata["current_start"][:10], metadata["current_end"][:10]
    fig.suptitle(
        f"Equipment deviation from benchmark\n{metadata['measurement'].title()} · {start} to {end} (end excluded)",
        fontsize=18, weight="bold", color="#182A3B",
    )
    if bands["available"]:
        handles = [Patch(color=COLOURS[name], label=label) for name, label in [
            ("Typical", f"Typical < {warning:.2f}"), ("Warning", f"Warning {warning:.2f}–{alert:.2f}"),
            ("Large deviation", f"Large deviation ≥ {alert:.2f}"),
        ]]
        ax.legend(handles=handles, loc="upper right", frameon=False, fontsize=9)
    table_ax = fig.add_subplot(grid[1])
    table_ax.axis("off")
    table_rows = []
    for row in results:
        name = row["channel_name"].split(" (")[0]
        if name.startswith(("A - ", "B - ")):
            name = name[4:]
        magnitude = "—" if row["deviation_score"] is None else f"{row['deviation_score']:.3f}"
        shift = "—" if row["mean_shift"] is None else f"{row['mean_shift']:+.4f}"
        table_rows.append([str(row["sensor_id"]), name, magnitude, shift, row["direction"], row["assessment"]])
    if not table_rows:
        table_rows = [["—", "No sensor identities found", "—", "—", "Unavailable", "Not assessed"]]
    unit = "°C" if metadata["measurement"] == "temperature" else "%RH"
    table = table_ax.table(cellText=table_rows,
                          colLabels=["ID", "Sensor", "Deviation", f"Mean shift ({unit})", "Side", "Assessment"],
                          colWidths=[0.04, 0.30, 0.12, 0.15, 0.17, 0.22], cellLoc="left", loc="upper center")
    table.auto_set_font_size(False)
    table.set_fontsize(10)
    table.scale(1, 1.75)
    for (row_index, column), cell in table.get_celld().items():
        cell.set_edgecolor("#DBE2E9")
        cell.set_facecolor("#EAF0F5" if row_index == 0 else "white")
        cell.set_text_props(color="#203448", weight="bold" if row_index == 0 else "normal")
        if row_index > 0 and results and column == 5:
            cell.set_text_props(color=COLOURS[results[row_index - 1]["assessment"]], weight="bold")
    unplaced = [str(row["sensor_id"]) for row in results if row["signed_position"] is None]
    footnote = (
        "Distance: capability 40% · outlier rate 30% · stability 15% · drift 15%. Side: mean reading change.\n"
        "Illustrative bell; historical reference bands are estimated, not validated equipment-failure limits.\n"
        "A positive or negative side alone does not establish a statistically significant mean shift."
    )
    if unplaced:
        footnote += "\nNo directional marker: IDs " + ", ".join(unplaced) + "; see the table and report reasons."
    notes_ax = fig.add_subplot(grid[2])
    notes_ax.axis("off")
    notes_ax.text(0, 0.95, footnote, transform=notes_ax.transAxes, fontsize=9, color="#526275", va="top")
    fig.savefig(output_path, dpi=180, facecolor=fig.get_facecolor())
    fig.savefig(Path(output_path).with_suffix(".svg"), facecolor=fig.get_facecolor())
    plt.close(fig)


def export_report(report, output_dir):
    """Preserve previous runs; export numerical evidence and a standalone PNG/SVG."""
    run_dir = Path(output_dir) / datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    run_dir.mkdir(parents=True, exist_ok=False)
    for name, fields, rows in [
        ("sensor_deviation_scores.csv", SCORE_FIELDS, report["results"]),
        ("metric_contributions.csv", DETAIL_FIELDS, report["metric_contributions"]),
        ("window_metrics.csv", WINDOW_FIELDS, report["window_metrics"]),
    ]:
        with (run_dir / name).open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=fields)
            writer.writeheader()
            for row in rows:
                writer.writerow({
                    key: "; ".join(value) if isinstance(value, list) else value for key, value in row.items()
                })
    (run_dir / "deviation_report.json").write_text(
        json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8"
    )
    plot_two_tailed_chart(
        report["results"], report["reference_bands"], report["metadata"], run_dir / "two_tailed_bell_curve.png"
    )
    return run_dir


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--as-of", default="2026-08-31", help="Exclusive UTC current-period end")
    parser.add_argument("--config", type=Path, default=prep.REPO_ROOT / "health_config.json")
    parser.add_argument("--channel", action="append", help="Exact database name; repeat for several; omit for all")
    parser.add_argument("--measurement", choices=prep.MEASUREMENTS, default="temperature")
    parser.add_argument("--min-benchmark-windows", type=int, default=20)
    parser.add_argument("--direction-tolerance", type=float, default=0.0, help="Neutral shift in measurement units")
    parser.add_argument("--warning-quantile", type=float, default=0.95)
    parser.add_argument("--alert-quantile", type=float, default=0.99)
    parser.add_argument("--output-dir", type=Path, default=prep.REPO_ROOT / "outputs" / "sensor_deviation")
    args = parser.parse_args(argv)
    settings = json.loads(args.config.read_text(encoding="utf-8"))
    quality = prep.load_quality_settings(args.config)
    specs = prep.load_spec_limits(args.config)
    if settings.get("source_timezone", "UTC") != "UTC":
        raise ValueError("This practice workflow requires UTC database timestamps")
    max_gap = settings.get("max_gap_minutes", 3)
    prep.fill_short_gaps([], max_gap)
    if args.min_benchmark_windows < 4:
        raise ValueError("Require at least four historical windows")
    if not math.isfinite(args.direction_tolerance) or args.direction_tolerance < 0:
        raise ValueError("Direction tolerance must be finite and nonnegative")
    calibrate_reference_bands([], args.warning_quantile, args.alert_quantile)
    periods, metadata = build_periods(args.as_of, settings.get("current_days", 7), settings.get("benchmark_months", 6))
    if len(periods) - 1 < args.min_benchmark_windows:
        raise ValueError("The date range contains fewer complete benchmark windows than required")
    metadata.update(measurement=args.measurement, weights=WEIGHTS, direction_tolerance=args.direction_tolerance,
                    min_benchmark_windows=args.min_benchmark_windows, source="sensor.sensor_readings_with_ah",
                    source_timezone="UTC", quality_settings=quality, spec_limits=specs, max_gap_minutes=max_gap)
    print(f"Benchmark: {len(periods) - 1} complete windows; leading partial days excluded: "
          f"{metadata['excluded_leading_partial_days']:g}", flush=True)
    engine = prep.create_db_engine()
    window_rows, audits = [], []
    try:
        channels = discover_channels(engine, periods[0]["start"], periods[-1]["end"], args.channel)
        metadata["channels"] = channels
        print(f"Reading {len(channels)} sensor(s); one SELECT streamed across all periods...", flush=True)
        stream = stream_readings(engine, periods[0]["start"], periods[-1]["end"], channels if args.channel else None)
        try:
            for period, raw_rows in split_into_periods(stream, periods):
                rows, audit = process_period(raw_rows, period, channels, quality, specs, max_gap, args.measurement)
                window_rows.extend(rows)
                audits.append(audit)
                print(f"{period['period']} {period['window_number']:02d}: {len(raw_rows):,} input rows; "
                      f"{sum(row['metrics_status'] == 'calculated' for row in rows)}/{len(channels)} metric sets valid",
                      flush=True)
        finally:
            stream.close()
    finally:
        engine.dispose()
    models, calibration = build_benchmark_models(window_rows, args.min_benchmark_windows)
    bands = calibrate_reference_bands(calibration, args.warning_quantile, args.alert_quantile)
    results, contributions = compare_current_sensors(window_rows, models, bands, args.direction_tolerance)
    report = {"metadata": metadata, "results": results, "metric_contributions": contributions,
              "benchmark_models": models, "reference_bands": bands, "calibration_distances": calibration,
              "window_metrics": window_rows, "extraction_audits": audits,
              "result_counts": dict(Counter(row["assessment"] for row in results))}
    run_dir = export_report(report, args.output_dir)
    print(f"Output: {run_dir}")
    for row in results:
        score = "unavailable" if row["deviation_score"] is None else f"{row['deviation_score']:.4f}"
        print(f"{row['sensor_id']}. {row['channel_name']}: {score}; {row['direction']}; {row['assessment']}")
    return 0 if any(row["deviation_score"] is not None for row in results) else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except SQLAlchemyError:
        raise SystemExit("MySQL read failed. Check database access and .env; credentials are not logged.") from None
    except (ValueError, OSError) as error:
        raise SystemExit(str(error)) from None
