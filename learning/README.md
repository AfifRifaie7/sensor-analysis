# MySQL preparation, quality gate, and raw metrics

Run from the repository root using the existing `.env` connection settings:

```sh
.venv/bin/python learning/extraction_cleaning_practice.py --start 2026-08-24 --end 2026-08-31
```

This reads **all sensors and all rows** within the selected period. The start is
included; the end is excluded. The example selects the seven days before
31 August 2026. Database timestamps are assumed to be **UTC**, consistent with
the current `health_config.json`. Change the dates for another reporting period.
Both boundaries must fall on whole minutes.

For the six-month benchmark, make a separate run with
`--start 2026-02-24 --end 2026-08-24`. Process the benchmark and current windows
separately so filling never borrows observations across their boundary. Each
invocation treats its selected date range as one period. The script currently
holds the selected records and minute grids in memory; choose bounded periods
that fit the available RAM.

Optional arguments:

- `--channel "EXACT DATABASE NAME"`: select one sensor.
- `--limit 100`: preview only; the saved summary explicitly marks this as a preview.
- `--max-gap-minutes 3`: fill bounded gaps of up to three missing minutes;
  accepts 0–3, where 0 disables filling.
- `--config PATH`: choose a JSON file containing quality settings and
  `spec_limits` for temperature and humidity; defaults to the repository's
  `health_config.json`. `--max-gap-minutes` still controls interpolation.
- `--output-dir PATH`: choose where to save results.

The script only issues a `SELECT` query. It never changes source database rows.
Importing the file does not connect to MySQL.

Preparation happens in this order:

1. Require a valid datetime, nonempty sensor name, and finite temperature.
2. Strip surrounding sensor-name whitespace and normalize timestamps to UTC.
3. Convert numeric values; invalid humidity remains missing. Finite temperatures
   outside specification limits remain available for subsequent analysis.
4. Remove exact duplicates across all four cleaned fields.
5. Average conflicting readings for the same sensor and exact timestamp. Ignore
   missing humidity when averaging; if every humidity value is missing, keep it
   missing. Different timestamps and sensors stay separate.
6. `regularize_readings()` averages cleaned values into one-minute bins for each
   sensor. A reading at `10:00:59` belongs to `10:00`. Include every minute in the
   selected period, even if no reading exists. A seven-day period has 10,080
   minutes per sensor.
7. `fill_short_gaps()` linearly interpolates complete runs of up to three missing
   minutes, separately for each sensor and measurement. For example,
   `[4, missing, missing, 7]` becomes `[4, 5, 6, 7]`. Four or more missing minutes
   stay entirely missing, as do gaps at either edge of the period. Observed
   minute averages are never changed.
8. `assess_quality()` checks each sensor and measurement independently. With
   the current project settings, eligibility requires all of the following:
   - At least **60 observed minute slots**, before interpolation.
   - At least **80% observed coverage** over the entire selected period, before
     interpolation. For seven days this requires at least 8,064 of 10,080 minutes.
   - At least **one adjacent pair of valid minutes**, after interpolation, so
     moving range can be calculated.
   - If `max_missing_run_minutes` is enabled, the longest remaining gap after
     interpolation must not exceed it. This includes leading/trailing gaps.
     The current setting is `null`, so the outage gate is disabled.
9. `calculate_metrics_for_sensors()` calculates the four raw metrics only for
   sensor/measurement pairs that passed quality. It uses the minute values after
   interpolation, with each sensor, measurement, and selected period kept separate.

The settings use `min_valid_observations`, `min_observed_coverage` (a fraction,
so `0.8` means 80%), and `max_missing_run_minutes` from the config file. Invalid
settings stop the run before connecting to MySQL. Thresholds are inclusive:
exactly 60 observations and exactly 80% coverage meet their respective checks.
Counts refer to minute slots, not the number of raw readings within a minute.

The raw metric functions use these formulas:

| Function | Calculation | Meaning / unit |
| --- | --- | --- |
| `calculate_capability()` | `min(USL - mean, mean - LSL) / (3 × sample SD)` | Centering and variation relative to configured limits; dimensionless |
| `calculate_outlier_rate()` | `100 × count(abs(value - mean) / sample SD > 3) / valid count` | Percentage of valid minute values beyond a strict absolute Z-score of 3 |
| `calculate_mean_moving_range()` | Mean of `abs(current - previous)` for valid values exactly one minute apart | Short-term variation; same unit as the measurement |
| `calculate_slope()` | `sum((t - mean(t)) × (value - mean(value))) / sum((t - mean(t))²)` with time in days | Signed drift in units/day |

Sample standard deviation divides the sum of squared deviations by `n - 1`
before taking the square root. Each period uses its own mean and SD. Configured
temperature limits currently are 2–8 °C; retained-humidity limits are 30–70 %RH.
Limits are read from configuration and are never inferred from the readings.
An outlier is defined relative to the period's mean and SD; it is not simply a
reading outside those engineering limits.

Missing values are excluded from capability and outlier statistics. Moving
range does not bridge missing slots. Drift uses actual elapsed days, preserving
the duration of outages. A negative slope means downward drift; positive means
upward drift. A constant signal has undefined capability, so it cannot proceed
to scoring even if its data quality passes. Negative capability values are
retained when the mean is outside the configured limits.

Each run saves a new directory under `outputs/extraction_cleaning/` containing:

- `cleaned_readings.csv`: datetime, channel_name, temperature, humidity.
- `minute_readings.csv`: one row per sensor per minute. For each measurement,
  `*_observed` holds the original minute average, the plain measurement column
  holds the value after filling, `*_reading_count` counts contributing cleaned
  readings, and `*_imputed` marks interpolated values. Missing values are blank.
- `quality_report.csv`: one row per sensor and measurement, with the selected
  period, counts, coverage, adjacent pairs, longest outage, applied thresholds,
  `quality_status` (PASS/FAIL), `eligible_for_scoring`, `scoring_status`, and all
  failure reasons. This contains temperature and retained-humidity assessments.
- `raw_metrics.csv`: one row per sensor and measurement with configured limits,
  valid minute count, all four raw metrics, quality status, `metrics_status`,
  `ready_for_scoring`, `scoring_status`, and failure reasons. `outlier_rate` is a
  percentage; `slope` is in units/day. Numbers are saved at full precision;
  terminal output is rounded for readability.
- `cleaning_summary.json`: period, filters, rejection reasons, duplicate and
  conflict counts, and row counts per sensor. `minute_preparation` also records
  expected, observed, interpolated, usable, and still-missing minute counts for
  each sensor/measurement, plus observed coverage and the longest remaining gap.
  `quality_gate` stores the applied settings, pass/fail totals by measurement,
  and complete quality results. `raw_metrics` records the applied specification
  limits, calculation totals, and full metric results. Every input row is
  accounted for. Coverage is calculated **before** filling.

PASS means eligible for metric calculation; its `scoring_status` is
`Pending metrics`. It does **not** mean Healthy. FAIL means `Not scored` with
no fabricated numerical score. Reasons are `insufficient_observations`,
`low_observed_coverage`, `no_adjacent_valid_pairs`, and `outage_too_long`.
A `--limit` preview also fails eligibility with `preview_only`, even if its
observed data meet the numeric thresholds. Failed sensors remain in exports.

The quality report records the preceding gate's outcome. The raw-metrics report
records the latest processing status: `calculated` means all four metrics are
available and the row is `Pending normalization`. `quality_failed` skips metric
calculation entirely. `undefined_metrics` preserves any computable metrics but
marks the row `Not scored`, with reasons such as `undefined_capability`.
Undefined values are blank in CSV and `null` in JSON, never fabricated zeros.

An empty or wholly rejected extraction still exports the summary and CSV files,
marks the run `no_usable_readings`, and exits with status 1. Sensors whose rows
were all rejected, or an explicitly selected sensor with no rows, retain a
fully missing minute grid. When no identity can be discovered or was selected,
the minute CSV has only its header. Database failures export nothing. Earlier
runs are preserved.

The process exit code and `run_status` describe successful data preparation,
not whether all sensors pass quality. Metric calculations use the quality
gate's `eligible_for_scoring`. Later normalization must use the raw-metrics
report's `ready_for_scoring`; a completed run can contain failed or undefined cases.

This entry point prepares **temperature analysis**; it does not preserve a row
whose temperature is invalid just because humidity is valid. The retained
humidity values are averaged and filled independently of temperature. It does
not yet normalize metrics, assign health scores, compare with a benchmark, or
draw the bell curve. Run each benchmark/current window independently.

Run the automated checks with:

```sh
.venv/bin/python -m pytest tests/test_extraction_cleaning_practice.py -q
```

## Four-metric deviation and the shared two-tailed chart

The complete workflow now has a separate entry point, which reuses the
preparation and raw-metric functions above:

```sh
.venv/bin/python learning/sensor_deviation_pipeline.py --as-of 2026-08-31
```

This reads **all available sensors from MySQL** and creates one temperature
result per sensor, then places the results on one shared chart. `--as-of` is the
exclusive UTC end of the current assessment. The example deliberately uses the
same historical reporting date as the learning notebook; supply another date
for a later assessment. Importing this module does not access the database.
The database operations are bounded, read-only SELECTs.

The steps are:

1. Build the current seven-day window and the preceding six calendar months.
2. Divide the historical period into complete, nonoverlapping seven-day windows
   anchored at the current period's start. For the example, the requested
   benchmark begins **24 February 2026**, but the complete windows cover
   **2 March–24 August 2026**: **25 historical weeks**. The six leading days are
   excluded and recorded. The current window is **24–31 August 2026**.
3. Stream the source records in timestamp order, holding one window at a time.
   Clean, average to minutes, fill bounded gaps, apply quality gates, and calculate
   all four metrics separately for each sensor and each window. Filling never
   crosses a window boundary. Failed windows remain in the report.
4. Fit each sensor's reference using its own valid historical windows. A minimum
   of **20** valid windows is required by default. For each metric, calculate the
   mean and sample standard deviation of its historical weekly values.
5. Compare the current metrics with those historical references, combine their
   deviations, and determine the side from the change in mean temperature.
6. Export each sensor's result, its four contributions, the window metrics and
   quality evidence, and the combined PNG/SVG chart.

For metric `j`, standardize its current value:

```text
d[j] = (current_metric[j] - historical_weekly_mean[j]) / historical_weekly_SD[j]

A = sqrt(0.40 × d[capability]²
       + 0.30 × d[outlier_rate]²
       + 0.15 × d[mean_moving_range]²
       + 0.15 × d[slope]²)
```

`A` is a nonnegative, dimensionless **deviation index**. It is not a 0–100 health
score. Squaring prevents opposite metric changes from cancelling. All four
metrics are required; an undefined metric or zero historical metric SD gives
`Not assessed` with a reason, rather than silently dropping or reweighting it.
The slope contribution compares **signed** current and historical slopes.

Direction is a separate calculation:

```text
mean_shift = current_mean_reading - mean_of_valid_historical_weekly_mean_readings

mean_shift < 0  → left,  chart position = -A
mean_shift > 0  → right, chart position = +A
mean_shift = 0  → neutral direction
```

Thus the left side means a lower current mean reading than that sensor's own
benchmark; the right means a higher mean reading. A falling current trend can
still be on the right if its mean remains above the benchmark. The **distance**
comes from the four metrics, not the number of degrees of temperature change.
Neutral results retain their deviation and assessment in the table but receive
no directional marker; a large deviation is never hidden at the centre.
The default uses the numerical sign, even for a tiny mean change; the table
therefore includes the mean change as well as the deviation index. A positive
or negative side alone does not establish a statistically significant shift.
Optionally use `--direction-tolerance 0.01` to treat changes within ±0.01 °C as
neutral. This is a display policy, not an estimate of sensor precision or a
test of statistical significance.

The common colour bands are estimated only from historical data. Each eligible
historical week is scored against the other weeks for that sensor, leaving the
week being scored out of its reference. Pool these dimensionless historical
distances across sensors; their **95th and 99th empirical percentiles** define
the default boundaries:

- **Typical:** distance below the 95th-percentile boundary.
- **Warning:** at or above that boundary, below the 99th-percentile boundary.
- **Large deviation:** at or above the 99th-percentile boundary.

The same distance boundaries apply on both sides. They are **historical
reference bands**, not validated equipment-failure limits or a guaranteed
false-alarm rate. There must be at least 20 usable historical calibration
distances and distinct positive boundaries; otherwise the assessment is
unavailable and the chart is grey. Current data never set their own reference
or colour bands. Selecting a different group of sensors can change the pooled
bands while leaving an individual sensor's deviation calculation unchanged.

The bell shape is illustrative: the combined index is **not a normal Z-score**,
and the curve is not fitted to sensor readings. The weights are design choices;
correlated metrics can overlap in what they measure. Six months also provides
limited evidence for extreme percentiles. Review reference periods and validate
thresholds against known operating events before using the colours for automatic
maintenance decisions. A large deviation can reflect an improvement, a change in
operating conditions, or a fault. A sensor that was consistently outside its
engineering limits during the benchmark can still look typical of its own past;
retain separate engineering-limit alarms. The metric-contribution report keeps
capability and the other diagnostics visible for this reason.

Each run writes a new folder under `outputs/sensor_deviation/` with:

- `two_tailed_bell_curve.png` and `.svg`: one shared chart, numbered markers and
  a table of all selected sensors, including any without a valid marker.
- `sensor_deviation_scores.csv`: deviation, signed position, current/benchmark
  means, mean shift, direction, assessment, and reasons.
- `metric_contributions.csv`: the four current metrics, historical means/SDs,
  standardized differences, weights, and squared contributions.
- `window_metrics.csv`: every historical/current sensor window, raw metrics,
  observed/interpolated minute counts, coverage, gaps, and quality failures.
- `deviation_report.json`: all the above evidence plus settings, time boundaries,
  cleaning audits, fitted references, and historical calibration distances.

Useful options include `--channel "EXACT DATABASE NAME"` (repeat for several),
`--direction-tolerance 0.01`, `--min-benchmark-windows 20`, `--warning-quantile 0.95`,
`--alert-quantile 0.99`, `--config PATH`, and `--output-dir PATH`. The period lengths,
specification limits and quality gates come from `health_config.json`. The old
0–100 normalization targets are not used by this deviation calculation.
`--measurement humidity` uses the retained humidity data with its own metric
references, but still inherits the preparation rule that rejects rows with
invalid temperature. Temperature is the default and intended primary workflow.

Exit status is zero when at least one sensor has a calculable deviation; it
does not mean all sensors pass quality or that reference bands are available.
Every failed or direction-neutral sensor remains visible in the report.

Run the checks for both stages with:

```sh
.venv/bin/python -m pytest tests/test_extraction_cleaning_practice.py tests/test_sensor_deviation_pipeline.py -q
```
