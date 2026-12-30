# Project Analysis and Task Notes

One section per task: status, results, review comments and team comments.
Add your notes under **Team comments** as `- (name, date) comment`.

_Last updated: 2026-12-30_

## Status overview

| Task | Status |
|---|---|
| A1 Ingestion and data quality | Working on full data, see open points |
| A2 Station net flow | Not started |
| A3 Hourly demand profile | Working on full data |
| A4 Route ranking | Not started |
| A5 Electric vs. classic | Not started |
| A6 Result storage | Done for A3 only |
| B1 Replay producer | Not started |
| B2 Sliding-window demand | Not started |
| B3 Running-empty alert | Not started |
| B4 Overdue-trip detection | Not started |
| B5 Stream result storage | Not started |
| C Reconciliation | Not started |

## Results fingerprint

| Metric | Value |
|---|---|
| Raw bytes loaded into HDFS | 4,903,092,709 |
| Raw rows loaded | 25,121,550 |
| Rows remaining after cleaning (A1) | 25,035,415 |
| Distinct start stations (cleaned data) | 2,273 |
| ID of the #1 drain station (A2) | TODO |
| Busiest route and trip count (A4) | TODO |
| 90th-percentile duration, electric, members (A5) | TODO |
| Replay week and number of events sent (B1) | TODO |
| Total DRAIN ALERTs (B3) | TODO |
| Total OVERDUE TRIP alerts (B4) | TODO |
| Reconciliation day and % exact match (C) | TODO |

## Part A: Batch layer

### A1. Ingestion and data quality

**Code:** `src/batch/spark_batch_processing.py`
**Output:** `/citibike/cleaned/trips` (Parquet, partitioned by `trip_date`)

Rules are applied in this order, so a row that breaks several rules is counted as removed only once.

| Rule | Rows matching | Rows removed at this step |
|---|---|---|
| Duration < 1 min or > 24 h | 5,147 | 5,147 |
| Missing station ID | 85,976 | 80,962 |
| Missing coordinates | 85,847 | 0 |
| Speed > 40 km/h | 85,873 (wrong, see point 1) | 26 |
| **Total removed** | | **86,135 (0.34%)** |

**Review comments**

1. **The "rows matching" count for speed is wrong.** `F.least(haversine_a, 1.0)` ignores nulls, so a trip with missing coordinates gets a distance of 20,015 km instead of null. This matches the numbers: 85,873 = 85,847 + 26. The cleaned data is not affected, because the missing-coordinates rule removes those rows first. Fix: compute the distance only when all four coordinates are present.
2. **182 trips started on 2024-12-31.** They come from the January file and are in the cleaned data. Decide whether to keep them, and state the choice in the report.
3. **The job is slow (nearly 30 minutes).** It re-reads the raw CSV for almost every count. Computing all the rule counts in one aggregation should be much faster. This matters for the live demo.
4. **Paths and thresholds are hard-coded.** The requirements ask for configurable parameters.
5. **Duration ignores milliseconds.** Timestamps are cut to whole seconds before subtracting, so trips very close to the 1-minute limit can fall on the wrong side of it.

**Team comments**

-

### A2. Station net flow

**Review comments**

- Count departures by start date and arrivals by **end** date. The existing `trip_date` column is the start date. 99,768 cleaned trips end on a different date than they started.
- Use a full outer join on station and date, and replace missing counts with 0.
- Decide how to average: over all days, or only days when the station was active. This can change the Top 10.

**Team comments**

-

### A3. Hourly demand profile

**Output:** `/citibike/results/hourly_demand_profile` and `/citibike/results/hourly_demand_peak_hours`, with CSV copies in `outputs/`

| Day type | Rider | Peak hour | Trips in that hour |
|---|---|---|---|
| Weekday | Member | 17:00 | 1,590,036 |
| Weekday | Casual | 17:00 | 259,993 |
| Weekend | Member | 15:00 | 378,616 |
| Weekend | Casual | 15:00 | 127,657 |

**Insights**

- Members make 20,760,534 trips (82.9%) and casual riders 4,274,881 (17.1%).
- Weekday member demand has two peaks, 08:00 (1,309,996) and 17:00 (1,590,036), which fits commuting.
- Weekend demand has one broad afternoon peak.

**Review comments**

- The counts are totals over seven months. There are more weekdays than weekend days, so use trips per day when comparing their volumes.
- Public holidays that fall on a weekday count as weekdays.

**Team comments**

-

### A4. Route ranking

**Review comments**

- Group by station ID, and add the names afterwards for display. Grouping by name can split a station if its name changed.
- Decide whether round trips (same start and end station) count as routes, and state it in the report.
- Add a tie-breaker to the `row_number()` ordering so that every run gives the same ranking.

**Team comments**

-

### A5. Electric vs. classic comparison

**Review comments**

- Median and 90th percentile can both come from `percentile_approx`. State the accuracy setting used.
- Distance is a straight line between stations, so round trips have a distance of 0 and lower the mean.

**Team comments**

-

### A6. Batch result storage

**Review comments**

- Still needed: net flow, routes and bike-type tables, one folder each under `/citibike/results/`.
- `outputs/` and `*.csv` are ignored by git, so the CSV copies must be shared another way and added to the final ZIP.

**Team comments**

-

## Part B: Stream layer

### B1. Event replay producer

**Review comments**

- Agree on the replay week and the JSON format first, because every other stream task depends on them.
- Decide whether to replay raw or cleaned trips. Cleaned trips make Part C easier to match.
- Sort all START and END events together by event time, not trip by trip.
- Use New York time, as in Spark.

**Team comments**

-

### B2. Sliding-window station demand

**Review comments**

- Save the count for **every** station, not only the Top 5. Part C needs all of them.
- Kafka partitions with no events can hold back the watermark, so configure idleness.
- Make the window size, slide and watermark delay parameters.

**Team comments**

-

### B3. Running-empty alert

**Review comments**

- Old events must leave the 30-minute total even when no new event arrives, so use timers.
- Keep an "already alerted" flag in state, and reset it only when net flow is back to 0 or more.

**Team comments**

-

### B4. Overdue-trip detection

**Review comments**

- Events are keyed by `station_id` in Kafka, so a trip's END can reach Flink before its START. The state must handle both orders.
- Timers fire only when event time moves forward, so the end of the replay needs a final watermark or a later event.
- Sanity check: 35,337 cleaned trips over the seven months last more than 120 minutes. The number of alerts for the replay week can be compared with the Spark count for the same week.

**Team comments**

-

### B5. Stream result storage

**Review comments**

- Use the topics `station_demand` and `bike_alerts`. A print sink alone is not accepted.

**Team comments**

-

## Part C: Batch-stream reconciliation

**Review comments**

- The 15-minute windows overlap, so add up only every third window. Adding all of them counts each trip three times.
- Compare departures by start time in both layers, using the same day boundaries and time zone.
- Expected causes of differences: late events, removed invalid rows, and windows at the edges of the day.

**Team comments**

-

## Open decisions for the team

- [ ] Keep or remove the 182 trips from 2024-12-31
- [ ] Replay week and reconciliation day
- [ ] Event JSON format
- [ ] Replay raw or cleaned trips
- [ ] One shared config file for paths, thresholds and windows
- [ ] Who owns each task
