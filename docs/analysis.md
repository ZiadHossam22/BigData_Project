# Project Analysis and Task Notes

One section per task: status, results, review comments and team comments.
Finished tasks also have **Demo questions** to review before the live demo.
Add your notes under **Team comments** as `- (name, date) comment`.

_Last updated: 2027-01-01_

## Status overview

| Task | Status |
|---|---|
| A1 Ingestion and data quality | Working on full data, see open points |
| A2 Station net flow | Working on full data, see open points |
| A3 Hourly demand profile | Working on full data |
| A4 Route ranking | Working on full data |
| A5 Electric vs. classic | Working on full data |
| A6 Result storage | Done for A2 to A5 |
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
| Distinct start stations (cleaned data) | 2,175 |
| ID of the #1 drain station (A2) | 6847.02 (Broadway & W 56 St) |
| Busiest route and trip count (A4) | 6876.04 -> 6876.04 (Central Park S & 6 Ave, round trip), 8,811 trips |
| 90th-percentile duration, electric, members (A5) | 21.35 minutes |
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
6. **Some stations have two IDs.** 97 IDs lost their trailing zero (`5379.1` is `5379.10`) and 4 have an extra underscore (`5303.06_`). About 350,000 arrivals and 89,000 departures use the short form. This breaks any grouping by station (A2, A4, B2, B3, Part C). The repair is now in A1 (`clean_station_id`), and the rerun confirmed that no badly written IDs are left in the cleaned data. Row counts did not change; distinct start stations went from 2,273 to 2,175. `station_net_flow.py` relies on it: A2 gave identical results without its own copy of the repair. The stream producer needs the same rule.

**Demo questions**

- **Why define the schema instead of using `inferSchema`?** Spark would need an extra pass over the data to guess the types, and it could guess wrong. For example, it could read station ID `5379.10` as the number 5379.1.
- **Why save as Parquet instead of CSV?** Parquet is compressed, stores the column types, and lets Spark read only the columns it needs.
- **Why partition by date?** Each day gets its own folder, so a query for one day or one week skips all the others.
- **Why did the missing-coordinates rule remove 0 rows?** The rules run in order. Those trips had already been removed by the earlier rules.
- **What is the Haversine distance?** The shortest distance between two points on the Earth's surface. It is not the route the rider took, so the real distance is usually longer.
- **Why is the job slow?** Spark is lazy: it only works when it reaches an action such as `count()` or `write`. The script has many counts, and almost every one reads the CSV files again.
- **How would you change the speed limit to 30 km/h?** Change the `> 40` in `excessive_speed` and `max_speed_kmh` in the report, then rerun the job.

**Team comments**

-

### A2. Station net flow

**Code:** `src/batch/station_net_flow.py`
**Output:** `/citibike/results/station_net_flow_daily`, `top_drain_stations` and `top_fill_stations`, with CSV copies of the two Top 10 tables in `outputs/`

Averages are over each station's active days (days with at least one departure or arrival).

| # | Drain station | Avg/day | Fill station | Avg/day |
|---|---|---|---|---|
| 1 | 6847.02 Broadway & W 56 St | -10.726 | 5730.08 Greenwich St & W Houston St | +9.014 |
| 2 | 3919.07 Eastern Pkwy & Franklin Ave (NE Corner) | -8.886 | 5470.10 Greenwich St & Hubert St | +4.816 |
| 3 | 3928.08 Eastern Pkwy & Washington Ave | -8.722 | 4936.01 Front St & Washington St | +4.751 |
| 4 | 6890.06 W 50 St & 10 Ave | -8.350 | 5411.08 Driggs Ave & N 9 St | +4.723 |
| 5 | 6920.05 W 54 St & 9 Ave | -8.274 | 5125.03 S 5 Pl & S 5 St | +4.505 |
| 6 | 6747.06 W 49 St & 8 Ave | -8.259 | 5703.13 Ave A & E 11 St | +4.472 |
| 7 | 4010.01 Plaza St East & Flatbush Ave | -8.213 | 4993.13 Old Slip & South St | +4.408 |
| 8 | 6955.01 W 56 St & 10 Ave | -7.929 | 6708.04 Broadway & W 48 St | +4.074 |
| 9 | 4125.13 Park Pl & Carlton Ave (14 active days) | -7.714 | 5024.10 Water St & Fletcher St | +3.774 |
| 10 | 7014.12 Broadway & W 61 St | -7.488 | 5569.06 W Broadway & Spring St | +3.604 |

**Checks:** 2,251 stations and 450,920 station-days. Departures and arrivals both equal the 25,035,415 cleaned trips, and total net flow is 0.

**Insights**

- Six of the ten drain stations are in Midtown West, between W 49 St and W 61 St.
- Imbalance is small compared with traffic: the #1 drain station loses about 11 bikes a day out of about 122 departures.
- The first run, before the station IDs were repaired, listed eight of the same stations as both drain and fill (A1 point 6).

**Review comments**

- Count departures by start date and arrivals by **end** date. The existing `trip_date` column is the start date. 99,768 cleaned trips end on a different date than they started.
- Use a full outer join on station and date, and replace missing counts with 0.
- The average uses active days only. Averaging over all days would lower the ranking of stations that were open for a short time.
- `4125.13` is in the drain list with only 14 active days. Decide whether to require a minimum number of active days.

**Demo questions**

- **Why a full outer join?** Some stations have only departures or only arrivals on a given day. An inner join would drop those days.
- **Why use the end date for arrivals?** A trip can start before midnight and end after it. The bike arrives on the second day.
- **How do you know it is right?** Every trip leaves one station and arrives at one, so both totals must equal 25,035,415 and net flow must be 0.
- **Is that check enough?** No. Our first run passed it and was still wrong: eight stations appeared as both drain and fill, because their IDs were written in two ways (`5379.10` and `5379.1`). The totals could not show this, because no trips were lost, only assigned to the wrong ID.
- **Why average over active days?** A station that opened in June should not be diluted by the months before it existed. The downside is that a station with few active days can enter the Top 10, like `4125.13` with 14 days.
- **What would the operator do with this?** Move bikes from fill stations to drain stations.
- **How would you show the Top 5, or only July?** Add `--top-n 5`, or `--start-date 2025-07-01 --end-date 2025-07-31`, to the command. This overwrites the saved results, so run it again without options afterwards.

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

**Demo questions**

- **What does `pivot()` do?** It turns the values of `member_casual` into columns, so member and casual counts sit side by side for each hour.
- **Why pass the list `["casual", "member"]` to `pivot()`?** Without it, Spark runs an extra job to find the values first.
- **How is the peak hour found?** `row_number()` ranks the hours by trip count inside each day type and rider group, and we keep rank 1. If two hours tie, the earlier one wins.
- **Why build a table of all 24 hours first?** So that an hour with no trips still appears, with a count of 0.
- **Why do members have two weekday peaks?** 08:00 and 17:00 fit travel to and from work. The data shows the times, not the reason, so this is our interpretation.

**Team comments**

-

### A4. Route ranking

**Code:** `src/batch/route_ranking.py`
**Output:** `/citibike/results/top_routes` (20 rows) and `/citibike/results/top_destinations` (50 stations x 3 = 150 rows), with CSV copies in `outputs/`

Round trips (same start and end station) count as routes and are marked in `is_round_trip`.

| # | Start | End | Trips |
|---|---|---|---|
| 1 | 6876.04 Central Park S & 6 Ave | same station | 8,811 |
| 2 | 6912.01 7 Ave & Central Park South | same station | 8,082 |
| 3 | 6599.01 Roosevelt Island Tramway | same station | 4,446 |
| 4 | 6839.15 Central Park S & Grand Army Plaza | same station | 4,036 |
| 5 | 6104.01 55 Ave & Center Blvd | 6170.02 Vernon Blvd & 50 Ave | 3,941 |
| 6 | 5944.01 Franklin St & Dupont St | 6170.09 Jackson Ave & 49 Ave | 3,833 |
| 7 | 6170.09 Jackson Ave & 49 Ave | 5944.01 Franklin St & Dupont St | 3,750 |
| 8 | 5374.01 Norfolk St & Broome St | 5294.04 Henry St & Grand St | 3,669 |
| 9 | 6170.02 Vernon Blvd & 50 Ave | 6104.01 55 Ave & Center Blvd | 3,589 |
| 10 | 5294.04 Henry St & Grand St | 5374.01 Norfolk St & Broome St | 3,493 |

The full Top 20 and the Top 3 destinations are in the CSV files. The busiest start station is 6140.05 (W 21 St & 6 Ave) with 91,394 departures; its top destination is 6266.06 (9 Ave & W 22 St) with 3,242 trips.

**Checks:** the 1,268,771 routes add up to the 25,035,415 cleaned trips. A second calculation without window functions gave the same 20 routes and the same 150 destinations.

**Insights**

- Round trips are only 2% of all trips (503,912), but they take the first four places and 7 of the Top 20. Most of them start beside Central Park, which suggests leisure rides.
- Several popular routes appear in both directions, such as Franklin St & Dupont St and Jackson Ave & 49 Ave.
- Demand is very spread out: even the #1 route has only about 42 trips a day.

**Review comments**

- Routes are grouped by station ID, and names are added afterwards. Grouping by name can split a station if its name changed.

**Demo questions**

- **Why use a window function for the Top 3 destinations?** We need a separate ranking inside each start station. `partitionBy` creates the groups, and `row_number()` starts again from 1 in each one.
- **How is a window different from `groupBy`?** `groupBy` returns one row per group. A window keeps every row and adds the rank next to it, so we still know which destination it is.
- **Why `row_number()` and not `rank()`?** `row_number()` never repeats a number, so each station gets exactly 3 rows. `rank()` gives equal counts the same rank and could return more.
- **What happens with ties?** The station ID is the tie-breaker, so every run gives the same result.
- **Why does the code use `cache()`?** Several steps use the route counts. Without it, Spark would count the 25 million trips again for each step.
- **Why use `broadcast()`?** The table of 50 stations is tiny, so copying it to each executor is cheaper than shuffling the large table.
- **Why are round trips included?** The requirements do not exclude them. To compare, add `--exclude-round-trips`.
- **How would you show the Top 5 destinations of the 10 busiest stations?** Add `--busiest-stations 10 --top-destinations 5`. This overwrites the saved results, so run it again without options afterwards, or use another `--output` and `--csv-output`.

**Team comments**

-

### A5. Electric vs. classic comparison

**Code:** `src/batch/bike_type_comparison.py`
**Output:** `/citibike/results/bike_type_comparison`, with a CSV copy in `outputs/`

| Bike | Rider | Trips | Mean duration (min) | Median duration (min) | 90th percentile (min) | Mean distance (km) |
|---|---|---|---|---|---|---|
| Classic | Casual | 1,066,360 | 22.32 | 15.22 | 39.45 | 1.899 |
| Classic | Member | 6,403,637 | 10.85 | 7.43 | 22.47 | 1.476 |
| Electric | Casual | 3,208,521 | 17.44 | 11.80 | 33.90 | 2.290 |
| Electric | Member | 14,356,897 | 10.81 | 8.25 | 21.35 | 2.154 |

**Checks:** the four groups add up to the 25,035,415 cleaned trips, and to the member and casual totals in A3. A second calculation with exact percentiles gave the same medians, and 90th percentiles within 0.02 minutes.

**Insights**

- Electric bikes make 70% of all trips: 69% of member trips and 75% of casual trips.
- Members ride electric bikes 46% farther than classic bikes (2.154 km against 1.476 km) in almost the same mean time (10.81 against 10.85 minutes).
- Casual riders take longer trips than members on both bike types. Their longest are on classic bikes, with a mean of 22.32 minutes.
- In every group the mean is well above the median, because a small number of very long trips pull it up.

**Review comments**

- Median and 90th percentile both use `percentile_approx` with accuracy 10000. State this in the report.
- Distance is a straight line between stations, so round trips count as about 0 km and lower the mean. The effect is largest for casual riders on classic bikes, where 6.8% are round trips: 1.899 km with them, 2.037 km without.

**Demo questions**

- **Why show both mean and median?** A few very long trips pull the mean up, but hardly change the median. The median describes a typical trip better.
- **What does the 90th percentile mean?** 90% of the trips are shorter than this value. For members on electric bikes it is 21.35 minutes.
- **Why `percentile_approx` and not an exact percentile?** An exact percentile has to keep track of all the different values in a group, which can need a lot of memory. The approximate one keeps a small summary. In our check the difference was at most 0.02 minutes.
- **What does the accuracy setting do?** A higher value gives a closer answer but uses more memory. We use 10000, which is also Spark's default.
- **How often does the script read the trips to build the table?** Once. All the measures are in one `agg()`. The final check then counts the trips separately.
- **Do electric bikes cause longer trips?** The data cannot prove that. Riders may choose an electric bike because they are going farther.
- **How would you show the 95th percentile?** Add `--percentile 0.95`. The column name changes to `p95_duration_min`. This overwrites the saved result, so run it again without options afterwards.

**Team comments**

-

### A6. Batch result storage

**Review comments**

- All result tables are saved, one folder each under `/citibike/results/`.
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
- [ ] Minimum number of active days for the A2 ranking
- [ ] Who owns each task
