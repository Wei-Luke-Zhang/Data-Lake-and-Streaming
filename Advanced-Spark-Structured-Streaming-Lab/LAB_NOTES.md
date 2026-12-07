# Lab Notes: Time, State, and Data Quality

## Data-quality result

The original file contains 1,000 lines. Spark accepted 85 and routed 915 to the
invalid sink without stopping the stream.

| Classification | Records |
|---|---:|
| Valid | 85 |
| Missing device ID | 214 |
| Invalid temperature type | 208 |
| Malformed JSON | 193 |
| Missing temperature | 106 |
| Temperature outside -50 to 80 | 100 |
| Invalid country | 57 |
| Missing country | 37 |

Rejected sample:

```json
{"device_id":"sensor-47","event_time":"2025-12-17T12:31:07.062632","country":"FR"}
```

This event is rejected as `missing_temperature`. The invalid sink keeps both
that reason and the unchanged payload.

## Experiment A: tumbling windows

The two valid `sensor-24` events at `12:11:07.063602` and
`12:11:07.066033` both belong to the fixed interval `[12:10, 12:15)`, producing:

```json
{"window_start":"2025-12-17T12:10:00.000Z","window_end":"2025-12-17T12:15:00.000Z","device_id":"sensor-24","event_count":2}
```

Tumbling windows are half-open. A worked event exactly at `12:15:00` would go
to `[12:15, 12:20)`, not the preceding window. Tumbling windows suit nonoverlap
reporting periods such as five-minute device dashboards.

## Experiment B: sliding windows

An event at `12:11:07` contributes to five windows starting at `12:07`,
`12:08`, `12:09`, `12:10`, and `12:11`. Each window lasts five minutes. Since
the two `sensor-24` events are nearly simultaneous, each of these windows has a
count of two. One observed output is:

```json
{"window_start":"2025-12-17T12:07:00.000Z","window_end":"2025-12-17T12:12:00.000Z","device_id":"sensor-24","event_count":2}
```

Sliding windows suit rolling monitoring because one event affects several
overlapping views.

## Experiment C: session windows

The same two `sensor-24` events are less than one second apart, so a two-minute
gap joins them into one session:

```json
{"window_start":"2025-12-17T12:11:07.063Z","window_end":"2025-12-17T12:13:07.066Z","device_id":"sensor-24","event_count":2}
```

The previous valid event for that device is at `11:36:07`, so it remains a
separate session. Increasing the inactivity gap above 35 minutes would merge it
with the `12:11` activity. Sessions suit bursts whose boundaries depend on
device inactivity rather than the clock.

## Watermark and late data

The first clear out-of-order valid event is input line 43: `sensor-23` at
`12:06:07.063380`, which follows a valid event at `12:45:07.063373`. Both were
read in the same initial micro-batch, before the watermark advanced, so the
earlier event was accepted and appears in the `12:05-12:10` tumbling result.

The maximum valid event time was `13:29:07.066410`. After the batch, a
10-minute delay placed the watermark near `13:19:07.066410`. If the `12:06`
event arrived in a later micro-batch after that watermark had advanced, Spark
would treat it as too late for the stateful aggregations.

Append mode emits only state whose end time is behind the watermark. Therefore
the finite run emitted counts for 70 events in tumbling windows and 71 events
in closed sessions, rather than all 85 valid events. Recent state remained open
because its window or session end was later than the final watermark. Sliding
windows emitted 355 total event contributions because each accepted event can
belong to up to five overlapping windows.

## Comparison

| Window | Configuration | Observed groups | Summed counts | Suitable use |
|---|---|---:|---:|---|
| Tumbling | 5 minutes | 69 | 70 | Nonoverlapping periodic reports |
| Sliding | 5 minutes, 1-minute slide | 350 | 355 | Rolling alerts and trends |
| Session | 2-minute inactivity gap | 70 | 71 | Device activity bursts |
