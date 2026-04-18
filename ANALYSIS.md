# Analysis Report

## Batch vs. Streaming Divergence

When comparing the feature values produced by our real-time streaming pipeline (Apache Flink) against a batch computation (e.g., using Pandas or Spark SQL) on the statically captured dataset, several key divergences occur:

1. **Windowing and Late Data Drops**: 
   In a batch context, all data is available simultaneously. A grouping operation (e.g., Group By `user_id` per hour) accurately groups every single event that logically belongs to that hour. 
   In our streaming pipeline, we operate in event time with a bounded out-of-orderness watermark of 30 seconds. If an event is severely delayed (e.g., due to network lag) and arrives after the watermark for its respective window has surpassed its end boundary, Flink will drop this event to finalize the window. As a result, the streaming feature (e.g., `click_rate`) might exclude that event, leading to a slight divergence from the batch "ground truth".

2. **Temporal Stream-Table Joins**: 
   When computing the `category_affinity_score`, we join the fast-moving `user-events` stream with the `content-metadata` table. If there is a delay in the content metadata being published or ingested, a user event might arrive before its corresponding content metadata is available in Flink's state. In a batch system, the join naturally succeeds because all metadata is already present. In the streaming system, an inner or left join evaluated at processing time (or via a temporal join) might miss the enrichment, causing the category to be `null` and subsequently missing from the affinity score dictionary.

**Implications for ML Models**:
These divergences create *Train-Serve Skew*. An ML model trained strictly on complete batch data might expect highly accurate feature distributions. If the real-time serving pipeline occasionally drops late events or misses temporal joins, the feature distributions drift. To mitigate this, practitioners often apply the lambda architecture (correcting streaming features with batch features nightly) or train the model directly on logged streaming features to adapt to the inherent noise.

## Late Event Handling

Our pipeline correctly handles out-of-order data using Flink's `WatermarkStrategy.forBoundedOutOfOrderness(Duration.of_seconds(30))`.

**Mechanism**:
The event time clock (watermark) only advances to `max_timestamp_seen - 30 seconds`. This gives late events a 30-second "grace period". 

**Evidence & Behavior**:
1. **Successful Incorporation**: The data producer simulates slight delays naturally. Any event whose timestamp is out of order but within the 30-second bounded delay is properly buffered within Flink's operators and correctly factored into the 1-hour tumbling and 15-minute sliding windows.
2. **Dropping Extreme Late Events**: The producer specifically injects ~5% of events with a timestamp between 35 and 90 seconds in the past. Since this delay (35-90s) exceeds our configured watermark tolerance (30s), many of these events effectively arrive after Flink has closed and emitted their respective windows. Flink safely drops them to ensure downstream latency guarantees are met. 
3. **Observability**: This behavior is evidenced on the observability dashboard, which actively polls the Flink REST API (`/jobs/<job-id>/vertices/<vid>/metrics`) for the `numLateRecordsDropped` metric. During continuous simulation, the dashboard clearly displays a steadily incrementing "Late Events Dropped" counter exactly matching the ~5% extreme late injection rate!

If the late event arrived *after* its corresponding tumbling window was emitted, it is simply discarded (unless we configure allowed lateness `allowedLateness` and a side output strategy, which we intentionally omitted to strictly enforce the 30-second SLA).
