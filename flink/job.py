import os
import json
import datetime
from typing import Iterable

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment, EnvironmentSettings
from pyflink.common.typeinfo import Types
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy, TimestampAssigner
from pyflink.common.time import Duration, Time
from pyflink.datastream.window import TumblingEventTimeWindows, SlidingEventTimeWindows
from pyflink.datastream.functions import AggregateFunction, ProcessWindowFunction
from pyflink.common import Row

KAFKA_BROKERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')

def parse_event(value):
    try:
        event = json.loads(value)
        user_id = event.get("user_id", "")
        content_id = event.get("content_id", "")
        event_type = event.get("event_type", "")
        dwell_time_ms = event.get("dwell_time_ms", 0)
        
        ts_str = event.get("timestamp", "").replace("Z", "")
        if ts_str:
            dt = datetime.datetime.strptime(ts_str, "%Y-%m-%dT%H:%M:%S")
            ts_ms = int(dt.timestamp() * 1000)
        else:
            ts_ms = 0
            
        return Row(user_id=user_id, content_id=content_id, event_type=event_type, dwell_time_ms=dwell_time_ms, timestamp=ts_ms)
    except Exception as e:
        return Row(user_id="", content_id="", event_type="", dwell_time_ms=0, timestamp=0)

class EventTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return value['timestamp']

class EnrichedTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return value['timestamp']

# User Features
class UserStatsAggregator(AggregateFunction):
    def create_accumulator(self):
        return [0, 0, 0] # clicks, total, dwell_time

    def add(self, value, accumulator):
        acc = list(accumulator)
        if value['event_type'] == 'click':
            acc[0] += 1
        acc[1] += 1
        acc[2] += value['dwell_time_ms']
        return acc

    def get_result(self, accumulator):
        return accumulator

    def merge(self, a, b):
        return [a[0] + b[0], a[1] + b[1], a[2] + b[2]]

class UserStatsProcessWindowFunction(ProcessWindowFunction):
    def process(self, key, context: ProcessWindowFunction.Context, elements: Iterable[list]):
        res = list(elements)[0]
        clicks = res[0]
        total = res[1]
        sum_dwell = res[2]
        
        click_rate = clicks / total if total > 0 else 0.0
        avg_dwell = sum_dwell / total if total > 0 else 0.0
        
        computed_at = datetime.datetime.utcnow().replace(microsecond=0).isoformat() + "Z"
        yield Row(entity_id=f"{key}:click_rate", feature_name="click_rate", feature_value=str(click_rate), computed_at=computed_at)
        yield Row(entity_id=f"{key}:avg_dwell_time", feature_name="avg_dwell_time", feature_value=str(avg_dwell), computed_at=computed_at)

# Content Features
class ContentStatsAggregator(AggregateFunction):
    def create_accumulator(self):
        return [0, 0]

    def add(self, value, accumulator):
        acc = list(accumulator)
        if value['event_type'] in ('like', 'share'):
            acc[0] += 1
        elif value['event_type'] == 'view':
            acc[1] += 1
        return acc

    def get_result(self, accumulator):
        return accumulator

    def merge(self, a, b):
        return [a[0] + b[0], a[1] + b[1]]

class ContentStatsProcessWindowFunction(ProcessWindowFunction):
    def process(self, key, context, elements):
        res = list(elements)[0]
        ls_count = res[0]
        v_count = res[1]
        eng_rate = ls_count / v_count if v_count > 0 else 0.0
        computed_at = datetime.datetime.utcnow().replace(microsecond=0).isoformat() + "Z"
        yield Row(entity_id=f"{key}:engagement_rate", feature_name="engagement_rate", feature_value=str(eng_rate), computed_at=computed_at)

# Affinity Features
class CategoryAffinityAggregator(AggregateFunction):
    def create_accumulator(self):
        return {}
    def add(self, value, accumulator):
        cat = value['category']
        if cat:
            accumulator[cat] = accumulator.get(cat, 0) + 1
        return accumulator
    def get_result(self, accumulator):
        return accumulator
    def merge(self, a, b):
        res = dict(a)
        for k, v in b.items():
            res[k] = res.get(k, 0) + v
        return res

class CategoryAffinityProcessWindowFunction(ProcessWindowFunction):
    def process(self, key, context, elements):
        res = list(elements)[0]
        if not res:
            return
        score_json = json.dumps(res)
        computed_at = datetime.datetime.utcnow().replace(microsecond=0).isoformat() + "Z"
        yield Row(entity_id=f"{key}:category_affinity_score", feature_name="category_affinity_score", feature_value=score_json, computed_at=computed_at)


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    
    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(stream_execution_environment=env, environment_settings=settings)

    # 1. Base Stream
    kafka_consumer = FlinkKafkaConsumer(
        topics='user-events',
        deserialization_schema=SimpleStringSchema(),
        properties={'bootstrap.servers': KAFKA_BROKERS, 'group.id': 'flink-job-group'}
    )
    kafka_consumer.set_start_from_latest()
    
    raw_stream = env.add_source(kafka_consumer)
    
    event_type_info = Types.ROW_NAMED(
        ['user_id', 'content_id', 'event_type', 'dwell_time_ms', 'timestamp'],
        [Types.STRING(), Types.STRING(), Types.STRING(), Types.INT(), Types.LONG()]
    )
    
    parsed_stream = raw_stream.map(parse_event, output_type=event_type_info)
    
    wm_strategy = WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(30)) \
        .with_timestamp_assigner(EventTimestampAssigner())
        
    stream_with_wm = parsed_stream.assign_timestamps_and_watermarks(wm_strategy)

    feature_type_info = Types.ROW_NAMED(
        ['entity_id', 'feature_name', 'feature_value', 'computed_at'],
        [Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING()]
    )

    # 2. User Features (1-hour tumbling)
    user_features = stream_with_wm \
        .key_by(lambda r: r['user_id']) \
        .window(TumblingEventTimeWindows.of(Time.hours(1))) \
        .aggregate(UserStatsAggregator(), UserStatsProcessWindowFunction(),
                   accumulator_type=Types.PICKLED_BYTE_ARRAY(),
                   output_type=feature_type_info)

    # 3. Content Features (15-min sliding, 5-min slide)
    content_features = stream_with_wm \
        .key_by(lambda r: r['content_id']) \
        .window(SlidingEventTimeWindows.of(Time.minutes(15), Time.minutes(5))) \
        .aggregate(ContentStatsAggregator(), ContentStatsProcessWindowFunction(),
                   accumulator_type=Types.PICKLED_BYTE_ARRAY(),
                   output_type=feature_type_info)

    # 4. Stream-Table Join
    t_env.create_temporary_view("user_events", stream_with_wm)
    
    t_env.execute_sql(f"""
        CREATE TABLE content_metadata (
            content_id STRING,
            category STRING,
            creator_id STRING,
            publish_timestamp STRING,
            PRIMARY KEY (content_id) NOT ENFORCED
        ) WITH (
            'connector' = 'upsert-kafka',
            'topic' = 'content-metadata',
            'properties.bootstrap.servers' = '{KAFKA_BROKERS}',
            'key.format' = 'raw',
            'value.format' = 'json'
        )
    """)

    t_env.execute_sql("""
        CREATE VIEW user_events_view AS
        SELECT *, PROCTIME() as proctime FROM user_events
    """)

    enriched_table = t_env.sql_query("""
        SELECT 
            e.user_id,
            m.category,
            e.`timestamp`
        FROM user_events_view e
        LEFT JOIN content_metadata FOR SYSTEM_TIME AS OF e.proctime AS m
        ON e.content_id = m.content_id
    """)

    enriched_type_info = Types.ROW_NAMED(
        ['user_id', 'category', 'timestamp'],
        [Types.STRING(), Types.STRING(), Types.LONG()]
    )
    enriched_stream = t_env.to_data_stream(enriched_table)
    # The columns from 'to_data_stream' map sequentially: user_id, category, timestamp
    
    def parse_enriched(row):
        return Row(user_id=row[0], category=row[1], timestamp=row[2])
        
    enriched_parsed = enriched_stream.map(parse_enriched, output_type=enriched_type_info)

    enriched_stm_wm = enriched_parsed.assign_timestamps_and_watermarks(
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(30)) \
            .with_timestamp_assigner(EnrichedTimestampAssigner())
    )

    affinity_features = enriched_stm_wm \
        .key_by(lambda r: r['user_id']) \
        .window(TumblingEventTimeWindows.of(Time.hours(1))) \
        .aggregate(CategoryAffinityAggregator(), CategoryAffinityProcessWindowFunction(),
                   accumulator_type=Types.PICKLED_BYTE_ARRAY(),
                   output_type=feature_type_info)

    # 5. Union & Sink
    all_features = user_features.union(content_features).union(affinity_features)
    
    t_env.create_temporary_view("features_stream", all_features)
    
    t_env.execute_sql(f"""
        CREATE TABLE feature_store (
            entity_id STRING,
            feature_name STRING,
            feature_value STRING,
            computed_at STRING,
            PRIMARY KEY (entity_id) NOT ENFORCED
        ) WITH (
            'connector' = 'upsert-kafka',
            'topic' = 'feature-store',
            'properties.bootstrap.servers' = '{KAFKA_BROKERS}',
            'key.format' = 'raw',
            'value.format' = 'json'
        )
    """)

    # Let the sql insert into feature_store execute asynchronously in the cluster
    t_env.execute_sql("""
        INSERT INTO feature_store
        SELECT entity_id, feature_name, feature_value, computed_at
        FROM features_stream
    """)

if __name__ == '__main__':
    main()
