from flask import Flask, render_template, jsonify
import time
import os
import json
import threading
import requests
import datetime
from confluent_kafka import Consumer

app = Flask(__name__)

KAFKA_BROKERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')

features_data = {}  
metrics = {
    'late_events_dropped': 0,
    'watermark_lag_ms': 0,
    'freshness': {}
}

def kafka_consumer_thread():
    consumer = None
    for i in range(30):
        try:
            consumer = Consumer({
                'bootstrap.servers': KAFKA_BROKERS,
                'group.id': 'dashboard-group',
                'auto.offset.reset': 'earliest'
            })
            consumer.subscribe(['feature-store'])
            break
        except Exception as e:
            time.sleep(2)
            
    if not consumer:
        return
        
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            continue
            
        try:
            val_str = msg.value().decode('utf-8')
            msg_json = json.loads(val_str)
            entity_id = msg_json.get('entity_id')
            feature_name = msg_json.get('feature_name')
            if entity_id:
                if entity_id not in features_data:
                    features_data[entity_id] = {}
                features_data[entity_id][feature_name] = msg_json
        except Exception as e:
            pass

threading.Thread(target=kafka_consumer_thread, daemon=True).start()

def fetch_flink_metrics():
    try:
        jobs = requests.get("http://flink-jobmanager:8081/jobs/overview", timeout=2).json()
        active_jobs = [j for j in jobs.get('jobs', []) if j['state'] == 'RUNNING']
        if not active_jobs:
            return
            
        job_id = active_jobs[0]['jid']
        job_details = requests.get(f"http://flink-jobmanager:8081/jobs/{job_id}", timeout=2).json()
        vertices = job_details.get('vertices', [])
        
        late_dropped = 0
        max_watermark = 0
        
        for v in vertices:
            vid = v['id']
            try:
                m_names = requests.get(f"http://flink-jobmanager:8081/jobs/{job_id}/vertices/{vid}/metrics", timeout=2).json()
                get_params = []
                for m in m_names:
                    if 'numLateRecordsDropped' in m['id'] or 'Watermark' in m['id']:
                        get_params.append(m['id'])
                
                if get_params:
                    q = ",".join(get_params)
                    m_data = requests.get(f"http://flink-jobmanager:8081/jobs/{job_id}/vertices/{vid}/metrics?get={q}", timeout=2).json()
                    
                    for m in m_data:
                        if 'numLateRecordsDropped' in m['id']:
                            late_dropped += int(m['value'])
                        if 'Watermark' in m['id']:
                            wm_val = int(m['value'])
                            if wm_val > max_watermark:
                                max_watermark = wm_val
            except:
                pass
                        
        metrics['late_events_dropped'] = late_dropped
        if max_watermark > 0:
            now_ms = int(datetime.datetime.utcnow().timestamp() * 1000)
            # Flink watermark is in ms. If it's very small it might be negative, ignore.
            if max_watermark > 1000000000000:
                metrics['watermark_lag_ms'] = now_ms - max_watermark
            
    except Exception as e:
        pass

@app.route('/healthz')
def healthz():
    return "OK"

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/api/features/<entity_prefix>')
def get_features(entity_prefix):
    res = []
    for k, v in features_data.items():
        if k.startswith(entity_prefix + ":"):
            for fname, fdata in v.items():
                res.append(fdata)
    return jsonify(res)

@app.route('/api/metrics')
def get_metrics():
    fetch_flink_metrics()
    
    cr_times = [d['computed_at'] for k, v in features_data.items() for fname, d in v.items() if fname == 'click_rate']
    er_times = [d['computed_at'] for k, v in features_data.items() for fname, d in v.items() if fname == 'engagement_rate']
    
    freshness = {}
    if cr_times:
        freshness['click_rate'] = max(cr_times)
    if er_times:
        freshness['engagement_rate'] = max(er_times)
        
    metrics['freshness'] = freshness
    return jsonify(metrics)

if __name__ == '__main__':
    if not os.path.exists("templates"):
        os.makedirs("templates")
    app.run(host='0.0.0.0', port=8501)
