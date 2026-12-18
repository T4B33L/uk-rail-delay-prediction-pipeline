import os
from pathlib import Path
import json
import joblib
import pandas as pd
import time
import sys


from codecarbon import EmissionsTracker
from pyflink.common import Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.datastream.functions import MapFunction

ROOT = Path(__file__).resolve().parents[1]
MODEL_PATH = ROOT / "models" / "xgboost_model.joblib"
Preprocessor = ROOT / "models" / "xgboost_preprocessor.joblib"


KAFKA_CONNECTOR_JAR = (ROOT / "jars" / "flink-connector-kafka-4.0.1-2.0.jar").as_uri()
KAFKA_CLIENTS_JAR = (ROOT / "jars" / "kafka-clients-4.2.0.jar").as_uri()

RESULTS_DIR = ROOT / "results"
RESULTS_DIR.mkdir(exist_ok=True)
tracker = EmissionsTracker(output_dir=str(RESULTS_DIR), output_file="codecarbon.csv")
tracker.start()

FEATURES = [
    "current_arr_delay_min",
    "current_dep_delay_min",
    "planned_travel_time_min",
    "hour_of_day",
    "current_tpl",
    "next_tpl",
    "update_origin"
]

class PredictDelay(MapFunction):
    def open(self, runtime_context):
        self.model = joblib.load(MODEL_PATH)
        self.preprocessor = joblib.load(Preprocessor)
        self.count = 0
        self.latencies = []

    def map(self, value):
        self.count +=1
        t1 = time.perf_counter()

        data = json.loads(value)
        df = pd.DataFrame([data])
        x = df[FEATURES]
        x_processed = self.preprocessor.transform(x)
        pred = float(self.model.predict(x_processed)[0])

        t2 = time.perf_counter()
        latency = (t2 - t1) * 1000 # in ms
        self.latencies.append(latency)

        print(f"Messages Processed: {self.count} , Latency: {latency} ms")

        # print average every 1000 messages
        if self.count % 1000 == 0:
            avg_latency = sum(self.latencies) / len(self.latencies)
            print(f"Avg Latency after {self.count}: {round(avg_latency, 3)} ms")

        if self.count >= 5000:
            print("Reached 5000 messages. Stopping job...")
            raise Exception("STOP_JOB")

        return json.dumps({
            "current_tpl": data.get("current_tpl"),
            "next_tpl": data.get("next_tpl"),
            "hour_of_day": data.get("hour_of_day"),
            "predicted_next_arr_delay_min": round(pred, 3)
        })

env = StreamExecutionEnvironment.get_execution_environment()
env.set_python_executable(os.getenv("PYFLINK_PYTHON_EXECUTABLE", sys.executable))
env.set_parallelism(1)

# Important: use add_classpaths, not add_jars
env.add_classpaths(KAFKA_CONNECTOR_JAR, KAFKA_CLIENTS_JAR)

source = (
    KafkaSource.builder()
    .set_bootstrap_servers("localhost:9092")
    .set_topics("darwin-input")
    .set_group_id("pyflink-delay-group")
    .set_starting_offsets(KafkaOffsetsInitializer.earliest())
    .set_value_only_deserializer(SimpleStringSchema())
    .build()
)

ds = env.from_source(
    source,
    WatermarkStrategy.no_watermarks(),
    "Kafka Source",
    type_info=Types.STRING()
)

predictions = ds.map(PredictDelay(), output_type=Types.STRING())
predictions.print()

start_time = time.time()

try:
    env.execute("train-delay-prediction-job")
except Exception as e:
    print(e)
    if "STOP_JOB" in str(e):
        print("Stopped after 5000 messages")
    else:
        raise
finally:
    print("Total time:", time.time() - start_time)
    tracker.stop()