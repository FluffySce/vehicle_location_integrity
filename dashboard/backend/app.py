import asyncio
from collections import OrderedDict, deque
from contextlib import asynccontextmanager
import json
import math
import os
from pathlib import Path
import time

from confluent_kafka import Consumer, KafkaError
from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.staticfiles import StaticFiles
from fastjsonschema import compile as compile_schema

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")
validate_fusion = compile_schema(json.loads((ROOT / "fusion-result.schema.json").read_text()))
validate_truth = compile_schema(json.loads((ROOT / "ground-truth.schema.json").read_text()))


def distance(a, b):
    if not a or not b or a.get("lat") is None or b.get("lat") is None:
        return None
    lat1, lat2 = math.radians(a["lat"]), math.radians(b["lat"])
    dlat, dlon = lat2 - lat1, math.radians(b["lon"] - a["lon"])
    h = math.sin(dlat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    return 12742017.6 * math.asin(math.sqrt(min(1, max(0, h))))


class Store:
    def __init__(self, history_limit=600, max_vehicles=200, alert_limit=300, stale_seconds=30):
        self.history_limit, self.max_vehicles, self.stale_seconds = history_limit, max_vehicles, stale_seconds
        self.latest = OrderedDict()
        self.history = {}
        self.seen = OrderedDict()
        self.truth = OrderedDict()
        self.alerts = deque(maxlen=alert_limit)
        self.kafka_connected = False
        self.kafka_error = None
        self.last_message_at = None
        self.clients = set()
        self.evaluation_enabled = os.getenv("DASHBOARD_EVALUATION", "false").lower() == "true"

    def ingest(self, payload, topic, now=None):
        now = time.time() if now is None else now
        if topic == "truth":
            validate_truth(payload)
            self.truth[payload["eventId"]] = payload
            self.truth.move_to_end(payload["eventId"])
            while len(self.truth) > self.history_limit * 20:
                self.truth.popitem(last=False)
            return True
        validate_fusion(payload)
        event = payload["eventId"]
        if event in self.seen:
            return False
        self.seen[event] = None
        while len(self.seen) > self.history_limit * 20:
            self.seen.popitem(last=False)
        vehicle = payload["vehicleId"]
        record = {"event": payload, "received_at": now}
        current = self.latest.get(vehicle)
        if current and payload["timestamp"] <= current["event"]["timestamp"]:
            return False
        self.latest[vehicle] = record
        self.latest.move_to_end(vehicle)
        self.history.setdefault(vehicle, deque(maxlen=self.history_limit)).append(record)
        while len(self.latest) > self.max_vehicles:
            old, _ = self.latest.popitem(last=False)
            self.history.pop(old, None)
        self.last_message_at = now
        if payload["is_anomaly"] or payload["integrity_status"] in ("untrusted", "unavailable"):
            self.alerts.appendleft(record)
        return True

    def metrics(self, now=None):
        now = time.time() if now is None else now
        active = [r["event"] for r in self.latest.values() if now - r["received_at"] <= self.stale_seconds]
        trust = [e["gps_trust_score"] for e in active if e["gps_trust_score"] is not None]
        latency = [e["join_wait_ms"] for e in active if e["join_wait_ms"] is not None]
        return {"active_vehicles": len(active), "average_trust": sum(trust)/len(trust) if trust else None,
                "suspicious": sum(e["integrity_status"] == "suspicious" for e in active),
                "untrusted": sum(e["integrity_status"] == "untrusted" for e in active),
                "active_anomalies": sum(e["is_anomaly"] for e in active),
                "coverage": sum(e["selected_position"] is not None for e in active)/len(active) if active else None,
                "join_latency_ms": sum(latency)/len(latency) if latency else None,
                "last_message_at": self.last_message_at, "kafka_connected": self.kafka_connected,
                "kafka_error": self.kafka_error, "stale_seconds": self.stale_seconds,
                "evaluation_enabled": self.evaluation_enabled}

    def evaluation(self, vehicle=None):
        rows = []
        for key, history in self.history.items():
            if vehicle and key != vehicle:
                continue
            for record in history:
                event = record["event"]
                truth = self.truth.get(event["eventId"])
                if not truth or (truth["vehicleId"], truth["timestamp"]) != (key, event["timestamp"]):
                    continue
                raw = event["gps_position"]
                if raw and not raw["available"]:
                    raw = None
                positions = {"raw": raw, "physics": event["evidence"]["physics_estimated_position"],
                             "fusion": event["selected_position"]}
                errors = {name: distance(pos, truth["position"]) for name, pos in positions.items()}
                rows.append({"eventId": event["eventId"], "vehicleId": key, "timestamp": event["timestamp"],
                             "truth": truth["position"], "anomaly": truth["anomaly"], "errors": errors,
                             "detected": event["is_anomaly"]})
        def aggregate(selected):
            return {name: {"count": len(values), "coverage": len(values)/len(selected) if selected else None,
                           "rmse_m": math.sqrt(sum(v*v for v in values)/len(values)) if values else None}
                    for name in ("raw", "physics", "fusion")
                    for values in [[r["errors"][name] for r in selected if r["errors"][name] is not None]]}
        common = [r for r in rows if all(v is not None for v in r["errors"].values())]
        tp = sum(r["detected"] and r["anomaly"]["active"] for r in rows)
        fp = sum(r["detected"] and not r["anomaly"]["active"] for r in rows)
        fn = sum(not r["detected"] and r["anomaly"]["active"] for r in rows)
        precision, recall = (tp/(tp+fp) if tp+fp else None), (tp/(tp+fn) if tp+fn else None)
        return {"rows": rows, "count": len(rows), "individual": aggregate(rows), "common": aggregate(common),
                "common_count": len(common), "precision": precision, "recall": recall,
                "f1": 2*precision*recall/(precision+recall) if precision is not None and recall is not None and precision+recall else None}


store = Store(stale_seconds=int(os.getenv("DASHBOARD_STALE_SECONDS", "30")))


async def broadcast():
    snapshot = {"type": "snapshot", "vehicles": list(store.latest.values()), "metrics": store.metrics(),
                "alerts": list(store.alerts)[:100]}
    for client in list(store.clients):
        try:
            await client.send_json(snapshot)
        except Exception:
            store.clients.discard(client)


async def kafka_loop():
    topics = [os.getenv("KAFKA_FUSION_RESULTS_TOPIC", "r3ge_fusion_results")]
    truth_topic = os.getenv("KAFKA_GROUND_TRUTH_TOPIC", "r3ge_ground_truth")
    if store.evaluation_enabled:
        topics.append(truth_topic)
    def kafka_error(error):
        if error.code() in (KafkaError._ALL_BROKERS_DOWN, KafkaError._AUTHENTICATION):
            store.kafka_connected = False
            store.kafka_error = error.name()

    while True:
        consumer = None
        try:
            consumer = Consumer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                "security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
                "sasl.mechanism": os.getenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
                "sasl.username": os.environ["KAFKA_USERNAME"], "sasl.password": os.environ["KAFKA_PASSWORD"],
                "group.id": os.getenv("KAFKA_DASHBOARD_GROUP", "r3ge_dashboard"),
                "enable.auto.commit": False, "auto.offset.reset": "latest", "allow.auto.create.topics": False,
                "error_cb": kafka_error})
            consumer.subscribe(topics)
            while True:
                message = await asyncio.to_thread(consumer.poll, 1)
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(message.error().name())
                store.kafka_connected, store.kafka_error = True, None
                try:
                    payload = json.loads(message.value())
                    changed = store.ingest(payload, "truth" if message.topic() == truth_topic else "fusion")
                    if changed:
                        await broadcast()
                except (ValueError, TypeError, KeyError) as error:
                    store.kafka_error = f"Invalid message: {type(error).__name__}"
        except asyncio.CancelledError:
            raise
        except Exception as error:
            store.kafka_connected = False
            store.kafka_error = type(error).__name__
            await broadcast()
            await asyncio.sleep(3)
        finally:
            if consumer:
                await asyncio.to_thread(consumer.close)


@asynccontextmanager
async def lifespan(app):
    task = asyncio.create_task(kafka_loop())
    yield
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


app = FastAPI(lifespan=lifespan)


@app.get("/health")
def health():
    return {"backend": "ok", **store.metrics()}


@app.get("/api/vehicles")
def vehicles():
    return list(store.latest.values())


@app.get("/api/vehicles/{vehicle_id}")
def vehicle(vehicle_id: str):
    if vehicle_id not in store.latest:
        raise HTTPException(404)
    return store.latest[vehicle_id]


@app.get("/api/vehicles/{vehicle_id}/history")
def history(vehicle_id: str, seconds: int = 300):
    return [r for r in store.history.get(vehicle_id, []) if r["received_at"] >= time.time() - min(max(seconds, 1), 3600)]


@app.get("/api/alerts")
def alerts():
    return list(store.alerts)


@app.get("/api/metrics")
def metrics():
    return store.metrics()


@app.get("/api/evaluation")
def evaluation(vehicle_id: str | None = None):
    if not store.evaluation_enabled:
        raise HTTPException(404, "Simulation evaluation is disabled")
    return store.evaluation(vehicle_id)


@app.websocket("/ws/live")
async def live(ws: WebSocket):
    await ws.accept()
    store.clients.add(ws)
    try:
        await ws.send_json({"type": "snapshot", "vehicles": list(store.latest.values()),
                            "metrics": store.metrics(), "alerts": list(store.alerts)[:100]})
        while True:
            await ws.receive_text()
            await ws.send_json({"type": "snapshot", "vehicles": list(store.latest.values()),
                                "metrics": store.metrics(), "alerts": list(store.alerts)[:100]})
    except WebSocketDisconnect:
        pass
    finally:
        store.clients.discard(ws)


dist = ROOT / "dashboard" / "frontend" / "dist"
if dist.exists():
    app.mount("/", StaticFiles(directory=dist, html=True), name="frontend")
