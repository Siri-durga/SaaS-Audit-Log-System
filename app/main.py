import os
import json
from datetime import datetime
from fastapi import FastAPI, Header, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from confluent_kafka import Producer

app = FastAPI()

KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "localhost:9092")

# We cache producers per tenant to avoid re-creating them on every request
producers = {}

def get_producer(tenant_id: str) -> Producer:
    if tenant_id in producers:
        return producers[tenant_id]
    
    # Try dynamic tenant (we assume username=tenant_id, password=tenant_id-secret)
    # The instructions say provision creates user `{tenant_id}`.
    # We will use {tenant_id}-secret as password in provision.sh
    conf = {
        'bootstrap.servers': KAFKA_BROKERS,
        'security.protocol': 'SASL_PLAINTEXT',
        'sasl.mechanisms': 'SCRAM-SHA-256',
        'sasl.username': tenant_id,
        'sasl.password': f'{tenant_id}-secret'
    }
    
    # If the tenant doesn't exist, Kafka validation fails only at produce time
    producers[tenant_id] = Producer(conf)
    return producers[tenant_id]

# Admin producer for writing to violations
admin_producer = None
def get_admin_producer() -> Producer:
    global admin_producer
    if not admin_producer:
        conf = {
            'bootstrap.servers': KAFKA_BROKERS,
            'security.protocol': 'SASL_PLAINTEXT',
            'sasl.mechanisms': 'SCRAM-SHA-256',
            'sasl.username': 'admin',
            'sasl.password': 'admin-secret'
        }
        admin_producer = Producer(conf)
    return admin_producer

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

class EventModel(BaseModel):
    actor_id: str
    action: str
    timestamp: str
    details: dict

@app.get("/health")
def health():
    return {"status": "ok"}

@app.post("/events")
async def create_event(
    event: dict,
    request: Request
):
    tenant_id = request.headers.get("x-tenant-id")
    
    if not tenant_id or tenant_id not in ["tenant-acme", "tenant-globex", "tenant-initech"]:
        # Log violation
        try:
            ap = get_admin_producer()
            violation_info = {
                "source_ip": request.client.host,
                "attempted_tenant_id": tenant_id,
                "timestamp": datetime.utcnow().isoformat()
            }
            ap.produce("audit.violations", value=json.dumps(violation_info).encode('utf-8'), callback=delivery_report)
            ap.poll(0)
            ap.flush(timeout=5)
        except Exception as e:
            print("Failed to produce violation:", e)
        
        raise HTTPException(status_code=401, detail="Unauthorized")

    try:
        topic = f"audit.{tenant_id}.events"
        p = get_producer(tenant_id)
        p.produce(topic, value=json.dumps(event).encode('utf-8'), callback=delivery_report)
        p.poll(0)
        p.flush(timeout=5)
    except Exception as e:
        print(f"Failed to produce message: {e}")
        # In case of quota violation or ACL violation
        raise HTTPException(status_code=500, detail="Internal Error")

    return Response(status_code=202)
