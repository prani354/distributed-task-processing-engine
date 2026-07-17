from fastapi import FastAPI
import redis
import pika
import json
import uuid

app = FastAPI()

redis_client = redis.Redis(host="localhost", port=6379, decode_responses=True)

def get_rabbitmq_channel():
    connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
    channel = connection.channel()
    channel.queue_declare(queue="task_queue", durable=True)
    return connection, channel

@app.post("/submit-task")
def submit_task(payload: dict):
    task_id = str(uuid.uuid4())

    redis_client.set(task_id, json.dumps({"status": "PENDING", "result": None}))

    connection, channel = get_rabbitmq_channel()
    message = json.dumps({"task_id": task_id, "payload": payload})
    channel.basic_publish(
        exchange="",
        routing_key="task_queue",
        body=message,
        properties=pika.BasicProperties(delivery_mode=2),
    )
    connection.close()

    return {"task_id": task_id, "status": "PENDING"}

@app.get("/status/{task_id}")
def get_status(task_id: str):
    data = redis_client.get(task_id)
    if data is None:
        return {"error": "task_id not found"}
    return json.loads(data)