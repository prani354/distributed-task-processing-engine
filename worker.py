import pika
import redis
import json
import time

redis_client = redis.Redis(host="localhost", port=6379, decode_responses=True)

def process_task(payload):
    time.sleep(5)
    return {"message": f"Processed: {payload}"}

def callback(ch, method, properties, body):
    message = json.loads(body)
    task_id = message["task_id"]
    payload = message["payload"]

    print(f"[Worker] Received task {task_id}")

    redis_client.set(task_id, json.dumps({"status": "RUNNING", "result": None}))

    try:
        result = process_task(payload)
        redis_client.set(task_id, json.dumps({"status": "DONE", "result": result}))
        print(f"[Worker] Completed task {task_id}")
        ch.basic_ack(delivery_tag=method.delivery_tag)
    except Exception as e:
        print(f"[Worker] Failed task {task_id}: {e}")
        redis_client.set(task_id, json.dumps({"status": "FAILED", "result": str(e)}))
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

def main():
    connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
    channel = connection.channel()
    channel.queue_declare(queue="task_queue", durable=True)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="task_queue", on_message_callback=callback)

    print("[Worker] Waiting for tasks. Press CTRL+C to exit.")
    channel.start_consuming()

if __name__ == "__main__":
    main()