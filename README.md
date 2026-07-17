# Distributed Task Processing Engine

Asynchronous task processing system using a Master-Worker architecture with RabbitMQ for reliable task queuing and Redis for fast status tracking.

## Architecture
- **Master API** (FastAPI) — accepts task submissions, returns immediately with a task ID
- **RabbitMQ** — durable message queue distributing tasks to workers
- **Redis** — stores real-time task status and results
- **Worker** — pulls tasks from the queue, processes them, handles failures with retry/dead-letter logic

## Setup
\`\`\`bash
docker compose up -d
pip install -r requirements.txt
uvicorn master:app --reload
python worker.py
\`\`\`

## API
- `POST /submit-task` — submit a task, returns `task_id`
- `GET /status/{task_id}` — check task status (PENDING / RUNNING / DONE / FAILED)
