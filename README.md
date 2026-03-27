# GenAI Batch Service

This repo now runs as a FastAPI service with Kafka-based batch ingestion. It accepts document-ingestion requests over HTTP, persists file and batch state in SQL, and processes chunking/indexing asynchronously through Kafka topics.

## Architecture

- API: FastAPI in [app.py](./app.py)
- Queueing: Kafka producer/consumer in [infrastructure/kafka_client.py](./infrastructure/kafka_client.py)
- Batch pipeline: [services/document_batch_service.py](./services/document_batch_service.py)
- Persistence: SQLAlchemy models/session in [database](./database)
- Worker entrypoint: [workers/batch_worker.py](./workers/batch_worker.py)
- Azure providers: document intelligence, embeddings, Azure AI Search
- AWS-compatible providers: S3 storage and OpenSearch wiring, Bedrock embeddings

## Run

1. Install dependencies:

   ```bash
   pip install -r requirements.txt
   ```

2. Configure environment variables in `.env`.

3. Start the API:

   ```bash
   uvicorn app:app --host 0.0.0.0 --port 8000
   ```

4. Start the Kafka worker in a separate process:

   ```bash
   python -m workers.batch_worker
   ```

## API

- `GET /health`
- `POST /api/v1/documents/ingest`
- `GET /api/v1/documents`

The `POST /api/v1/documents/ingest` endpoint accepts document metadata and storage locations, queues a split-stage Kafka event, and returns `202 Accepted`.

## Database

The default configuration now targets PostgreSQL:

```bash
DATABASE_PROVIDER=postgresql
DATABASE_URL=postgresql+psycopg://postgres:postgres@localhost:5432/genai_batch_service
```

You can still switch `DATABASE_URL` to Azure SQL / SQL Server if needed.

## Testing

```bash
pytest -q tests/unit
```

