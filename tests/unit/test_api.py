from unittest.mock import MagicMock, patch

from fastapi.testclient import TestClient

from app import app


client = TestClient(app)


def test_health_endpoint():
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "service": "genai-batch-service",
    }


def test_ingest_endpoint_queues_documents():
    mock_pipeline = MagicMock()
    mock_pipeline.enqueue_documents.return_value = {
        "request_id": "req-1",
        "message": "Documents queued for batch processing",
        "files": [
            {
                "file_id": "file-1",
                "file_name": "sample.pdf",
                "status": "Queued",
            }
        ],
    }

    payload = {
        "user_name": "user@example.com",
        "upload_type": 2,
        "group_id": "group-1",
        "filedetails": [
            {
                "file_name": "sample.pdf",
                "blob_url": "https://storage.example.com/container/sample.pdf",
                "metadata": {
                    "file_name": "sample.pdf",
                    "file_type": "pdf",
                    "created_date": "2026-03-17T00:00:00Z",
                    "updated_date": "2026-03-17T00:00:00Z",
                    "file_size": 128,
                    "author": "tester",
                },
            }
        ],
    }

    with patch("api.routes.ServiceFactory.get_document_batch_service", return_value=mock_pipeline):
        response = client.post("/api/v1/documents/ingest", json=payload)

    assert response.status_code == 202
    assert response.json()["request_id"] == "req-1"
    mock_pipeline.enqueue_documents.assert_called_once()


def test_ingest_sync_endpoint_processes_documents_inline():
    mock_pipeline = MagicMock()
    mock_pipeline.ingest_documents_sync.return_value = [
        {
            "user_name": "user@example.com",
            "file_id": "file-1",
            "file_guid": "guid-1",
            "file_name": "sample.pdf",
            "blob_url": "https://storage.example.com/container/sample.pdf",
            "created_date": "2026-03-17T00:00:00Z",
            "created_by": "user@example.com",
            "updated_date": "2026-03-17T00:00:00Z",
            "updated_by": "user@example.com",
            "is_active": True,
            "group_id": "group-1",
            "upload_type": 2,
            "status": "Success",
            "custom_card_id": None,
            "error_message": None,
            "cloud_provider": "azure",
            "storage_provider": "azure",
            "total_batches": 1,
            "metadata": {
                "file_name": "sample.pdf",
                "file_type": "pdf",
                "created_date": "2026-03-17T00:00:00Z",
                "updated_date": "2026-03-17T00:00:00Z",
                "file_size": 128,
                "author": "tester",
            },
        }
    ]

    payload = {
        "user_name": "user@example.com",
        "upload_type": 2,
        "group_id": "group-1",
        "filedetails": [
            {
                "file_name": "sample.pdf",
                "blob_url": "https://storage.example.com/container/sample.pdf",
                "metadata": {
                    "file_name": "sample.pdf",
                    "file_type": "pdf",
                    "created_date": "2026-03-17T00:00:00Z",
                    "updated_date": "2026-03-17T00:00:00Z",
                    "file_size": 128,
                    "author": "tester",
                },
            }
        ],
    }

    with patch("api.routes.ServiceFactory.get_document_batch_service", return_value=mock_pipeline):
        response = client.post("/api/v1/documents/ingest-sync", json=payload)

    assert response.status_code == 200
    assert response.json()["total_count"] == 1
    assert response.json()["records"][0]["status"] == "Success"
    mock_pipeline.ingest_documents_sync.assert_called_once()


def test_list_documents_returns_records():
    mock_repository = MagicMock()
    mock_repository.list_documents.return_value = [
        {
            "user_name": "user@example.com",
            "file_id": "file-1",
            "file_guid": "guid-1",
            "file_name": "sample.pdf",
            "blob_url": "https://storage.example.com/container/sample.pdf",
            "created_date": "2026-03-17T00:00:00Z",
            "created_by": "user@example.com",
            "updated_date": "2026-03-17T00:00:00Z",
            "updated_by": "user@example.com",
            "is_active": False,
            "group_id": "group-1",
            "upload_type": 2,
            "status": "Queued",
            "custom_card_id": None,
            "error_message": None,
            "cloud_provider": "azure",
            "storage_provider": "azure",
            "total_batches": 0,
            "metadata": {
                "file_name": "sample.pdf",
                "file_type": "pdf",
                "created_date": "2026-03-17T00:00:00Z",
                "updated_date": "2026-03-17T00:00:00Z",
                "file_size": 128,
                "author": "tester",
            },
        }
    ]

    with patch("api.routes.ServiceFactory.get_repository", return_value=mock_repository):
        response = client.get("/api/v1/documents", params={"user_name": "user@example.com"})

    assert response.status_code == 200
    assert response.json()["total_count"] == 1
    mock_repository.list_documents.assert_called_once_with(
        user_name="user@example.com",
        group_id=None,
        upload_type=None,
        search_key=None,
    )


def test_admin_process_file_returns_processed_record():
    mock_pipeline = MagicMock()
    mock_pipeline.process_document_sync.return_value = {
        "user_name": "user@example.com",
        "file_id": "file-1",
        "file_guid": "guid-1",
        "file_name": "sample.pdf",
        "blob_url": "https://storage.example.com/container/sample.pdf",
        "created_date": "2026-03-17T00:00:00Z",
        "created_by": "user@example.com",
        "updated_date": "2026-03-17T00:00:00Z",
        "updated_by": "user@example.com",
        "is_active": True,
        "group_id": "group-1",
        "upload_type": 2,
        "status": "Success",
        "custom_card_id": None,
        "error_message": None,
        "cloud_provider": "azure",
        "storage_provider": "azure",
        "total_batches": 1,
        "metadata": {
            "file_name": "sample.pdf",
            "file_type": "pdf",
            "created_date": "2026-03-17T00:00:00Z",
            "updated_date": "2026-03-17T00:00:00Z",
            "file_size": 128,
            "author": "tester",
        },
    }

    with patch("api.routes.ServiceFactory.get_document_batch_service", return_value=mock_pipeline):
        response = client.post("/api/v1/admin/process-file/file-1")

    assert response.status_code == 200
    assert response.json()["status"] == "Success"
    mock_pipeline.process_document_sync.assert_called_once_with("file-1")


def test_admin_process_file_returns_404_when_missing():
    mock_pipeline = MagicMock()
    mock_pipeline.process_document_sync.return_value = None

    with patch("api.routes.ServiceFactory.get_document_batch_service", return_value=mock_pipeline):
        response = client.post("/api/v1/admin/process-file/missing-file")

    assert response.status_code == 404
    assert response.json()["detail"] == "File not found: missing-file"


def test_search_endpoint_returns_results():
    mock_service = MagicMock()
    mock_service.search_documents.return_value = {
        "query": "find policy",
        "count": 1,
        "results": [
            {
                "document_id": "doc-1",
                "score": 0.99,
                "content": "policy chunk",
                "metadata": {"file_id": "file-1"},
                "filterable_metadata": {"user_name": "user@example.com"},
            }
        ],
    }

    payload = {
        "user_name": "user@example.com",
        "user_latest_query": "find policy",
        "group_id": "group-1",
        "top": 3,
    }

    with patch("api.routes.ServiceFactory.get_search_query_service", return_value=mock_service):
        response = client.post("/api/v1/search", json=payload)

    assert response.status_code == 200
    assert response.json()["count"] == 1
    mock_service.search_documents.assert_called_once()


def test_azure_blob_event_validation_returns_handshake():
    mock_service = MagicMock()
    mock_service.get_azure_validation_response.return_value = {
        "validationResponse": "validation-code-123"
    }

    payload = [
        {
            "eventType": "Microsoft.EventGrid.SubscriptionValidationEvent",
            "data": {"validationCode": "validation-code-123"},
        }
    ]

    with patch("api.routes.ServiceFactory.get_storage_event_service", return_value=mock_service):
        response = client.post("/api/v1/events/azure/blob", json=payload)

    assert response.status_code == 200
    assert response.json() == {"validationResponse": "validation-code-123"}
    mock_service.handle_azure_blob_events.assert_not_called()



def test_azure_blob_event_queues_documents():
    mock_service = MagicMock()
    mock_service.get_azure_validation_response.return_value = None
    mock_service.handle_azure_blob_events.return_value = {
        "queued_count": 1,
        "request_ids": ["req-blob-1"],
        "files": [
            {
                "file_id": "file-blob-1",
                "file_name": "sample.pdf",
                "status": "Queued",
            }
        ],
    }

    payload = [
        {
            "id": "evt-1",
            "eventType": "Microsoft.Storage.BlobCreated",
            "eventTime": "2026-03-17T00:00:00Z",
            "data": {
                "url": "https://storage.example.com/container/sample.pdf",
                "contentLength": 128,
                "contentType": "application/pdf",
            },
        }
    ]

    with patch("api.routes.ServiceFactory.get_storage_event_service", return_value=mock_service):
        response = client.post(
            "/api/v1/events/azure/blob",
            params={"user_name": "user@example.com", "group_id": "group-1"},
            json=payload,
        )

    assert response.status_code == 202
    assert response.json()["queued_count"] == 1
    mock_service.handle_azure_blob_events.assert_called_once()



def test_azure_blob_event_accepts_single_event_object():
    mock_service = MagicMock()
    mock_service.get_azure_validation_response.return_value = None
    mock_service.handle_azure_blob_events.return_value = {
        "queued_count": 1,
        "request_ids": ["req-blob-1"],
        "files": [
            {
                "file_id": "file-blob-1",
                "file_name": "sample.pdf",
                "status": "Queued",
            }
        ],
    }

    payload = {
        "id": "evt-1",
        "eventType": "Microsoft.Storage.BlobCreated",
        "eventTime": "2026-03-17T00:00:00Z",
        "data": {
            "url": "https://storage.example.com/container/sample.pdf",
            "contentLength": 128,
            "contentType": "application/pdf",
        },
    }

    with patch("api.routes.ServiceFactory.get_storage_event_service", return_value=mock_service):
        response = client.post(
            "/api/v1/events/azure/blob",
            params={"user_name": "user@example.com", "group_id": "group-1"},
            json=payload,
        )

    assert response.status_code == 202
    mock_service.handle_azure_blob_events.assert_called_once_with(
        events=[payload],
        user_name="user@example.com",
        upload_type=None,
        group_id="group-1",
        custom_card_id=None,
        method_type=None,
    )


def test_s3_event_queues_documents():
    mock_service = MagicMock()
    mock_service.handle_s3_event.return_value = {
        "queued_count": 1,
        "request_ids": ["req-s3-1"],
        "files": [
            {
                "file_id": "file-s3-1",
                "file_name": "sample.pdf",
                "status": "Queued",
            }
        ],
    }

    payload = {
        "Records": [
            {
                "eventName": "ObjectCreated:Put",
                "eventTime": "2026-03-17T00:00:00Z",
                "s3": {
                    "bucket": {"name": "sample-bucket"},
                    "object": {"key": "incoming/sample.pdf", "size": 128, "eTag": "etag-1"},
                },
            }
        ]
    }

    with patch("api.routes.ServiceFactory.get_storage_event_service", return_value=mock_service):
        response = client.post(
            "/api/v1/events/aws/s3",
            params={"user_name": "user@example.com", "group_id": "group-1"},
            json=payload,
        )

    assert response.status_code == 202
    assert response.json()["queued_count"] == 1
    mock_service.handle_s3_event.assert_called_once()


def test_storage_event_endpoints_expose_request_body_in_openapi():
    response = client.get("/openapi.json")

    assert response.status_code == 200
    paths = response.json()["paths"]
    assert "requestBody" in paths["/api/v1/events/azure/blob"]["post"]
    assert "requestBody" in paths["/api/v1/events/aws/s3"]["post"]
