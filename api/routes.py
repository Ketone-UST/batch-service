from typing import Annotated

from fastapi import APIRouter, Body, HTTPException, Query
from fastapi.responses import JSONResponse

from factory import ServiceFactory
from models.database_models import FileDetailModel
from models.request_models import (
    AzureBlobEventRequest,
    BatchIngestionRequest,
    DocumentSearchRequest,
    S3EventRequest,
)
from models.response_models import (
    BatchIngestionAcceptedResponse,
    DocumentSearchResponse,
    ServiceHealthResponse,
    StorageEventIngestionResponse,
    UserFilesListResponse,
)
from settings import Settings, logger


router = APIRouter()


AZURE_BLOB_EVENT_EXAMPLES = {
    "validation": {
        "summary": "Event Grid validation handshake",
        "value": [
            {
                "eventType": "Microsoft.EventGrid.SubscriptionValidationEvent",
                "data": {"validationCode": "validation-code-123"},
            }
        ],
    },
    "blob_created": {
        "summary": "Blob created event",
        "value": [
            {
                "id": "evt-1",
                "eventType": "Microsoft.Storage.BlobCreated",
                "eventTime": "2026-01-13T04:44:02Z",
                "data": {
                    "url": "https://example.blob.core.windows.net/test/sample.pdf",
                    "contentLength": 324842,
                    "contentType": "application/pdf",
                },
            }
        ],
    },
}

S3_EVENT_EXAMPLES = {
    "object_created": {
        "summary": "S3 object created event",
        "value": {
            "Records": [
                {
                    "eventName": "ObjectCreated:Put",
                    "eventTime": "2026-01-13T04:44:02Z",
                    "s3": {
                        "bucket": {"name": "sample-bucket"},
                        "object": {
                            "key": "incoming/sample.pdf",
                            "size": 324842,
                            "eTag": "etag-1",
                        },
                    },
                }
            ]
        },
    }
}


@router.get("/health", response_model=ServiceHealthResponse)
def health() -> ServiceHealthResponse:
    return ServiceHealthResponse(status="ok", service=Settings.APP_NAME)


@router.post(
    "/api/v1/documents/ingest",
    response_model=BatchIngestionAcceptedResponse,
    status_code=202,
)
def ingest_documents(request: BatchIngestionRequest) -> BatchIngestionAcceptedResponse:
    try:
        pipeline = ServiceFactory.get_document_batch_service()
        return pipeline.enqueue_documents(request)
    except Exception as exc:
        logger.exception("Failed to queue documents for processing")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/api/v1/documents/ingest-sync", response_model=UserFilesListResponse)
def ingest_documents_sync(request: BatchIngestionRequest) -> UserFilesListResponse:
    try:
        pipeline = ServiceFactory.get_document_batch_service()
        records = pipeline.ingest_documents_sync(request)
        return UserFilesListResponse(total_count=len(records), records=records)
    except Exception as exc:
        logger.exception("Failed to process documents synchronously")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/api/v1/documents", response_model=UserFilesListResponse)
def list_documents(
    user_name: str = Query(...),
    group_id: str | None = Query(default=None),
    upload_type: int | None = Query(default=None),
    search_key: str | None = Query(default=None),
) -> UserFilesListResponse:
    try:
        repository = ServiceFactory.get_repository()
        records = repository.list_documents(
            user_name=user_name,
            group_id=group_id,
            upload_type=upload_type,
            search_key=search_key,
        )
        return UserFilesListResponse(total_count=len(records), records=records)
    except Exception as exc:
        logger.exception("Failed to list document records")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/api/v1/admin/process-file/{file_id}", response_model=FileDetailModel)
def process_file(file_id: str) -> FileDetailModel:
    try:
        pipeline = ServiceFactory.get_document_batch_service()
        record = pipeline.process_document_sync(file_id)
        if record is None:
            raise HTTPException(status_code=404, detail=f"File not found: {file_id}")
        return record
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Failed to process file synchronously")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/api/v1/search", response_model=DocumentSearchResponse)
def search_documents(request: DocumentSearchRequest) -> DocumentSearchResponse:
    try:
        service = ServiceFactory.get_search_query_service()
        return service.search_documents(request)
    except Exception as exc:
        logger.exception("Failed to search indexed documents")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/api/v1/events/azure/blob")
async def ingest_azure_blob_events(
    request: Annotated[
        AzureBlobEventRequest | list[AzureBlobEventRequest],
        Body(openapi_examples=AZURE_BLOB_EVENT_EXAMPLES),
    ],
    user_name: str | None = Query(default=None),
    upload_type: int | None = Query(default=None),
    group_id: str | None = Query(default=None),
    custom_card_id: int | None = Query(default=None),
    method_type: int | None = Query(default=None),
):
    try:
        payload = request if isinstance(request, list) else [request]
        events = [event.model_dump() for event in payload]
        service = ServiceFactory.get_storage_event_service()

        validation_response = service.get_azure_validation_response(events)
        if validation_response is not None:
            return JSONResponse(content=validation_response)

        response = service.handle_azure_blob_events(
            events=events,
            user_name=user_name,
            upload_type=upload_type,
            group_id=group_id,
            custom_card_id=custom_card_id,
            method_type=method_type,
        )
        return JSONResponse(
            content=StorageEventIngestionResponse.model_validate(response).model_dump(),
            status_code=202,
        )
    except Exception as exc:
        logger.exception("Failed to process Azure Blob storage events")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post(
    "/api/v1/events/aws/s3",
    response_model=StorageEventIngestionResponse,
    status_code=202,
)
async def ingest_s3_events(
    request: Annotated[S3EventRequest, Body(openapi_examples=S3_EVENT_EXAMPLES)],
    user_name: str | None = Query(default=None),
    upload_type: int | None = Query(default=None),
    group_id: str | None = Query(default=None),
    custom_card_id: int | None = Query(default=None),
    method_type: int | None = Query(default=None),
) -> StorageEventIngestionResponse:
    try:
        service = ServiceFactory.get_storage_event_service()
        return service.handle_s3_event(
            payload=request.model_dump(),
            user_name=user_name,
            upload_type=upload_type,
            group_id=group_id,
            custom_card_id=custom_card_id,
            method_type=method_type,
        )
    except Exception as exc:
        logger.exception("Failed to process S3 storage events")
        raise HTTPException(status_code=500, detail=str(exc)) from exc
