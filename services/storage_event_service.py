import mimetypes
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Any, Iterable
from urllib.parse import unquote_plus, urlsplit

from models.common_models import FileDetail, FileMetadata
from models.request_models import BatchIngestionRequest
from models.response_models import StorageEventIngestionResponse
from settings import Settings


class StorageEventService:
    def __init__(self, pipeline) -> None:
        self.pipeline = pipeline

    @staticmethod
    def get_event_defaults(
        user_name: str | None = None,
        upload_type: int | None = None,
        group_id: str | None = None,
        custom_card_id: int | None = None,
        method_type: int | None = None,
    ) -> dict[str, Any]:
        return {
            "user_name": user_name or Settings.AUTO_INGEST_DEFAULT_USER_NAME,
            "upload_type": upload_type if upload_type is not None else Settings.AUTO_INGEST_DEFAULT_UPLOAD_TYPE,
            "group_id": group_id if group_id is not None else Settings.AUTO_INGEST_DEFAULT_GROUP_ID,
            "custom_card_id": (
                custom_card_id
                if custom_card_id is not None
                else Settings.AUTO_INGEST_DEFAULT_CUSTOM_CARD_ID
            ),
            "method_type": (
                method_type
                if method_type is not None
                else Settings.AUTO_INGEST_DEFAULT_METHOD_TYPE
            ),
        }

    @staticmethod
    def get_azure_validation_response(events: list[dict[str, Any]]) -> dict[str, str] | None:
        for event in events:
            if event.get("eventType") == "Microsoft.EventGrid.SubscriptionValidationEvent":
                validation_code = event.get("data", {}).get("validationCode")
                if validation_code:
                    return {"validationResponse": validation_code}
        return None

    def handle_azure_blob_events(
        self,
        events: list[dict[str, Any]],
        user_name: str | None = None,
        upload_type: int | None = None,
        group_id: str | None = None,
        custom_card_id: int | None = None,
        method_type: int | None = None,
    ) -> StorageEventIngestionResponse:
        created_events = [
            event for event in events if event.get("eventType") == "Microsoft.Storage.BlobCreated"
        ]
        if not created_events:
            return StorageEventIngestionResponse(queued_count=0, request_ids=[], files=[])

        defaults = self.get_event_defaults(
            user_name=user_name,
            upload_type=upload_type,
            group_id=group_id,
            custom_card_id=custom_card_id,
            method_type=method_type,
        )
        filedetails = [self._build_file_detail_from_azure_event(event, defaults.get("group_id")) for event in created_events]
        request = BatchIngestionRequest(
            user_name=defaults["user_name"],
            upload_type=defaults["upload_type"],
            group_id=defaults["group_id"],
            custom_card_id=defaults["custom_card_id"],
            method_type=defaults["method_type"],
            cloud_provider="azure",
            filedetails=filedetails,
        )
        queued = self.pipeline.enqueue_documents(request)
        return StorageEventIngestionResponse(
            queued_count=len(queued.files),
            request_ids=[queued.request_id],
            files=queued.files,
        )

    def handle_s3_event(
        self,
        payload: dict[str, Any],
        user_name: str | None = None,
        upload_type: int | None = None,
        group_id: str | None = None,
        custom_card_id: int | None = None,
        method_type: int | None = None,
    ) -> StorageEventIngestionResponse:
        records = payload.get("Records", [])
        created_records = [
            record
            for record in records
            if str(record.get("eventName", "")).startswith("ObjectCreated:")
        ]
        if not created_records:
            return StorageEventIngestionResponse(queued_count=0, request_ids=[], files=[])

        defaults = self.get_event_defaults(
            user_name=user_name,
            upload_type=upload_type,
            group_id=group_id,
            custom_card_id=custom_card_id,
            method_type=method_type,
        )
        filedetails = [self._build_file_detail_from_s3_record(record, defaults.get("group_id")) for record in created_records]
        request = BatchIngestionRequest(
            user_name=defaults["user_name"],
            upload_type=defaults["upload_type"],
            group_id=defaults["group_id"],
            custom_card_id=defaults["custom_card_id"],
            method_type=defaults["method_type"],
            cloud_provider="aws",
            filedetails=filedetails,
        )
        queued = self.pipeline.enqueue_documents(request)
        return StorageEventIngestionResponse(
            queued_count=len(queued.files),
            request_ids=[queued.request_id],
            files=queued.files,
        )

    def _build_file_detail_from_azure_event(
        self,
        event: dict[str, Any],
        group_id: str | None,
    ) -> FileDetail:
        data = event.get("data", {})
        blob_url = data.get("url") or event.get("subject", "")
        url_path = PurePosixPath(urlsplit(blob_url).path)
        file_name = url_path.name
        file_type = self._infer_file_type(file_name=file_name, content_type=data.get("contentType"))
        timestamp = event.get("eventTime") or self._utc_now()

        return FileDetail(
            file_guid=event.get("id") or data.get("eTag") or file_name,
            blob_url=blob_url,
            file_name=file_name,
            metadata=FileMetadata(
                file_name=file_name,
                file_type=file_type,
                created_date=timestamp,
                updated_date=timestamp,
                file_size=int(data.get("contentLength") or 0),
                author=None,
                source=blob_url,
                group_id=group_id,
            ),
        )

    def _build_file_detail_from_s3_record(
        self,
        record: dict[str, Any],
        group_id: str | None,
    ) -> FileDetail:
        s3_info = record.get("s3", {})
        bucket_name = s3_info.get("bucket", {}).get("name", "")
        object_key = unquote_plus(s3_info.get("object", {}).get("key", ""))
        file_name = PurePosixPath(object_key).name
        file_type = self._infer_file_type(file_name=file_name)
        timestamp = record.get("eventTime") or self._utc_now()
        blob_url = f"https://{bucket_name}.s3.amazonaws.com/{object_key}"

        return FileDetail(
            file_guid=s3_info.get("object", {}).get("eTag") or record.get("responseElements", {}).get("x-amz-request-id") or file_name,
            blob_url=blob_url,
            file_name=file_name,
            bucket_name=str(PurePosixPath(object_key).parent) if "/" in object_key else None,
            metadata=FileMetadata(
                file_name=file_name,
                file_type=file_type,
                created_date=timestamp,
                updated_date=timestamp,
                file_size=int(s3_info.get("object", {}).get("size") or 0),
                author=None,
                source=blob_url,
                group_id=group_id,
            ),
        )

    @staticmethod
    def _infer_file_type(file_name: str, content_type: str | None = None) -> str:
        suffix = PurePosixPath(file_name).suffix.lstrip(".").lower()
        if suffix:
            return suffix
        guessed_type, _ = mimetypes.guess_type(file_name)
        return guessed_type or content_type or "application/octet-stream"

    @staticmethod
    def _utc_now() -> str:
        return datetime.now(timezone.utc).isoformat()
