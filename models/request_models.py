from datetime import datetime
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field

from models.common_models import FileMetadata, FileDetail, Message


class FileUploadRequest(BaseModel):
    base64url: Optional[str] = None
    file_name: Optional[str] = None
    file_guid: Optional[str] = None
    bucket_name: Optional[str] = None
    presigned_url: Optional[str] = None
    metadata: FileMetadata


class UserFileUploadRequest(BaseModel):
    user_name: str
    upload_type: int
    custom_card_id: Optional[int] = None
    group_id: Optional[str] = None
    method_type: Optional[int] = None
    files: List[FileUploadRequest]


class ChatMessageRequest(BaseModel):
    role: str
    content: str


class ChatSessionRequest(BaseModel):
    user_name: str
    user_latest_query: str
    messages: List[ChatMessageRequest]


class ChatHistoryEntryRequest(BaseModel):
    request_uuid: str
    request_body: str
    response_body: str
    request_name: str
    user_name: str
    chat_type: str
    prompt_tokens: int
    completion_tokens: int
    created_date: datetime
    created_by: str
    updated_date: datetime
    updated_by: str


class ProcessDocumentRequest(BaseModel):
    user_name: str
    upload_type: int
    custom_card_id: Optional[int] = None
    filedetails: List[FileDetail]


class BatchIngestionRequest(BaseModel):
    user_name: str
    upload_type: int
    group_id: Optional[str] = None
    custom_card_id: Optional[int] = None
    method_type: Optional[int] = None
    cloud_provider: Optional[str] = None
    filedetails: List[FileDetail]


class AzureBlobEventRequest(BaseModel):
    id: Optional[str] = None
    eventType: str
    eventTime: Optional[str] = None
    subject: Optional[str] = None
    data: dict[str, Any] = Field(default_factory=dict)


class S3BucketRequest(BaseModel):
    name: str


class S3ObjectRequest(BaseModel):
    key: str
    size: Optional[int] = None
    eTag: Optional[str] = None


class S3RecordSourceRequest(BaseModel):
    bucket: S3BucketRequest
    object: S3ObjectRequest


class S3RecordRequest(BaseModel):
    eventName: str
    eventTime: Optional[str] = None
    s3: S3RecordSourceRequest


class S3EventRequest(BaseModel):
    Records: List[S3RecordRequest]


class DocumentSearchRequest(BaseModel):
    user_name: str
    user_latest_query: str
    upload_type: Optional[int] = None
    group_id: Optional[str] = None
    custom_card_id: Optional[int] = None
    file_id: Optional[str] = None
    file_name: Optional[str] = None
    top: Optional[int] = None


class SearchDocumentRequest(BaseModel):
    model_config = ConfigDict(protected_namespaces=())

    user_name: str
    upload_type: int
    filename: Optional[str] = None
    custom_card_id: Optional[int] = None
    prompt: Optional[str] = None
    behavior: Optional[str] = None
    model_id: Optional[str] = None
    group_id: Optional[str] = None
    isretry: Optional[bool] = False
    user_latest_query: str
    messages: List[Message]

