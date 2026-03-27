from datetime import datetime
from typing import Any, List, Optional

from pydantic import BaseModel, Field

from models.common_models import FileDetail
from models.database_models import FileDetailModel
from models.request_models import FileUploadRequest


class FileUploadResult(BaseModel):
    fileguid: str
    content: str
    bloburl: str


class SearchResponse(BaseModel):
    result: str
    search_contents: List[FileUploadResult]


class FileUploadResponse(BaseModel):
    user_name: str
    upload_type: int
    group_id: Optional[str] = None
    custom_card_id: Optional[int] = None
    method_type: Optional[int] = None
    filedetails: List[FileDetail]


class PaginatedFileResponse(BaseModel):
    total_count: int
    records: List[FileUploadResponse]


class UserFilesListResponse(BaseModel):
    total_count: int
    records: List[FileDetailModel]


class GroupDetailsResponse(BaseModel):
    id: int
    group_id: str
    group_name: Optional[str] = Field(None)


class ChatMessageResponse(BaseModel):
    role: str
    content: str


class ChatSessionResponse(BaseModel):
    user_name: str
    user_latest_query: str
    messages: List[ChatMessageResponse]


class ProcessDocumentResponse(BaseModel):
    user_name: str
    upload_type: int
    custom_card_id: Optional[int] = None
    group_id: Optional[int] = None
    filedetails: List[FileDetail]


class ChatHistoryDetails(BaseModel):
    user_name: str
    request_body: str
    response_body: str
    completion_tokens: int
    prompt_tokens: int
    chat_type: str
    created_date: Optional[datetime] = Field(default_factory=datetime.now)

    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }


class PresignedResponse(BaseModel):
    user_name: str
    upload_type: int
    method_type: int
    files: List[FileUploadRequest]


class QueuedFileResponse(BaseModel):
    file_id: str
    file_name: str
    status: str


class BatchIngestionAcceptedResponse(BaseModel):
    request_id: str
    message: str
    files: List[QueuedFileResponse]


class StorageEventIngestionResponse(BaseModel):
    queued_count: int
    request_ids: List[str]
    files: List[QueuedFileResponse]


class SearchHitResponse(BaseModel):
    document_id: str
    score: Optional[float] = None
    content: str
    metadata: dict[str, Any] | None = None
    filterable_metadata: dict[str, Any] | None = None


class DocumentSearchResponse(BaseModel):
    query: str
    count: int
    results: List[SearchHitResponse]


class ServiceHealthResponse(BaseModel):
    status: str
    service: str
