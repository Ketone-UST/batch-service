import uuid
from datetime import datetime
from typing import Any, Optional

from pydantic import BaseModel, Field


class FileDetailModel(BaseModel):

    user_name: str
    file_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    file_guid: str
    file_name: str
    blob_url: str
    created_date: str = Field(default_factory=lambda: datetime.utcnow().isoformat())
    created_by: str
    updated_date: str = Field(default_factory=lambda: datetime.utcnow().isoformat())
    updated_by: str
    is_active: bool
    group_id: Optional[str] = None
    method_type: Optional[int] = None
    upload_type: int
    status: Optional[str] = None
    custom_card_id: Optional[int] = None
    error_message: Optional[str] = None
    cloud_provider: Optional[str] = None
    storage_provider: Optional[str] = None
    total_batches: int = 0
    metadata: Optional[dict[str, Any]] = None



class GroupRecord(BaseModel):
    id: int
    group_id: str
    index_name: Optional[str] = Field(None)
    group_name: Optional[str] = Field(None)
    card_name: Optional[str] = Field(None)


class ChatHistoryRecord(BaseModel):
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
    custom_card_id: Optional[int] = None
    upload_type: int
