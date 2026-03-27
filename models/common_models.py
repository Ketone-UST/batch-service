from typing import Optional

from pydantic import BaseModel


class FileMetadata(BaseModel):
    file_name: str
    file_type: str
    created_date: str
    updated_date: Optional[str] = None
    category: Optional[str] = None
    file_size: int
    author: Optional[str] = None
    source: Optional[str] = None
    group_id: Optional[str] = None


class FileDetail(BaseModel):
    file_id: Optional[str] = None
    blob_url: Optional[str] = None
    file_name: str
    file_guid: Optional[str] = None
    bucket_name: Optional[str] = None
    metadata: FileMetadata


class Message(BaseModel):
    content: str
    role: str
