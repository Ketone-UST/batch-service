from typing import List, Optional

from pydantic import BaseModel

from models.common_models import FileDetail


class ProcessingContext(BaseModel):
    request_id: str
    user_name: str
    upload_type: int
    group_id: Optional[str] = None
    custom_card_id: Optional[int] = None
    method_type: Optional[int] = None
    cloud_provider: Optional[str] = None


class SplitPipelineEvent(BaseModel):
    context: ProcessingContext
    filedetail: FileDetail


class IndexBatchEvent(BaseModel):
    context: ProcessingContext
    filedetail: FileDetail
    batch_index: int
    total_batches: int
    batch: List[str]
