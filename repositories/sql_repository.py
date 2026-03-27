import json
from typing import Optional

from sqlalchemy import Select, and_, delete, desc, func, select

from database.session import get_session
from database.tables import BatchTransaction, DocumentRecord
from models.common_models import FileDetail, FileMetadata
from models.database_models import FileDetailModel
from models.event_models import ProcessingContext, SplitPipelineEvent


class SQLRepository:
    def upsert_document(
        self,
        context: ProcessingContext,
        filedetail: FileDetail,
        storage_provider: str,
        status: str,
        is_active: bool = False,
        error_message: Optional[str] = None,
        total_batches: int = 0,
    ) -> FileDetailModel:
        metadata_json = json.dumps(filedetail.metadata.model_dump()) if filedetail.metadata else None
        with get_session() as session:
            record = session.execute(
                select(DocumentRecord).where(DocumentRecord.file_id == filedetail.file_id)
            ).scalar_one_or_none()

            if record is None:
                record = DocumentRecord(
                    request_id=context.request_id,
                    user_name=context.user_name,
                    created_by=context.user_name,
                    updated_by=context.user_name,
                    file_id=filedetail.file_id,
                    file_guid=filedetail.file_guid,
                    file_name=filedetail.file_name,
                    blob_url=filedetail.blob_url,
                    upload_type=context.upload_type,
                    method_type=context.method_type,
                    group_id=context.group_id,
                    custom_card_id=context.custom_card_id,
                    cloud_provider=context.cloud_provider,
                    storage_provider=storage_provider,
                    status=status,
                    is_active=is_active,
                    total_batches=total_batches,
                    error_message=error_message,
                    metadata_json=metadata_json,
                )
                session.add(record)
            else:
                record.request_id = context.request_id
                record.user_name = context.user_name
                record.updated_by = context.user_name
                record.file_guid = filedetail.file_guid
                record.file_name = filedetail.file_name
                record.blob_url = filedetail.blob_url
                record.upload_type = context.upload_type
                record.method_type = context.method_type
                record.group_id = context.group_id
                record.custom_card_id = context.custom_card_id
                record.cloud_provider = context.cloud_provider
                record.storage_provider = storage_provider
                record.status = status
                record.is_active = is_active
                record.total_batches = total_batches
                record.error_message = error_message
                record.metadata_json = metadata_json
                session.add(record)

            session.flush()
            session.refresh(record)
            return self._to_model(record)

    def update_document_status(
        self,
        file_id: str,
        status: str,
        is_active: Optional[bool] = None,
        error_message: Optional[str] = None,
        total_batches: Optional[int] = None,
    ) -> Optional[FileDetailModel]:
        with get_session() as session:
            record = session.execute(
                select(DocumentRecord).where(DocumentRecord.file_id == file_id)
            ).scalar_one_or_none()
            if record is None:
                return None

            record.status = status
            if is_active is not None:
                record.is_active = is_active
            if error_message is not None:
                record.error_message = error_message
            if total_batches is not None:
                record.total_batches = total_batches
            session.add(record)
            session.flush()
            session.refresh(record)
            return self._to_model(record)

    def list_documents(
        self,
        user_name: str,
        group_id: Optional[str] = None,
        upload_type: Optional[int] = None,
        search_key: Optional[str] = None,
    ) -> list[FileDetailModel]:
        filters = [DocumentRecord.user_name == user_name]
        if group_id:
            filters.append(DocumentRecord.group_id == group_id)
        if upload_type is not None:
            filters.append(DocumentRecord.upload_type == upload_type)
        if search_key:
            filters.append(DocumentRecord.file_name.ilike(f"%{search_key}%"))

        query: Select[tuple[DocumentRecord]] = (
            select(DocumentRecord)
            .where(and_(*filters))
            .order_by(desc(DocumentRecord.updated_at))
        )

        with get_session() as session:
            records = session.execute(query).scalars().all()
            return [self._to_model(record) for record in records]

    def record_batch_transaction(
        self,
        file_id: str,
        user_name: str,
        file_name: str,
        file_guid: Optional[str],
        batch_index: int,
        total_batches: int,
        chunk_count: int,
        service_type: str,
        status: str,
        error_message: Optional[str] = None,
    ) -> None:
        with get_session() as session:
            record = session.execute(
                select(BatchTransaction).where(
                    and_(
                        BatchTransaction.file_id == file_id,
                        BatchTransaction.batch_index == batch_index,
                        BatchTransaction.service_type == service_type,
                    )
                )
            ).scalar_one_or_none()

            if record is None:
                record = BatchTransaction(
                    file_id=file_id,
                    user_name=user_name,
                    file_name=file_name,
                    file_guid=file_guid,
                    batch_index=batch_index,
                    total_batches=total_batches,
                    chunk_count=chunk_count,
                    service_type=service_type,
                    status=status,
                    error_message=error_message,
                )
            else:
                record.total_batches = total_batches
                record.chunk_count = chunk_count
                record.status = status
                record.error_message = error_message

            session.add(record)

    def count_batch_transactions(
        self,
        file_id: str,
        service_type: str,
        status: Optional[str] = None,
    ) -> int:
        filters = [
            BatchTransaction.file_id == file_id,
            BatchTransaction.service_type == service_type,
        ]
        if status:
            filters.append(BatchTransaction.status == status)

        with get_session() as session:
            return session.execute(
                select(func.count(BatchTransaction.id)).where(and_(*filters))
            ).scalar_one()

    def clear_batch_transactions(self, file_id: str) -> None:
        with get_session() as session:
            session.execute(
                delete(BatchTransaction).where(BatchTransaction.file_id == file_id)
            )

    def get_document(self, file_id: str) -> Optional[FileDetailModel]:
        with get_session() as session:
            record = session.execute(
                select(DocumentRecord).where(DocumentRecord.file_id == file_id)
            ).scalar_one_or_none()
            return self._to_model(record) if record else None

    def get_split_event(self, file_id: str) -> Optional[SplitPipelineEvent]:
        with get_session() as session:
            record = session.execute(
                select(DocumentRecord).where(DocumentRecord.file_id == file_id)
            ).scalar_one_or_none()
            if record is None:
                return None

            metadata = json.loads(record.metadata_json) if record.metadata_json else {}
            filedetail = FileDetail(
                file_id=record.file_id,
                file_guid=record.file_guid,
                file_name=record.file_name,
                blob_url=record.blob_url,
                metadata=FileMetadata(
                    file_name=metadata.get("file_name") or record.file_name,
                    file_type=metadata.get("file_type") or "",
                    created_date=metadata.get("created_date")
                    or record.created_at.isoformat(),
                    updated_date=metadata.get("updated_date")
                    or record.updated_at.isoformat(),
                    category=metadata.get("category"),
                    file_size=int(metadata.get("file_size") or 0),
                    author=metadata.get("author"),
                    source=metadata.get("source"),
                    group_id=metadata.get("group_id") or record.group_id,
                ),
            )
            context = ProcessingContext(
                request_id=record.request_id,
                user_name=record.user_name,
                upload_type=record.upload_type,
                group_id=record.group_id,
                custom_card_id=record.custom_card_id,
                method_type=record.method_type,
                cloud_provider=record.cloud_provider,
            )
            return SplitPipelineEvent(context=context, filedetail=filedetail)

    @staticmethod
    def _to_model(record: DocumentRecord) -> FileDetailModel:
        metadata = json.loads(record.metadata_json) if record.metadata_json else None
        return FileDetailModel(
            user_name=record.user_name,
            file_id=record.file_id,
            file_guid=record.file_guid or "",
            file_name=record.file_name,
            blob_url=record.blob_url,
            created_date=record.created_at.isoformat() if record.created_at else "",
            created_by=record.created_by,
            updated_date=record.updated_at.isoformat() if record.updated_at else "",
            updated_by=record.updated_by,
            is_active=record.is_active,
            group_id=record.group_id,
            method_type=record.method_type,
            upload_type=record.upload_type,
            status=record.status,
            custom_card_id=record.custom_card_id,
            error_message=record.error_message,
            cloud_provider=record.cloud_provider,
            storage_provider=record.storage_provider,
            total_batches=record.total_batches,
            metadata=metadata,
        )
