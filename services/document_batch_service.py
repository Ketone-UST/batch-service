import math
import uuid

from models.common_models import FileDetail
from models.event_models import IndexBatchEvent, ProcessingContext, SplitPipelineEvent
from models.request_models import BatchIngestionRequest
from models.response_models import BatchIngestionAcceptedResponse, QueuedFileResponse
from orchestrator.preprocess_documents import DocumentPreprocessor
from repositories.sql_repository import SQLRepository
from settings import Settings, logger


document_intelligence_supported = {
    "pdf",
    "docx",
    "doc",
    "xlsx",
    "xls",
    "pptx",
    "ppt",
    "jpeg",
    "jpg",
    "png",
    "bmp",
    "tiff",
    "heif",
    "html",
    "application/pdf",
}


class DocumentBatchService:
    def __init__(
        self,
        repository: SQLRepository,
        publisher,
        storage_manager,
        document_intelligence,
        embedding_service,
        search_service,
    ) -> None:
        self.repository = repository
        self.publisher = publisher
        self.storage_manager = storage_manager
        self.document_intelligence = document_intelligence
        self.embedding_service = embedding_service
        self.search_service = search_service
        self.preprocessor = DocumentPreprocessor()

    def enqueue_documents(
        self,
        request: BatchIngestionRequest,
    ) -> BatchIngestionAcceptedResponse:
        request_id = str(uuid.uuid4())
        context = ProcessingContext(
            request_id=request_id,
            user_name=request.user_name,
            upload_type=request.upload_type,
            group_id=request.group_id,
            custom_card_id=request.custom_card_id,
            method_type=request.method_type,
            cloud_provider=request.cloud_provider or Settings.CLOUD_PROVIDER,
        )

        queued_files: list[QueuedFileResponse] = []
        for filedetail in request.filedetails:
            prepared_file = self._prepare_file_detail(filedetail, context)
            self.repository.upsert_document(
                context=context,
                filedetail=prepared_file,
                storage_provider=Settings.STORAGE_PROVIDER,
                status="Queued",
                is_active=False,
            )

            event = SplitPipelineEvent(context=context, filedetail=prepared_file)
            self.publisher.publish(
                Settings.KAFKA_SPLIT_TOPIC,
                event.model_dump(),
                key=prepared_file.file_id,
            )
            queued_files.append(
                QueuedFileResponse(
                    file_id=prepared_file.file_id,
                    file_name=prepared_file.file_name,
                    status="Queued",
                )
            )

        return BatchIngestionAcceptedResponse(
            request_id=request_id,
            message="Documents queued for batch processing",
            files=queued_files,
        )

    def ingest_documents_sync(self, request: BatchIngestionRequest) -> list:
        request_id = str(uuid.uuid4())
        context = ProcessingContext(
            request_id=request_id,
            user_name=request.user_name,
            upload_type=request.upload_type,
            group_id=request.group_id,
            custom_card_id=request.custom_card_id,
            method_type=request.method_type,
            cloud_provider=request.cloud_provider or Settings.CLOUD_PROVIDER,
        )

        processed_files = []
        for filedetail in request.filedetails:
            prepared_file = self._prepare_file_detail(filedetail, context)
            self.repository.upsert_document(
                context=context,
                filedetail=prepared_file,
                storage_provider=Settings.STORAGE_PROVIDER,
                status="Queued",
                is_active=False,
            )

            self.process_split_event_sync(
                SplitPipelineEvent(context=context, filedetail=prepared_file)
            )
            processed_files.append(self.repository.get_document(prepared_file.file_id))

        return [record for record in processed_files if record is not None]

    def process_document_sync(self, file_id: str):
        event = self.repository.get_split_event(file_id)
        if event is None:
            return None

        self.process_split_event_sync(event)
        return self.repository.get_document(file_id)

    def handle_split_event(self, event: SplitPipelineEvent) -> None:
        index_events = self._prepare_index_events(event)
        for index_event in index_events:
            self.publisher.publish(
                Settings.KAFKA_INDEX_TOPIC,
                index_event.model_dump(),
                key=event.filedetail.file_id,
            )

    def process_split_event_sync(self, event: SplitPipelineEvent) -> None:
        index_events = self._prepare_index_events(event)
        for index_event in index_events:
            self.handle_index_event(index_event)

    def handle_index_event(self, event: IndexBatchEvent) -> None:
        filedetail = event.filedetail
        logger.info(
            "Handling index batch %s/%s for file_id=%s",
            event.batch_index,
            event.total_batches,
            filedetail.file_id,
        )

        existing_record = self.repository.get_document(filedetail.file_id)
        if (
            existing_record is not None
            and existing_record.status == "Success"
            and existing_record.is_active
        ):
            logger.info(
                "Skipping index batch for already successful file_id=%s",
                filedetail.file_id,
            )
            return

        try:
            documents = []
            for chunk in event.batch:
                embedding = self.embedding_service.embed_content(chunk)
                documents.append(self._build_index_document(chunk, embedding, event))

            self.search_service.post_documents_to_index(documents)
            self.repository.record_batch_transaction(
                file_id=filedetail.file_id,
                user_name=event.context.user_name,
                file_name=filedetail.file_name,
                file_guid=filedetail.file_guid,
                batch_index=event.batch_index,
                total_batches=event.total_batches,
                chunk_count=len(event.batch),
                service_type="index",
                status="Success",
            )

            successful_batches = self.repository.count_batch_transactions(
                file_id=filedetail.file_id,
                service_type="index",
                status="Success",
            )
            if successful_batches >= event.total_batches:
                self.repository.update_document_status(
                    file_id=filedetail.file_id,
                    status="Success",
                    is_active=True,
                    error_message=None,
                )
            else:
                self.repository.update_document_status(
                    file_id=filedetail.file_id,
                    status="Indexing",
                    is_active=False,
                    error_message=None,
                )
        except Exception as exc:
            logger.exception("Index pipeline failed for file_id=%s", filedetail.file_id)
            self.repository.record_batch_transaction(
                file_id=filedetail.file_id,
                user_name=event.context.user_name,
                file_name=filedetail.file_name,
                file_guid=filedetail.file_guid,
                batch_index=event.batch_index,
                total_batches=event.total_batches,
                chunk_count=len(event.batch),
                service_type="index",
                status="Failed",
                error_message=str(exc),
            )
            self.repository.update_document_status(
                file_id=filedetail.file_id,
                status="Failed",
                is_active=False,
                error_message=str(exc),
            )
            raise

    def _prepare_index_events(self, event: SplitPipelineEvent) -> list[IndexBatchEvent]:
        filedetail = event.filedetail
        logger.info("Handling split event for file_id=%s", filedetail.file_id)

        existing_record = self.repository.get_document(filedetail.file_id)
        if (
            existing_record is not None
            and existing_record.status == "Success"
            and existing_record.is_active
        ):
            logger.info(
                "Skipping split event for already successful file_id=%s",
                filedetail.file_id,
            )
            return []

        try:
            self.repository.clear_batch_transactions(filedetail.file_id)
            self.repository.update_document_status(
                file_id=filedetail.file_id,
                status="Processing",
                is_active=False,
                error_message=None,
                total_batches=0,
            )

            processed_text = self._read_document(filedetail)
            chunks = self.preprocessor.chunk_text(
                text=processed_text,
                recursive=Settings.RECURSIVE_TEXT_SPLITTER,
                chunk_size=Settings.NEW_CHUNK_SIZE,
                chunk_overlap=Settings.NEW_CHUNK_OVERLAP,
            )

            if not chunks:
                raise ValueError("Chunking produced no chunks")

            total_batches = math.ceil(len(chunks) / Settings.SPLIT_BATCH_SIZE)
            self.repository.update_document_status(
                file_id=filedetail.file_id,
                status="Chunked",
                total_batches=total_batches,
            )
            self.repository.record_batch_transaction(
                file_id=filedetail.file_id,
                user_name=event.context.user_name,
                file_name=filedetail.file_name,
                file_guid=filedetail.file_guid,
                batch_index=0,
                total_batches=total_batches,
                chunk_count=len(chunks),
                service_type="split",
                status="Success",
            )

            index_events = []
            for batch_index in range(total_batches):
                start = batch_index * Settings.SPLIT_BATCH_SIZE
                end = start + Settings.SPLIT_BATCH_SIZE
                index_events.append(
                    IndexBatchEvent(
                        context=event.context,
                        filedetail=filedetail,
                        batch_index=batch_index + 1,
                        total_batches=total_batches,
                        batch=chunks[start:end],
                    )
                )
            return index_events
        except Exception as exc:
            logger.exception("Split pipeline failed for file_id=%s", filedetail.file_id)
            self.repository.record_batch_transaction(
                file_id=filedetail.file_id,
                user_name=event.context.user_name,
                file_name=filedetail.file_name,
                file_guid=filedetail.file_guid,
                batch_index=0,
                total_batches=0,
                chunk_count=0,
                service_type="split",
                status="Failed",
                error_message=str(exc),
            )
            self.repository.update_document_status(
                file_id=filedetail.file_id,
                status="Failed",
                is_active=False,
                error_message=str(exc),
            )
            raise

    def _prepare_file_detail(
        self,
        filedetail: FileDetail,
        context: ProcessingContext,
    ) -> FileDetail:
        if not filedetail.file_id:
            filedetail.file_id = str(uuid.uuid4())
        if not filedetail.file_guid:
            filedetail.file_guid = filedetail.file_id
        if not filedetail.metadata.group_id:
            filedetail.metadata.group_id = context.group_id

        filedetail.blob_url = self.storage_manager.ensure_blob_url(filedetail)
        return filedetail

    def _read_document(self, filedetail: FileDetail) -> str:
        file_extension = filedetail.metadata.file_type.lower()
        processing_url = self.storage_manager.get_processing_url(filedetail)

        if file_extension in {"csv", "txt"}:
            file_content = self.storage_manager.download_file(filedetail)
            return self.preprocessor.process_file(file_content, file_extension)

        if file_extension in document_intelligence_supported:
            try:
                return self.document_intelligence.read_documents(processing_url, is_url=True)
            except Exception:
                logger.warning(
                    "Document intelligence URL read failed for file_id=%s. Falling back to byte upload.",
                    filedetail.file_id,
                    exc_info=True,
                )
                file_content = self.storage_manager.download_file(filedetail)
                return self.document_intelligence.read_documents(file_content, is_url=False)

        raise ValueError(f"Unsupported file type: {file_extension}")

    @staticmethod
    def _build_index_document(
        chunk: str,
        embedding: list[float],
        event: IndexBatchEvent,
    ) -> dict:
        filedetail = event.filedetail
        metadata = filedetail.metadata.model_dump()
        metadata.update(
            {
                "file_id": filedetail.file_id,
                "file_guid": filedetail.file_guid,
                "blob_url": filedetail.blob_url,
                "user_name": event.context.user_name,
                "group_id": event.context.group_id,
                "custom_card_id": event.context.custom_card_id,
                "upload_type": event.context.upload_type,
            }
        )

        filterable_metadata = {
            "filename": filedetail.file_name,
            "filetype": filedetail.metadata.file_type,
            "created_date": filedetail.metadata.created_date,
            "updated_date": filedetail.metadata.updated_date,
            "category": filedetail.metadata.category,
            "filesize": filedetail.metadata.file_size,
            "author": filedetail.metadata.author,
            "user_name": event.context.user_name,
            "group_id": event.context.group_id,
        }
        if Settings.SEARCH_PROVIDER != "azure":
            filterable_metadata.update(
                {
                    "file_id": filedetail.file_id,
                    "file_guid": filedetail.file_guid,
                    "custom_card_id": event.context.custom_card_id,
                    "upload_type": event.context.upload_type,
                    "cloud_provider": event.context.cloud_provider,
                }
            )

        return {
            "id": f"{filedetail.file_id}_{uuid.uuid4()}",
            "content": chunk,
            "content_vector": embedding,
            "metadata": metadata,
            "filterable_metadata": filterable_metadata,
        }



