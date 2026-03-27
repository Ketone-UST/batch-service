from functools import lru_cache

from settings import Settings


class ServiceFactory:
    @staticmethod
    @lru_cache(maxsize=1)
    def get_document_intelligence_service():
        from connectors.service.azure_service import AzureService

        if Settings.DOC_INTEL_PROVIDER == "azure":
            return AzureService(
                service_type="document_intelligence",
                doc_intel_url=Settings.AZURE_DOC_INTEL_API_ENDPOINT,
                doc_intel_key=Settings.AZURE_DOC_INTEL_API_KEY,
                doc_intel_deploy_name=Settings.AZURE_DOC_INTEL_API_MODEL,
                doc_intel_version=Settings.AZURE_DOC_INTEL_API_VERSION,
                doc_intel_action=Settings.AZURE_DOC_INTEL_API_ACTION,
                credential=Settings.AZURE_DOC_INTEL_API_KEY,
                doc_intel_type=Settings.AZURE_DOC_INTEL_TYPE,
                polling_interval=Settings.AZURE_DOC_INTEL_DELAY,
                doc_intel_sdk=Settings.AZURE_DOC_INTEL_SDK,
            )
        raise ValueError(f"Unsupported document intelligence provider: {Settings.DOC_INTEL_PROVIDER}")

    @staticmethod
    @lru_cache(maxsize=1)
    def get_embedding_service():
        from connectors.service.azure_service import AzureService
        from connectors.service.bedrock_embedding_service import BedrockEmbeddingService

        if Settings.EMBEDDING_PROVIDER == "azure":
            return AzureService(
                service_type="embedding",
                embedding_url=Settings.AZURE_EMBED_API_BASE,
                embedding_key=Settings.AZURE_EMBED_API_KEY,
                embedding_api_version=Settings.AZURE_EMBED_API_VERSION,
                embedding_deploy_name=Settings.AZURE_EMBED_DEPLOY_NAME,
                chunk_size=Settings.CHUNK_SIZE,
                embedding_sdk=Settings.AZURE_EMBED_SDK,
            )
        if Settings.EMBEDDING_PROVIDER in {"aws", "bedrock"}:
            return BedrockEmbeddingService()
        raise ValueError(f"Unsupported embedding provider: {Settings.EMBEDDING_PROVIDER}")

    @staticmethod
    @lru_cache(maxsize=1)
    def get_search_service():
        from connectors.service.azure_service import AzureService
        from connectors.service.opensearch_service import OpenSearchService

        if Settings.SEARCH_PROVIDER == "azure":
            return AzureService(
                service_type="search",
                azure_search_endpoint=Settings.AZURE_SEARCH_ENDPOINT,
                azure_search_key=Settings.AZURE_SEARCH_CRT_KEY,
                azure_search_index_name=Settings.AZURE_SEARCH_INDX_NAME,
                azure_search_version=Settings.AZURE_SEARCH_VERSION,
                azure_search_top=Settings.AZURE_SEARCH_TOP,
                azure_search_sdk=Settings.AZURE_SEARCH_SDK,
            )
        if Settings.SEARCH_PROVIDER == "opensearch":
            return OpenSearchService()
        raise ValueError(f"Unsupported search provider: {Settings.SEARCH_PROVIDER}")

    @staticmethod
    @lru_cache(maxsize=1)
    def get_storage_manager():
        from services.storage_manager import AzureBlobStorageManager, S3StorageManager

        if Settings.STORAGE_PROVIDER == "aws":
            return S3StorageManager()
        if Settings.STORAGE_PROVIDER == "azure":
            return AzureBlobStorageManager()
        raise ValueError(f"Unsupported storage provider: {Settings.STORAGE_PROVIDER}")

    @staticmethod
    @lru_cache(maxsize=1)
    def get_repository():
        from repositories.sql_repository import SQLRepository

        return SQLRepository()

    @staticmethod
    @lru_cache(maxsize=1)
    def get_kafka_publisher():
        from infrastructure.kafka_client import KafkaPublisher

        return KafkaPublisher()

    @staticmethod
    @lru_cache(maxsize=1)
    def get_document_batch_service():
        from services.document_batch_service import DocumentBatchService

        return DocumentBatchService(
            repository=ServiceFactory.get_repository(),
            publisher=ServiceFactory.get_kafka_publisher(),
            storage_manager=ServiceFactory.get_storage_manager(),
            document_intelligence=ServiceFactory.get_document_intelligence_service(),
            embedding_service=ServiceFactory.get_embedding_service(),
            search_service=ServiceFactory.get_search_service(),
        )

    @staticmethod
    @lru_cache(maxsize=1)
    def get_storage_event_service():
        from services.storage_event_service import StorageEventService

        return StorageEventService(ServiceFactory.get_document_batch_service())

    @staticmethod
    @lru_cache(maxsize=1)
    def get_search_query_service():
        from services.search_query_service import SearchQueryService

        return SearchQueryService(
            search_service=ServiceFactory.get_search_service(),
            embedding_service=ServiceFactory.get_embedding_service(),
        )
