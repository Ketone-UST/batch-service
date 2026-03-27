import logging
import os
from typing import Any, Dict

from dotenv import load_dotenv


load_dotenv()


def get_bool_env(var_name: str, default: bool) -> bool:
    return os.getenv(var_name, str(default)).lower() in {"true", "1", "yes"}


def get_int_env(var_name: str, default: int) -> int:
    return int(os.getenv(var_name, str(default)))


def get_optional_int_env(var_name: str) -> int | None:
    value = os.getenv(var_name)
    return int(value) if value not in {None, ""} else None


def get_optional_str_env(var_name: str) -> str | None:
    value = os.getenv(var_name)
    return value if value not in {None, ""} else None


def normalize_database_url(url: str) -> str:
    if url.startswith("postgres://"):
        return "postgresql+psycopg://" + url[len("postgres://"):]
    if url.startswith("postgresql://") and "+" not in url.split("://", 1)[0]:
        return "postgresql+psycopg://" + url[len("postgresql://"):]
    return url


logger = logging.getLogger("genai_batch_service")


class Settings:
    APP_NAME: str = os.getenv("APP_NAME", "genai-batch-service")
    APP_HOST: str = os.getenv("APP_HOST", "0.0.0.0")
    APP_PORT: int = get_int_env("APP_PORT", 8000)
    APP_DESCRIPTION: str = (
        "FastAPI-based batch ingestion service that reads uploaded documents, "
        "chunks them, and indexes them asynchronously through Kafka."
    )
    LOG_LEVEL: str = os.getenv("LOG_LEVEL", "INFO").upper()

    # Cloud-neutral provider selection
    CLOUD_PROVIDER: str = os.getenv("CLOUD_PROVIDER", "azure").lower()
    STORAGE_PROVIDER: str = os.getenv(
        "STORAGE_PROVIDER",
        os.getenv("UPLOAD_PROVIDER", "azure"),
    ).lower()
    DOC_INTEL_PROVIDER: str = os.getenv("DOC_INTEL_PROVIDER", "azure").lower()
    EMBEDDING_PROVIDER: str = os.getenv("EMBEDDING_PROVIDER", "azure").lower()
    SEARCH_PROVIDER: str = os.getenv("SEARCH_PROVIDER", "azure").lower()
    DATABASE_PROVIDER: str = os.getenv("DATABASE_PROVIDER", "postgresql").lower()
    LLM_PROVIDER: str = os.getenv("LLM_PROVIDER", "azure").lower()

    # Database configuration
    DATABASE_URL: str = normalize_database_url(
        os.getenv(
            "DATABASE_URL",
            "postgresql+psycopg://postgres:postgres@localhost:5432/genai_batch_service",
        )
    )

    # Kafka configuration
    KAFKA_BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    KAFKA_SPLIT_TOPIC: str = os.getenv("KAFKA_SPLIT_TOPIC", "document.split")
    KAFKA_INDEX_TOPIC: str = os.getenv("KAFKA_INDEX_TOPIC", "document.index")
    KAFKA_CONSUMER_GROUP: str = os.getenv(
        "KAFKA_CONSUMER_GROUP",
        "genai-batch-service",
    )
    KAFKA_AUTO_OFFSET_RESET: str = os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest")
    KAFKA_TOPIC_PARTITIONS: int = get_int_env("KAFKA_TOPIC_PARTITIONS", 3)
    KAFKA_REPLICATION_FACTOR: int = get_int_env("KAFKA_REPLICATION_FACTOR", 1)
    KAFKA_PUBLISH_MAX_RETRIES: int = get_int_env(
        "KAFKA_PUBLISH_MAX_RETRIES",
        get_int_env("KAFKA_DOC_CHUNKS_MAX_RETRIES", 3),
    )
    KAFKA_PUBLISH_RETRY_BACKOFF_MS: int = get_int_env(
        "KAFKA_PUBLISH_RETRY_BACKOFF_MS",
        1000,
    )
    KAFKA_PUBLISH_TIMEOUT_SECONDS: int = get_int_env(
        "KAFKA_PUBLISH_TIMEOUT_SECONDS",
        30,
    )
    KAFKA_ADMIN_TIMEOUT_MS: int = get_int_env("KAFKA_ADMIN_TIMEOUT_MS", 10000)

    # Automatic ingestion defaults for storage events
    AUTO_INGEST_DEFAULT_USER_NAME: str = os.getenv("AUTO_INGEST_DEFAULT_USER_NAME", "system")
    AUTO_INGEST_DEFAULT_UPLOAD_TYPE: int = get_int_env("AUTO_INGEST_DEFAULT_UPLOAD_TYPE", 2)
    AUTO_INGEST_DEFAULT_GROUP_ID: str | None = get_optional_str_env("AUTO_INGEST_DEFAULT_GROUP_ID")
    AUTO_INGEST_DEFAULT_CUSTOM_CARD_ID: int | None = get_optional_int_env(
        "AUTO_INGEST_DEFAULT_CUSTOM_CARD_ID"
    )
    AUTO_INGEST_DEFAULT_METHOD_TYPE: int | None = get_optional_int_env(
        "AUTO_INGEST_DEFAULT_METHOD_TYPE"
    )

    # S3 / AWS
    AWS_REGION: str = os.getenv("AWS_REGION", "us-east-1")
    S3_BUCKET_NAME: str = os.getenv("S3_BUCKET_NAME", "")
    S3_BUCKET_REGION: str = os.getenv("S3_BUCKET_REGION", AWS_REGION)
    BEDROCK_EMBED_MODEL_ID: str = os.getenv(
        "BEDROCK_EMBED_MODEL_ID",
        "amazon.titan-embed-text-v2:0",
    )

    # Azure blob
    AZURE_BLOB_CONNECTION_STRING: str = os.getenv(
        "AZURE_BLOB_CONNECTION_STRING",
        os.getenv("BLOB_CONN_STRING", ""),
    )
    AZURE_BLOB_ACCOUNT_URL: str = os.getenv("AZURE_BLOB_ACCOUNT_URL", "")
    AZURE_BLOB_CONTAINER_NAME: str = os.getenv(
        "AZURE_BLOB_CONTAINER_NAME",
        os.getenv("BLOB_CONTAINER_NAME", ""),
    )
    AZURE_BLOB_SAS_TOKEN: str = os.getenv("AZURE_BLOB_SAS_TOKEN", "")
    AZURE_BLOB_VERIFY_SSL: bool = get_bool_env("AZURE_BLOB_VERIFY_SSL", True)

    # Azure Search
    AZURE_SEARCH_ENDPOINT: str = os.getenv("AZURE_SEARCH_ENDPOINT", "")
    AZURE_SEARCH_CRT_KEY: str = os.getenv("AZURE_SEARCH_CRT_KEY", "")
    AZURE_SEARCH_INDX_NAME: str = os.getenv("AZURE_SEARCH_INDX_NAME", "")
    AZURE_SEARCH_VERSION: str = os.getenv("AZURE_SEARCH_VERSION", "2023-11-01")
    AZURE_SEARCH_TOP: int = get_int_env("AZURE_SEARCH_TOP", 10)
    AZURE_SEARCH_SDK: bool = get_bool_env("AZURE_SEARCH_SDK", False)

    # OpenSearch
    OPENSEARCH_HOST: str = os.getenv("OPENSEARCH_HOST", "")
    OPENSEARCH_PORT: int = get_int_env("OPENSEARCH_PORT", 443)
    OPENSEARCH_INDEX_NAME: str = os.getenv("OPENSEARCH_INDEX_NAME", "document-index")
    OPENSEARCH_USERNAME: str = os.getenv("OPENSEARCH_USERNAME", "")
    OPENSEARCH_PASSWORD: str = os.getenv("OPENSEARCH_PASSWORD", "")
    OPENSEARCH_USE_SSL: bool = get_bool_env("OPENSEARCH_USE_SSL", True)

    # Embedding
    AZURE_EMBED_API_BASE: str = os.getenv("AZURE_EMBED_API_BASE", "")
    AZURE_EMBED_API_KEY: str = os.getenv("AZURE_EMBED_API_KEY", "")
    AZURE_EMBED_API_VERSION: str = os.getenv("AZURE_EMBED_API_VERSION", "")
    AZURE_EMBED_DEPLOY_NAME: str = os.getenv("AZURE_EMBED_DEPLOY_NAME", "")
    AZURE_EMBED_SDK: bool = get_bool_env("AZURE_EMBED_SDK", True)

    # Document Intelligence
    AZURE_DOC_INTEL_API_ACTION: str = os.getenv("AZURE_DOC_INTEL_API_ACTION", "analyze")
    AZURE_DOC_INTEL_API_ENDPOINT: str = os.getenv("AZURE_DOC_INTEL_API_ENDPOINT", "")
    AZURE_DOC_INTEL_API_KEY: str = os.getenv("AZURE_DOC_INTEL_API_KEY", "")
    AZURE_DOC_INTEL_API_MODEL: str = os.getenv("AZURE_DOC_INTEL_API_MODEL", "prebuilt-layout")
    AZURE_DOC_INTEL_API_VERSION: str = os.getenv("AZURE_DOC_INTEL_API_VERSION", "")
    AZURE_DOC_INTEL_DELAY: int = get_int_env("AZURE_DOC_INTEL_DELAY", 5)
    AZURE_DOC_INTEL_MODEL: str = os.getenv("AZURE_DOC_INTEL_MODEL", "prebuilt-layout")
    AZURE_DOC_INTEL_TYPE: str = os.getenv("AZURE_DOC_INTEL_TYPE", "1")
    AZURE_DOC_INTEL_SDK: bool = get_bool_env("AZURE_DOC_INTEL_SDK", True)

    # Chunking and retry
    SPLIT_SEPARATOR: str = "\n\n"
    CHUNK_SIZE: int = get_int_env("CHUNK_SIZE", 2000)
    CHUNK_OVERLAP: int = get_int_env("CHUNK_OVERLAP", 200)
    NEW_CHUNK_SIZE: int = get_int_env("NEW_CHUNK_SIZE", 1500)
    NEW_CHUNK_OVERLAP: int = get_int_env("NEW_CHUNK_OVERLAP", 150)
    RECURSIVE_TEXT_SPLITTER: bool = get_bool_env("RECURSIVE_TEXT_SPLITTER", True)
    SPLIT_BATCH_SIZE: int = get_int_env("SPLIT_BATCH_SIZE", 100)
    DELAY: float = float(os.getenv("DELAY", "0.1"))

    # Misc
    LLM_CONFIG: Dict[str, Any] = {"temperature": 0, "max_tokens": None}


logging.basicConfig(
    level=getattr(logging, Settings.LOG_LEVEL, logging.INFO),
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger.setLevel(getattr(logging, Settings.LOG_LEVEL, logging.INFO))





