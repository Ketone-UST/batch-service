import base64
import hashlib
import hmac
from email.utils import formatdate
from urllib.parse import urlsplit, urlunsplit

import boto3
import requests

from models.common_models import FileDetail
from settings import Settings


class BaseStorageManager:
    def ensure_blob_url(self, filedetail: FileDetail) -> str:
        raise NotImplementedError

    def get_processing_url(self, filedetail: FileDetail) -> str:
        raise NotImplementedError

    def download_file(self, filedetail: FileDetail) -> bytes:
        download_url = self.get_processing_url(filedetail)
        response = self._http_get(download_url)
        response.raise_for_status()
        return response.content

    @staticmethod
    def _http_get(url: str, headers: dict[str, str] | None = None) -> requests.Response:
        session = requests.Session()
        session.trust_env = False
        return session.get(
            url,
            headers=headers,
            timeout=60,
            verify=Settings.AZURE_BLOB_VERIFY_SSL,
        )

    @staticmethod
    def _sanitize_url(value: str) -> str:
        sanitized = value.strip().strip('"').strip("'")
        while sanitized.endswith("%22") or sanitized.endswith("%27"):
            sanitized = sanitized[:-3]
        return sanitized


class S3StorageManager(BaseStorageManager):
    def __init__(self) -> None:
        self.s3_client = boto3.client("s3", region_name=Settings.S3_BUCKET_REGION)

    def ensure_blob_url(self, filedetail: FileDetail) -> str:
        if filedetail.blob_url:
            return self._sanitize_url(filedetail.blob_url)

        bucket_name = Settings.S3_BUCKET_NAME
        if not bucket_name:
            raise ValueError("Missing bucket name for S3 document")

        key_parts = [part.strip("/") for part in [filedetail.bucket_name, filedetail.file_name] if part]
        object_key = "/".join(key_parts)
        if not object_key:
            raise ValueError("Missing object key for S3 document")

        blob_url = f"https://{bucket_name}.s3.amazonaws.com/{object_key}"
        filedetail.blob_url = blob_url
        return blob_url

    def get_processing_url(self, filedetail: FileDetail) -> str:
        blob_url = self.ensure_blob_url(filedetail)
        bucket_name, object_key = self.parse_s3_url(blob_url)
        return self.s3_client.generate_presigned_url(
            "get_object",
            Params={"Bucket": bucket_name, "Key": object_key},
            ExpiresIn=3600,
        )

    @staticmethod
    def parse_s3_url(url: str) -> tuple[str, str]:
        parts = urlsplit(url)
        if parts.scheme not in {"http", "https", "s3"}:
            raise ValueError("Invalid S3 URL scheme")

        bucket = parts.netloc.split(".")[0] if parts.netloc else ""
        key = parts.path.lstrip("/")
        if not bucket or not key:
            raise ValueError("Invalid S3 URL format")
        return bucket, key


class AzureBlobStorageManager(BaseStorageManager):
    def ensure_blob_url(self, filedetail: FileDetail) -> str:
        if filedetail.blob_url:
            return self._append_sas_if_required(self._sanitize_url(filedetail.blob_url))

        account_url = self._get_account_url()
        if not account_url or not Settings.AZURE_BLOB_CONTAINER_NAME:
            raise ValueError("Azure blob storage configuration is incomplete")

        blob_parts = [
            account_url.rstrip("/"),
            Settings.AZURE_BLOB_CONTAINER_NAME.strip("/"),
            *(part.strip("/") for part in [filedetail.bucket_name, filedetail.file_name] if part),
        ]
        blob_url = "/".join(blob_parts)
        blob_url = self._append_sas_if_required(blob_url)
        filedetail.blob_url = blob_url
        return blob_url

    def get_processing_url(self, filedetail: FileDetail) -> str:
        return self.ensure_blob_url(filedetail)

    def download_file(self, filedetail: FileDetail) -> bytes:
        blob_url = self.ensure_blob_url(filedetail)
        if urlsplit(blob_url).query:
            return super().download_file(filedetail)
        if Settings.AZURE_BLOB_CONNECTION_STRING:
            return self._download_with_shared_key(blob_url)
        return super().download_file(filedetail)

    def _append_sas_if_required(self, blob_url: str) -> str:
        sanitized_url = self._sanitize_url(blob_url)
        if not Settings.AZURE_BLOB_SAS_TOKEN:
            return sanitized_url

        parts = urlsplit(sanitized_url)
        if parts.query:
            return sanitized_url

        query = self._sanitize_url(Settings.AZURE_BLOB_SAS_TOKEN).lstrip("?")
        return urlunsplit((parts.scheme, parts.netloc, parts.path, query, parts.fragment))

    @staticmethod
    def _parse_connection_string() -> dict[str, str]:
        parts: dict[str, str] = {}
        for item in Settings.AZURE_BLOB_CONNECTION_STRING.split(";"):
            if "=" in item:
                key, value = item.split("=", 1)
                parts[key] = value.strip().strip('"').strip("'")
        return parts

    @classmethod
    def _get_account_url(cls) -> str:
        if Settings.AZURE_BLOB_ACCOUNT_URL:
            return Settings.AZURE_BLOB_ACCOUNT_URL

        connection_parts = cls._parse_connection_string()
        account_name = connection_parts.get("AccountName")
        endpoint_suffix = connection_parts.get("EndpointSuffix", "core.windows.net")
        if account_name:
            return f"https://{account_name}.blob.{endpoint_suffix}"
        return ""

    @staticmethod
    def _parse_blob_reference(blob_url: str) -> tuple[str, str, str]:
        parts = urlsplit(blob_url)
        path = parts.path.lstrip("/")
        if not path:
            raise ValueError("Azure blob URL is missing container/blob path")

        path_parts = path.split("/", 1)
        if len(path_parts) != 2 or not path_parts[0] or not path_parts[1]:
            raise ValueError("Azure blob URL must include container and blob name")
        return parts.netloc, path_parts[0], path_parts[1]

    @classmethod
    def _download_with_shared_key(cls, blob_url: str) -> bytes:
        connection_parts = cls._parse_connection_string()
        account_name = connection_parts.get("AccountName")
        account_key = connection_parts.get("AccountKey")
        if not account_name or not account_key:
            raise ValueError("Azure blob connection string is missing AccountName or AccountKey")

        _, container_name, blob_name = cls._parse_blob_reference(blob_url)
        x_ms_date = formatdate(usegmt=True)
        x_ms_version = "2021-12-02"
        canonicalized_headers = f"x-ms-date:{x_ms_date}\nx-ms-version:{x_ms_version}"
        canonicalized_resource = f"/{account_name}/{container_name}/{blob_name}"
        string_to_sign = "\n".join(
            [
                "GET",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                canonicalized_headers,
                canonicalized_resource,
            ]
        )
        decoded_key = base64.b64decode(account_key)
        signature = base64.b64encode(
            hmac.new(decoded_key, string_to_sign.encode("utf-8"), hashlib.sha256).digest()
        ).decode("utf-8")
        headers = {
            "x-ms-date": x_ms_date,
            "x-ms-version": x_ms_version,
            "Authorization": f"SharedKey {account_name}:{signature}",
        }
        response = cls._http_get(blob_url, headers=headers)
        response.raise_for_status()
        return response.content
