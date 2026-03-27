import json
from typing import Any

from models.request_models import DocumentSearchRequest
from models.response_models import DocumentSearchResponse, SearchHitResponse
from settings import Settings


class SearchQueryService:
    def __init__(self, search_service, embedding_service) -> None:
        self.search_service = search_service
        self.embedding_service = embedding_service

    def search_documents(self, request: DocumentSearchRequest) -> DocumentSearchResponse:
        if Settings.SEARCH_PROVIDER == "azure":
            return self._search_azure(request)
        if Settings.SEARCH_PROVIDER == "opensearch":
            return self._search_opensearch(request)
        raise ValueError(f"Unsupported search provider: {Settings.SEARCH_PROVIDER}")

    def _search_azure(self, request: DocumentSearchRequest) -> DocumentSearchResponse:
        top = request.top or Settings.AZURE_SEARCH_TOP
        raw_top = max(top, 50) if self._requires_azure_post_filter(request) else top
        query_vector = self.embedding_service.embed_content(request.user_latest_query)
        payload: dict[str, Any] = {
            "search": request.user_latest_query,
            "top": raw_top,
            "select": "id,content,metadata,filterable_metadata",
            "vectorQueries": [
                {
                    "kind": "vector",
                    "vector": query_vector,
                    "fields": "content_vector",
                    "k": raw_top,
                }
            ],
        }

        filter_expression = self._build_azure_filter(request)
        if filter_expression:
            payload["filter"] = filter_expression

        raw_response = self.search_service.search_in_doc_from_vectorstore(payload)
        raw_results = raw_response.get("results", {}).get("value", [])
        results = [self._parse_azure_hit(hit) for hit in raw_results]
        results = self._apply_azure_post_filters(results, request)
        return DocumentSearchResponse(
            query=request.user_latest_query,
            count=min(len(results), top),
            results=results[:top],
        )

    def _search_opensearch(self, request: DocumentSearchRequest) -> DocumentSearchResponse:
        top = request.top or Settings.AZURE_SEARCH_TOP
        payload = {
            "size": top,
            "_source": ["content", "metadata", "filterable_metadata"],
            "query": {
                "bool": {
                    "must": [
                        {
                            "match": {
                                "content": request.user_latest_query,
                            }
                        }
                    ],
                    "filter": self._build_opensearch_filters(request),
                }
            },
        }

        raw_response = self.search_service.search_in_doc_from_vectorstore(payload)
        raw_results = raw_response.get("hits", {}).get("hits", [])
        results = [self._parse_opensearch_hit(hit) for hit in raw_results]
        return DocumentSearchResponse(
            query=request.user_latest_query,
            count=len(results),
            results=results,
        )

    @classmethod
    def _build_azure_filter(cls, request: DocumentSearchRequest) -> str | None:
        filters: list[str] = [
            "filterable_metadata/user_name eq "
            f"'{cls._escape_odata_string(request.user_name)}'"
        ]
        if request.group_id:
            filters.append(
                "filterable_metadata/group_id eq "
                f"'{cls._escape_odata_string(request.group_id)}'"
            )
        if request.file_name:
            filters.append(
                "filterable_metadata/filename eq "
                f"'{cls._escape_odata_string(request.file_name)}'"
            )
        return " and ".join(filters) if filters else None

    @staticmethod
    def _build_opensearch_filters(request: DocumentSearchRequest) -> list[dict[str, Any]]:
        filters: list[dict[str, Any]] = [
            {"term": {"filterable_metadata.user_name": request.user_name}}
        ]
        if request.group_id:
            filters.append({"term": {"filterable_metadata.group_id": request.group_id}})
        if request.file_id:
            filters.append({"term": {"filterable_metadata.file_id": request.file_id}})
        if request.file_name:
            filters.append({"term": {"filterable_metadata.filename": request.file_name}})
        if request.custom_card_id is not None:
            filters.append(
                {"term": {"filterable_metadata.custom_card_id": request.custom_card_id}}
            )
        if request.upload_type is not None:
            filters.append(
                {"term": {"filterable_metadata.upload_type": request.upload_type}}
            )
        return filters

    @staticmethod
    def _parse_azure_hit(hit: dict[str, Any]) -> SearchHitResponse:
        metadata = hit.get("metadata")
        if isinstance(metadata, str):
            try:
                metadata = json.loads(metadata)
            except json.JSONDecodeError:
                metadata = {"raw": metadata}

        return SearchHitResponse(
            document_id=hit.get("id", ""),
            score=hit.get("@search.score"),
            content=hit.get("content", ""),
            metadata=metadata,
            filterable_metadata=hit.get("filterable_metadata"),
        )

    @staticmethod
    def _parse_opensearch_hit(hit: dict[str, Any]) -> SearchHitResponse:
        source = hit.get("_source", {})
        metadata = source.get("metadata")
        if isinstance(metadata, str):
            try:
                metadata = json.loads(metadata)
            except json.JSONDecodeError:
                metadata = {"raw": metadata}

        return SearchHitResponse(
            document_id=hit.get("_id", ""),
            score=hit.get("_score"),
            content=source.get("content", ""),
            metadata=metadata,
            filterable_metadata=source.get("filterable_metadata"),
        )

    @staticmethod
    def _requires_azure_post_filter(request: DocumentSearchRequest) -> bool:
        return (
            request.file_id is not None
            or request.custom_card_id is not None
            or request.upload_type is not None
        )

    @classmethod
    def _apply_azure_post_filters(
        cls,
        results: list[SearchHitResponse],
        request: DocumentSearchRequest,
    ) -> list[SearchHitResponse]:
        filtered = results
        if request.file_id is not None:
            filtered = [
                result for result in filtered if cls._metadata_value(result, "file_id") == request.file_id
            ]
        if request.custom_card_id is not None:
            filtered = [
                result
                for result in filtered
                if cls._normalize_int(cls._metadata_value(result, "custom_card_id"))
                == request.custom_card_id
            ]
        if request.upload_type is not None:
            filtered = [
                result
                for result in filtered
                if cls._normalize_int(cls._metadata_value(result, "upload_type"))
                == request.upload_type
            ]
        return filtered

    @staticmethod
    def _metadata_value(result: SearchHitResponse, key: str) -> Any:
        metadata = result.metadata or {}
        if isinstance(metadata, dict):
            return metadata.get(key)
        return None

    @staticmethod
    def _normalize_int(value: Any) -> int | None:
        if value in {None, ""}:
            return None
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _escape_odata_string(value: str) -> str:
        return value.replace("'", "''")
