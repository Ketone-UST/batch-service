from typing import Any

from opensearchpy import OpenSearch, RequestsHttpConnection, helpers

from settings import Settings


class OpenSearchService:
    def __init__(self) -> None:
        http_auth = None
        if Settings.OPENSEARCH_USERNAME and Settings.OPENSEARCH_PASSWORD:
            http_auth = (Settings.OPENSEARCH_USERNAME, Settings.OPENSEARCH_PASSWORD)

        self.client = OpenSearch(
            hosts=[
                {
                    "host": Settings.OPENSEARCH_HOST,
                    "port": Settings.OPENSEARCH_PORT,
                }
            ],
            http_auth=http_auth,
            use_ssl=Settings.OPENSEARCH_USE_SSL,
            verify_certs=Settings.OPENSEARCH_USE_SSL,
            connection_class=RequestsHttpConnection,
        )
        self.index_name = Settings.OPENSEARCH_INDEX_NAME

    def post_documents_to_index(self, documents: list[dict[str, Any]]) -> dict[str, Any]:
        actions = [
            {
                "_op_type": "index",
                "_index": self.index_name,
                "_id": document["id"],
                "_source": document,
            }
            for document in documents
        ]
        success, errors = helpers.bulk(self.client, actions, raise_on_error=False)
        return {"indexed_count": success, "errors": errors}

    def search_in_doc_from_vectorstore(self, search_payload: dict[str, Any]) -> dict[str, Any]:
        return self.client.search(index=self.index_name, body=search_payload)
