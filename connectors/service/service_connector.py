from abc import ABC, abstractmethod
from typing import Optional, List, Dict


class RagService(ABC):

    @abstractmethod
    def upload_documents(self, file): pass

    @abstractmethod
    def read_documents(self, file): pass

    @abstractmethod
    def split_documents(self, document): pass

    @abstractmethod
    def embed_content(self, content): pass

    @abstractmethod
    def post_documents_to_index(self, document: list, metadata: list): pass

    @abstractmethod
    def search_in_doc_from_vectorstore(self, embedded_query,filters): pass

    @abstractmethod
    def call_llm(self, extract, messages: list, query): pass

    @abstractmethod
    def async_data_update(self, data): pass
    
    @abstractmethod
    def sync_data_update(self, data): pass

    # @abstractmethod
    # def store_document_metadata(self, metadata_model): pass

    # @abstractmethod
    # def update_document_index(self, doc_id: str, created_by: str, index_name: str): pass
    #
    # @abstractmethod
    # def get_document_metadata(self, doc_id: str, created_by: str): pass
    #
    # @abstractmethod
    # def list_user_documents(self, created_by: str, group_id: Optional[str] = None) -> List[Dict]: pass

    # @abstractmethod
    # def delete_document_metadata(self, doc_id: str, created_by: str): pass
