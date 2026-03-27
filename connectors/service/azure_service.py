import base64
import json
import logging
import re
import time
from typing import Dict, List

import requests
from azure.core.credentials import AzureKeyCredential
from connectors.service.service_connector import RagService
from langchain.text_splitter import RecursiveCharacterTextSplitter

from settings import Settings


class AzureService(RagService):
    def __init__(self, service_type, **kwargs):
        if service_type == "document_intelligence":
            self.docIntel_endpoint = kwargs["doc_intel_url"]
            self.docIntel_key = kwargs["doc_intel_key"]
            self.docIntel_model = kwargs["doc_intel_deploy_name"]
            self.docIntel_version = kwargs["doc_intel_version"]
            self.docIntel_action = kwargs["doc_intel_action"]
            self.docIntel_sdk = bool(kwargs["doc_intel_sdk"])
            self.credential = kwargs["credential"]
            self.docIntel_type = int(kwargs["doc_intel_type"])
            self.polling_interval = int(kwargs["polling_interval"])
            self.mode = "markdown"
            self.analysis_features = None
            logging.info("Document Intelligence service initialized successfully")
        elif service_type == "embedding":
            self.chunk_size = kwargs.get("chunk_size", [""])
            self.embedding_url = kwargs.get("embedding_url", [""])
            self.embedding_key = kwargs.get("embedding_key", [""])
            self.embedding_api_version = kwargs.get("embedding_api_version", [""])
            self.embedding_deploy_name = kwargs.get("embedding_deploy_name", [""])
            self.embedding_sdk = bool(kwargs.get("embedding_sdk"))
        elif service_type == "search":
            self.azure_search_endpoint = kwargs.get("azure_search_endpoint", [""])
            self.azure_search_key = kwargs.get("azure_search_key", [""])
            self.azure_search_index_name = kwargs.get("azure_search_index_name", [""])
            self.azure_search_version = kwargs.get("azure_search_version", [""])
            self.azure_search_top = int(kwargs.get("azure_search_top", [""]))
            self.azure_search_sdk = bool(kwargs.get("azure_search_sdk"))
        elif service_type == "llm":
            self.openai_api_version = kwargs.get("openai_api_version", [""])
            self.openai_deployment_name = kwargs.get("openai_deployment_name", [""])
            self.openai_api_key = kwargs.get("openai_api_key", [""])
            self.azure_endpoint = kwargs.get("azure_endpoint", [""])
            self.results_config = kwargs.get("results_config", [""])
            self.model_version = kwargs.get("model_version", [""])
            self.model_name = kwargs.get("model_name", [""])
        elif service_type == "upload":
            self.azure_cognitive_search_service_name = kwargs.get(
                "azure_cognitive_search_service_name", [""]
            )
            self.azure_cognitive_search_api_key = kwargs.get(
                "azure_cognitive_search_api_key", [""]
            )
            self.azure_cognitive_search_api_version = kwargs.get(
                "azure_cognitive_search_api_version", [""]
            )
            self.azure_cognitive_search_indexer_name = kwargs.get(
                "azure_cognitive_search_indexer_name", [""]
            )
        else:
            self.chunk_overlap = kwargs.get("chunk_overlap", [""])
            self.separator = kwargs.get("separator", [""])
            self.chunk_size = kwargs.get("chunk_size", [""])

    def send_analyze_request(self, document_input, is_url: bool = True):
        try:
            logging.info("Sending analyze request to Form Recognizer...")

            if self.docIntel_sdk:
                logging.info("Calling Azure SDK - Doc Intel")
                from azure.ai.documentintelligence import DocumentIntelligenceClient
                from azure.ai.documentintelligence.models import AnalyzeDocumentRequest

                base_url = "/".join(self.docIntel_endpoint.split("/")[:3])
                document_intelligence_client = DocumentIntelligenceClient(
                    endpoint=base_url,
                    credential=AzureKeyCredential(self.docIntel_key),
                )

                if is_url:
                    poller = document_intelligence_client.begin_analyze_document(
                        self.docIntel_model,
                        AnalyzeDocumentRequest(url_source=document_input),
                    )
                else:
                    poller = document_intelligence_client.begin_analyze_document(
                        self.docIntel_model,
                        document_input,
                    )
                response = poller.result()
                logging.info("Received response from Azure SDK doc intel")
                return response.content

            logging.info("Calling Azure API Doc-Intel")
            url = f"{self.docIntel_endpoint}/{self.docIntel_model}:{self.docIntel_action}"
            logging.info(f"Azure Doc-Intel API URL : {url}")
            params = {"api-version": self.docIntel_version}
            headers = {
                "Content-Type": "application/json",
                "Ocp-Apim-Subscription-Key": self.docIntel_key,
            }
            body = (
                {"urlSource": document_input}
                if is_url
                else {"base64Source": base64.b64encode(document_input).decode("utf-8")}
            )
            response = requests.post(url, headers=headers, params=params, json=body)

            if response.status_code == 202:
                operation_location = response.headers.get("Operation-Location")
                logging.info(f"Analyze request successful. Poll URL: {operation_location}")
                return operation_location

            logging.error(f"Analyze request failed: {response.status_code} {response.text}")
            raise Exception(f"Analyze request failed: {response.status_code} {response.text}")
        except Exception as e:
            logging.exception("Failed to send analyze request.")
            raise e

    def poll_analyze_results(self, operation_location):
        try:
            polling_interval = self.polling_interval
            logging.info("Polling for analysis results...")
            headers = {"Ocp-Apim-Subscription-Key": self.docIntel_key}

            while True:
                response = requests.get(operation_location, headers=headers)

                if response.status_code == 200:
                    analysis_result = response.json()
                    status = analysis_result.get("status")

                    if status == "succeeded":
                        logging.info("Analysis completed successfully!")
                        return analysis_result.get("analyzeResult", {}).get("content", "")
                    if status == "failed":
                        error_message = self._format_doc_intel_failure(analysis_result)
                        logging.error("Analysis failed. %s", error_message)
                        raise Exception(error_message)

                    logging.info("Analysis in progress... Retrying in %s seconds.", polling_interval)
                    time.sleep(polling_interval)
                else:
                    logging.error(f"Failed to fetch results: {response.status_code} {response.text}")
                    raise Exception(f"Failed to fetch results: {response.status_code} {response.text}")
        except Exception as e:
            logging.exception("Error while polling analysis results.")
            raise e

    @staticmethod
    def _format_doc_intel_failure(analysis_result: dict) -> str:
        error = analysis_result.get("error") or {}
        code = error.get("code") or "unknown"
        message = error.get("message") or "Document Intelligence analysis failed."
        inner_error = error.get("innererror") or error.get("innerError") or {}

        details = []
        if inner_error.get("code"):
            details.append(f"inner_code={inner_error['code']}")
        if inner_error.get("message"):
            details.append(f"inner_message={inner_error['message']}")

        detail_suffix = f" ({', '.join(details)})" if details else ""
        return f"Analysis failed: code={code} message={message}{detail_suffix}"

    def read_documents(self, document_path, is_url: bool = True, max_retries=3) -> List:
        attempts = 0
        while attempts <= max_retries:
            attempts += 1
            try:
                if self.docIntel_sdk:
                    logging.info("Calling Azure SDK")
                    return self.send_analyze_request(document_path, is_url=is_url)

                logging.info("Calling Azure API")
                operation_location = self.send_analyze_request(document_path, is_url=is_url)
                return self.poll_analyze_results(operation_location)
            except Exception as e:
                if attempts <= max_retries:
                    time.sleep(float(Settings.DELAY))
                    logging.info(f"Retrying doc intel - attempts : {attempts}")
                else:
                    logging.error("Document analysis failed.")
                    raise e

    def split_documents(self, documents, splitter_type="recursive"):
        logging.info("Entering Splitting documents...")
        try:
            if splitter_type == "recursive":
                text_splitter = RecursiveCharacterTextSplitter(
                    chunk_size=self.chunk_size,
                    chunk_overlap=self.chunk_overlap,
                    length_function=len,
                    is_separator_regex=False,
                )
            splits = text_splitter.split_text(documents)
            logging.debug("Splitting documents completed.")
            return splits
        except Exception:
            logging.debug("Error occurred while splitting documents.", exc_info=True)

    def embed_content(self, content):
        try:
            text = re.sub(r"\s+", " ", content).strip()

            if self.embedding_sdk:
                logging.info("Calling Azure SDK EMBED")
                try:
                    from openai import AzureOpenAI

                    client = AzureOpenAI(
                        api_key=self.embedding_key,
                        api_version=self.embedding_api_version,
                        azure_endpoint=self.embedding_url,
                    )
                    return client.embeddings.create(
                        input=[text],
                        model=self.embedding_deploy_name,
                    ).data[0].embedding
                except ModuleNotFoundError:
                    logging.warning(
                        "openai package is not installed. Falling back to Azure embedding REST API."
                    )
                except Exception as exc:
                    logging.warning(
                        "Azure embedding SDK call failed. Falling back to REST API. error=%s",
                        str(exc),
                    )

            logging.info("Calling Azure API EMBED")
            url = (
                f"{self.embedding_url}/openai/deployments/"
                f"{self.embedding_deploy_name}/embeddings?api-version={self.embedding_api_version}"
            )
            headers = {
                "Content-Type": "application/json",
                "api-key": self.embedding_key,
            }
            response = requests.post(url, headers=headers, json={"input": text})
            response.raise_for_status()
            response_data = response.json()

            if "data" in response_data and response_data["data"]:
                return response_data["data"][0]["embedding"]
            raise ValueError("No embedding data found in the response.")
        except requests.exceptions.RequestException as req_err:
            logging.error("Request error occurred while calling embedding API.", exc_info=True)
            raise req_err
        except ValueError as val_err:
            logging.error("Value error: %s", val_err, exc_info=True)
            raise val_err
        except Exception as e:
            logging.error("An unexpected error occurred while calling embedding API.", exc_info=True)
            raise e

    def post_documents_to_index(self, documents: List[Dict], max_retries=3) -> Dict:
        attempts = 0
        while attempts <= max_retries:
            attempts += 1
            azure_documents = [
                {
                    "@search.action": "upload",
                    "id": document["id"],
                    "content": document["content"],
                    "content_vector": document["content_vector"],
                    "metadata": json.dumps(document.get("metadata", {})),
                    "filterable_metadata": document.get("filterable_metadata", {}),
                }
                for document in documents
            ]
            if self.azure_search_sdk:
                logging.info("Calling Azure SDK Cognitive Search Index")
                try:
                    from azure.search.documents import SearchClient

                    search_client = SearchClient(
                        endpoint=self.azure_search_endpoint,
                        index_name=self.azure_search_index_name,
                        credential=AzureKeyCredential(self.azure_search_key),
                    )
                    results = search_client.upload_documents(documents=azure_documents)
                    formatted_results = []
                    for result in results:
                        formatted_results.append(
                            {
                                "document_id": result.key,
                                "status": "Success" if result.succeeded else "Failed",
                                "status_code": result.status_code,
                                "error_message": result.error_message if not result.succeeded else None,
                            }
                        )
                    return formatted_results
                except Exception as e:
                    if attempts < max_retries:
                        time.sleep(float(Settings.DELAY))
                        logging.info(f"Retrying posting to index - attempts : {attempts}")
                    else:
                        logging.error(f"Error while posting to index : {str(e)}")
                        raise e

            logging.info("Calling Azure API Cognitive Search Index")
            url = f"{self.azure_search_endpoint}/indexes/{self.azure_search_index_name}/docs/index?api-version={self.azure_search_version}"
            headers = {
                "Content-Type": "application/json",
                "api-key": self.azure_search_key,
            }
            body = {"value": azure_documents}
            try:
                response = requests.post(url, headers=headers, json=body)
                response.raise_for_status()
                logging.info(f"Response after Posting to Index : {response.json()}")
                return response.json()
            except Exception as e:
                if attempts < max_retries:
                    time.sleep(float(Settings.DELAY))
                    logging.info(f"Retrying posting to index - attempts : {attempts}")
                else:
                    logging.error("An unexpected error occurred while indexing documents.", exc_info=True)
                    response_json = response.json()
                    error_message = response_json.get("error", {}).get("message", str(e))
                    raise Exception(error_message)

    def search_in_doc_from_vectorstore(self, search_payload):
        logging.debug("Started searching in index.")
        try:
            search_endpoint = f"{self.azure_search_endpoint}/indexes/{self.azure_search_index_name}/docs/search?api-version={self.azure_search_version}"
            search_headers = {
                "Content-Type": "application/json",
                "api-key": self.azure_search_key,
            }
            logging.debug(f"Search payload: {json.dumps(search_payload)}")
            response = requests.post(
                search_endpoint,
                headers=search_headers,
                json=search_payload,
            )

            if not response.ok:
                logging.error(f"Search error: {response.status_code}")
                logging.error(f"Error response: {response.text}")
                response.raise_for_status()

            search_result = response.json()
            logging.debug(
                "Search completed. Found %s results.",
                len(search_result.get("value", [])) if search_result.get("value") else 0,
            )
            return {"results": search_result}
        except Exception as e:
            logging.error("Error occurred while searching documents in vector store.", exc_info=True)
            raise e

    def run_indexer(self):
        search_service_name = self.azure_cognitive_search_service_name
        api_key = self.azure_cognitive_search_api_key
        indexer_name = self.azure_cognitive_search_indexer_name
        api_version = self.azure_cognitive_search_api_version
        search_endpoint = f"https://{search_service_name}.search.windows.net"
        logging.info(f"Indexer endpoint : {search_endpoint}")
        headers = {
            "Content-Type": "application/json",
            "api-key": api_key,
        }
        logging.info(f"headers : {headers}")

        try:
            run_indexer_url = f"{search_endpoint}/indexers/{indexer_name}/run?api-version={api_version}"
            logging.info(f"Run Indexer URL : {run_indexer_url}")
            run_response = requests.post(run_indexer_url, headers=headers)
            logging.info(f"Run Response : {run_response}")

            if run_response.status_code == 202:
                logging.info(f"Indexer '{indexer_name}' has started running!")
            else:
                logging.info(
                    f"Failed to run indexer '{indexer_name}'. Status code: {run_response.status_code}"
                )
                logging.info(run_response.json())
                return run_response.json()

            status_url = f"{search_endpoint}/indexers/{indexer_name}/status?api-version={api_version}"
            while True:
                time.sleep(15)
                status_response = requests.get(status_url, headers=headers, verify=False)
                if status_response.status_code == 200:
                    status = status_response.json()
                    logging.info(f"Indexer '{indexer_name}' execution status: {status['lastResult']['status']}")
                    if status["lastResult"]["status"] in ["success", "transientFailure", "persistentFailure"]:
                        break
                else:
                    logging.info(f"Failed to get indexer status. Status code: {status_response.status_code}")
                    logging.info(status_response.json())
                    return status_response.json()

            if status["lastResult"]["status"] == "success":
                logging.info(f"Indexer '{indexer_name}' ran successfully.")
                return status["lastResult"]["status"]

            logging.info(f"Indexer '{indexer_name}' failed with status: {status['lastResult']['status']}")
            return status["lastResult"]["status"]
        except Exception as e:
            raise e

    def call_llm(self, payload: dict) -> dict:
        try:
            logging.info("Sending request to Azure OpenAI LLM.")
            if not self.azure_endpoint.endswith("/"):
                self.azure_endpoint += "/"

            url = f"{self.azure_endpoint}openai/deployments/{self.openai_deployment_name}/chat/completions?api-version={self.openai_api_version}"
            headers = {
                "Content-Type": "application/json",
                "api-key": self.openai_api_key,
            }
            logging.info(f"Request URL: {url}")
            response = requests.post(url, headers=headers, data=json.dumps(payload))

            if response.status_code == 200:
                response_data = response.json()
                logging.info("Successfully received response from Azure OpenAI API.")
                return {
                    "message_content": response_data["choices"][0]["message"]["content"],
                    "completion_tokens": response_data["usage"]["completion_tokens"],
                    "prompt_tokens": response_data["usage"]["prompt_tokens"],
                }

            logging.error(f"API request failed with status {response.status_code}: {response.text}")
            raise Exception(f"API request failed with status {response.status_code}: {response.text}")
        except Exception as e:
            logging.error("Error occurred while processing the Azure OpenAI API request.", exc_info=True)
            raise e

    def upload_documents(self, file):
        raise NotImplementedError

    def async_data_update(self, data):
        raise NotImplementedError

    def sync_data_update(self, data):
        return NotImplementedError
