import io
import pandas as pd
import csv
from typing import List
from langchain.text_splitter import RecursiveCharacterTextSplitter
from langchain_text_splitters import TokenTextSplitter

class DocumentPreprocessor:
    SUPPORTED_TEXT_FORMATS = {
        'csv': 'process_csv',
        'txt': 'process_txt'
    }
    
    def process_file(self, content: bytes, file_extension: str) -> str:
        """
        Process raw file content based on file extension.
        """
        processing_method = self.SUPPORTED_TEXT_FORMATS.get(file_extension)
        if processing_method:
            return getattr(self, processing_method)(content)
        else:
            raise ValueError(f"Unsupported file extension for preprocessor: {file_extension}")

    def chunk_text(self, text: str, recursive: bool, chunk_size: int, chunk_overlap: int) -> List[str]:
        """
        Split the text into chunks
        """
        # Use LangChain splitter for non-CSV text
        if recursive:
            text_splitter = RecursiveCharacterTextSplitter(
            chunk_size=chunk_size,
            chunk_overlap=chunk_overlap,
            length_function=len,
            is_separator_regex=False,
        )
        else:
            text_splitter = TokenTextSplitter(
                chunk_size=chunk_size,
                chunk_overlap=chunk_overlap,
            )   
        return text_splitter.split_text(text)

    @staticmethod
    def process_csv(file_content: bytes) -> str:
        """
        Process a CSV file and convert it to a string representation.
        """
        try:
            df = pd.read_csv(io.BytesIO(file_content))
            return df.to_csv(index=False)  # Convert to a clean CSV string without row indices
        except Exception as e:
            raise ValueError(f"Failed to process CSV: {e}")

    @staticmethod
    def process_txt(file_content: bytes) -> str:
        """
        Process a TXT file and return its content as a string.
        """
        try:
            return file_content.decode("utf-8")
        except UnicodeDecodeError as e:
            raise ValueError(f"Failed to decode TXT file: {e}")