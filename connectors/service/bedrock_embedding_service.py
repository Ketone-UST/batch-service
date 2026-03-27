import json
import re

import boto3

from settings import Settings


class BedrockEmbeddingService:
    def __init__(self) -> None:
        self.client = boto3.client("bedrock-runtime", region_name=Settings.AWS_REGION)
        self.model_id = Settings.BEDROCK_EMBED_MODEL_ID

    def embed_content(self, content: str) -> list[float]:
        text = re.sub(r"\s+", " ", content).strip()
        payload = json.dumps({"inputText": text})
        response = self.client.invoke_model(
            modelId=self.model_id,
            body=payload,
            accept="application/json",
            contentType="application/json",
        )
        response_body = json.loads(response["body"].read())

        if "embedding" in response_body:
            return response_body["embedding"]
        if "embeddingsByType" in response_body:
            float_embeddings = response_body["embeddingsByType"].get("float")
            if float_embeddings:
                return float_embeddings[0]

        raise ValueError("Unsupported Bedrock embedding response format")
