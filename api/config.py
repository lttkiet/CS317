import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    api_key: str
    database_url: str
    kafka_servers: str = "kafka:9092"
    kafka_topic: str = "transactions_topic"
    label_api_key: str = ""

    @classmethod
    def from_env(cls):
        key = os.environ.get("API_KEY", "")
        if len(key) < 32:
            raise ValueError("API_KEY must contain at least 32 characters")
        operator_key = os.environ.get("LABEL_API_KEY", "")
        if operator_key and (len(operator_key) < 32 or operator_key == key):
            raise ValueError(
                "LABEL_API_KEY must be a distinct secret of at least 32 characters"
            )
        return cls(
            key,
            os.environ["DATABASE_URL"],
            os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            os.environ.get("KAFKA_TOPIC", "transactions_topic"),
            operator_key,
        )
