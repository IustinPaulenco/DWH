from __future__ import annotations

import os
from dataclasses import dataclass, field

from dotenv import load_dotenv

load_dotenv()


def _get(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name, default)
    if value is not None:
        value = value.strip()
    return value or default


@dataclass(frozen=True)
class Settings:
    mongodb_uri: str = field(default_factory=lambda: _get("MONGODB_URI", "mongodb://localhost:27017"))
    mongodb_db: str = field(default_factory=lambda: _get("MONGODB_DB", "dwh"))

    api_host: str = field(default_factory=lambda: _get("API_HOST", "127.0.0.1"))
    api_port: int = field(default_factory=lambda: int(_get("API_PORT", "8080")))
    api_default_limit: int = field(default_factory=lambda: int(_get("API_DEFAULT_LIMIT", "20")))
    api_max_limit: int = field(default_factory=lambda: int(_get("API_MAX_LIMIT", "500")))

    ollama_host: str = field(default_factory=lambda: _get("OLLAMA_HOST", "https://ollama.com"))
    ollama_api_key: str | None = field(default_factory=lambda: _get("OLLAMA_API_KEY"))
    ollama_model: str = field(default_factory=lambda: _get("OLLAMA_MODEL", "gpt-oss:120b"))

    spark_master: str = field(default_factory=lambda: _get("SPARK_MASTER", "local[*]"))
    # spark needs a jvm; point at a java 17 home if the system default is newer
    spark_java_home: str | None = field(default_factory=lambda: _get("SPARK_JAVA_HOME"))
    spark_mongo_connector: str = field(
        default_factory=lambda: _get(
            "SPARK_MONGO_CONNECTOR",
            "org.mongodb.spark:mongo-spark-connector_2.13:10.4.0",
        )
    )


settings = Settings()
