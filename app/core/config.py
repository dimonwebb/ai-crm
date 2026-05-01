from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file='.env', env_file_encoding='utf-8', extra='ignore')

    app_name: str = 'crm-recsys-mvp'
    app_host: str = '0.0.0.0'
    app_port: int = 8080

    openai_api_key: str
    openai_chat_model: str = 'gpt-4.1-mini'
    openai_embed_model: str = 'text-embedding-3-small'
    openai_enabled: bool = True
    openai_embed_max_rpm: int = 60
    openai_chat_max_rpm: int = 20
    openai_embed_daily_limit: int = 3000
    openai_chat_daily_limit: int = 500

    embed_provider: str = 'openai'  # openai | lmstudio
    lmstudio_embed_url: str = 'http://host.docker.internal:1234/v1/embeddings'
    lmstudio_embed_model: str = 'bge-m3'

    qdrant_url: str = 'http://localhost:6333'
    qdrant_collection: str = 'crm_items'
    qdrant_timeout_sec: float = 3.0

    redis_url: str = 'redis://localhost:6379/0'
    feature_store_mode: str = 'redis'  # redis | feast
    feature_store_ttl_sec: int = 3600

    recommendation_top_k: int = 20
    final_top_n: int = 5
    enable_llm_rerank: bool = True
    cache_ttl_sec: int = 120
    request_timeout_sec: float = 8.0

    kafka_bootstrap_servers: str = 'localhost:9092'
    kafka_ingest_topic: str = 'crm.ingest.items'
    kafka_features_topic: str = 'crm.features.upsert'
    kafka_group_id: str = 'crm-recsys-workers'
    kafka_enabled: bool = True

    crm_pg_host: str = 'host.docker.internal'
    crm_pg_port: int = 5434
    crm_pg_db: str = 'crm'
    crm_pg_user: str = 'crm'
    crm_pg_password: str = 'crm'
    poller_interval_sec: int = 15
    poller_batch_size: int = 500


settings = Settings()
