"""Environment-driven configuration shared by all services."""

from __future__ import annotations

import socket

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class ServiceSettings(BaseSettings):
    model_config = SettingsConfigDict(extra="ignore")

    service_name: str = "engagehub"
    environment: str = "development"
    pod_name: str = Field(default_factory=socket.gethostname)
    log_level: str = "INFO"

    jwt_secret: str
    jwt_algorithm: str = "HS256"
    jwt_ttl_seconds: int = 8 * 3600

    kafka_bootstrap_servers: str = "kafka-1:9092,kafka-2:9092,kafka-3:9092"
    redis_mode: str = "cluster"  # "cluster" or "standalone"
    redis_nodes: str = "redis-1:6379,redis-2:6379,redis-3:6379"
    database_url: str = ""

    otel_enabled: bool = True
    otel_endpoint: str = "http://jaeger:4318/v1/traces"

    seed_demo_data: bool = True
    session_ttl_seconds: int = 24 * 3600
    consumer_max_attempts: int = 4
    consumer_retry_base_seconds: float = 0.2

    session_grpc_target: str = "session-service:50051"
    product_service_url: str = "http://product-service:8000"
    order_service_url: str = "http://order-service:8000"
    customer_service_url: str = "http://customer-service:8000"
    session_service_url: str = "http://session-service:8000"
    tenant_service_url: str = "http://tenant-service:8000"
    agent_orchestrator_url: str = "http://agent-orchestrator:8000"
    chat_service_url: str = "http://chat-service:8000"

    # Pluggable providers (engagehub_common/plugins.py): a built-in name or "package.module:Name".
    # Token verification after EngageHub's own HS256 tokens: "" (none), "introspection" (RFC 7662).
    auth_provider: str = ""
    auth_introspection_url: str = ""
    auth_introspection_client_id: str = ""
    auth_introspection_client_secret: str = ""
    auth_tenant_claim: str = "tenant_id"
    auth_role_claim: str = "role"
    auth_cache_seconds: int = 30
    # Notifications: "local" (records only), "webhook" (signed POST) or "package.module:Name".
    notification_provider: str = "local"
    notification_webhook_url: str = ""
    notification_webhook_secret: str = ""
    # Product and order data for the virtual agents: "http" (the product and order services, or
    # any system serving the same REST contract at PRODUCT_/ORDER_SERVICE_URL) or "package.module:Name".
    domain_provider: str = "http"
    # Human support: "builtin" (the EngageHub queue only), "webhook" (also forward each handoff
    # to an external helpdesk) or "package.module:Name".
    human_handoff_provider: str = "builtin"
    human_handoff_webhook_url: str = ""
    human_handoff_webhook_secret: str = ""
    demo_password: str = "engagehub-demo"

    agent_type: str = ""  # virtual-agent-service: which specialised agent this worker runs
    llm_provider: str = "rules"
    worker_heartbeat_ttl_seconds: int = 15
    offer_timeout_seconds: int = 30
    # A human agent is online while their dashboard refreshes this Redis heartbeat.
    human_agent_heartbeat_ttl_seconds: int = 60
    # production_capacity_aware (default) or demo_fixed_order (Alice's assignment_order, then Bob's).
    human_agent_assignment_strategy: str = "production_capacity_aware"
    queue_timeout_seconds: int = 900
    average_handle_seconds: int = 240

    # Customer reply stream (chat-service)
    cursor_ttl_seconds: int = 7 * 24 * 3600
    enable_dev_endpoints: bool = False  # exposes POST /dev/fake-replies for the demo screen
    session_snapshot_ttl_seconds: int = 24 * 3600
    session_lease_seconds: int = 15  # an owner that stops renewing is presumed gone after this
    session_lease_renew_seconds: float = 5.0
    # Live-chat session state in Redis (chat-service, app/live_session.py)
    live_session_ttl_seconds: int = 3600
    live_session_closed_ttl_seconds: int = 300
    live_heartbeat_seconds: float = 10.0
    live_pending_buffer_max: int = 200
    # Ownership lease of a live conversation; renewed by the customer's activity (docs/session-handover.md)
    live_owner_lease_seconds: float = 15.0
    # On drain (Kubernetes preStop), how long existing live connections keep working before they
    # are handed off to another replica (app/live_drain.py). Must fit in the preStop pause.
    live_drain_grace_seconds: float = 3.0
    # Where clients reconnect: the public gateway, never a pod address. Sent in reconnect frames.
    public_gateway_url: str = ""

    @field_validator("jwt_secret")
    @classmethod
    def _secret_is_strong(cls, value: str) -> str:
        if len(value) < 32:
            raise ValueError("JWT_SECRET must be at least 32 characters")
        return value

    @field_validator("human_agent_assignment_strategy")
    @classmethod
    def _assignment_strategy(cls, value: str) -> str:
        allowed = {"production_capacity_aware", "demo_fixed_order"}
        if value not in allowed:
            raise ValueError(f"HUMAN_AGENT_ASSIGNMENT_STRATEGY must be one of: {', '.join(sorted(allowed))}")
        return value
