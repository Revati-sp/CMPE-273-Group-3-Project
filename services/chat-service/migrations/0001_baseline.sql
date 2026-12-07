-- Generated from app.replies.models:ReplyBase by scripts/db/render_baseline.py.

CREATE TABLE IF NOT EXISTS chat_conversation_events (
	id BIGSERIAL NOT NULL, 
	event_id VARCHAR(64) NOT NULL, 
	tenant_id VARCHAR(64) NOT NULL, 
	conversation_id VARCHAR(64) NOT NULL, 
	sequence_number BIGINT NOT NULL, 
	message_id VARCHAR(64) NOT NULL, 
	client_message_id VARCHAR(64), 
	event_type VARCHAR(32) NOT NULL, 
	producer_id VARCHAR(128) NOT NULL, 
	body TEXT NOT NULL, 
	kafka_partition INTEGER NOT NULL, 
	kafka_offset BIGINT NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE NOT NULL, 
	PRIMARY KEY (id), 
	CONSTRAINT uq_chat_conversation_events_seq UNIQUE (tenant_id, conversation_id, sequence_number), 
	CONSTRAINT uq_chat_conversation_events_event_id UNIQUE (event_id), 
	CONSTRAINT uq_chat_conversation_events_message_id UNIQUE (message_id)
);

CREATE TABLE IF NOT EXISTS chat_conversations (
	conversation_id VARCHAR(64) NOT NULL, 
	tenant_id VARCHAR(64) NOT NULL, 
	customer_id VARCHAR(128) NOT NULL, 
	last_sequence BIGINT NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE NOT NULL, 
	PRIMARY KEY (conversation_id)
);

CREATE TABLE IF NOT EXISTS chat_session_handovers (
	id BIGSERIAL NOT NULL, 
	tenant_id VARCHAR(64) NOT NULL, 
	conversation_id VARCHAR(64) NOT NULL, 
	from_pod VARCHAR(128) NOT NULL, 
	to_pod VARCHAR(128) NOT NULL, 
	from_generation BIGINT NOT NULL, 
	to_generation BIGINT NOT NULL, 
	reason VARCHAR(32) NOT NULL, 
	state VARCHAR(32) NOT NULL, 
	error TEXT NOT NULL, 
	replayed_count INTEGER NOT NULL, 
	started_at TIMESTAMP WITH TIME ZONE NOT NULL, 
	completed_at TIMESTAMP WITH TIME ZONE, 
	PRIMARY KEY (id), 
	CONSTRAINT uq_chat_session_handovers_generation UNIQUE (conversation_id, to_generation)
);

CREATE TABLE IF NOT EXISTS chat_messages (
	id BIGSERIAL NOT NULL, 
	message_id VARCHAR(64) NOT NULL, 
	client_message_id VARCHAR(64), 
	conversation_id VARCHAR(64) NOT NULL, 
	tenant_id VARCHAR(64) NOT NULL, 
	event_type VARCHAR(32) NOT NULL, 
	customer_id VARCHAR(128) NOT NULL, 
	sequence_number BIGINT NOT NULL, 
	sender_type VARCHAR(32) NOT NULL, 
	sender_id VARCHAR(128) NOT NULL, 
	sender_name VARCHAR(128) NOT NULL, 
	content TEXT NOT NULL, 
	correlation_id VARCHAR(64) NOT NULL, 
	timestamp TIMESTAMP WITH TIME ZONE NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE NOT NULL, 
	PRIMARY KEY (id), 
	CONSTRAINT uq_chat_messages_conversation_sequence UNIQUE (conversation_id, sequence_number), 
	CONSTRAINT uq_chat_messages_message_id UNIQUE (message_id), 
	CONSTRAINT uq_chat_messages_conversation_client UNIQUE (conversation_id, client_message_id), 
	CONSTRAINT fk_chat_messages_conversation FOREIGN KEY(conversation_id) REFERENCES chat_conversations (conversation_id) ON DELETE CASCADE
);
