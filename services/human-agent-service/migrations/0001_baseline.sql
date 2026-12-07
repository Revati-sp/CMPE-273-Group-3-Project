-- Generated from app.models:Base by scripts/db/render_baseline.py.

CREATE TABLE IF NOT EXISTS human_agents (
	id VARCHAR(128) NOT NULL, 
	tenant_id VARCHAR(64) NOT NULL, 
	name VARCHAR(128) NOT NULL, 
	status VARCHAR(16) NOT NULL, 
	languages JSON NOT NULL, 
	skills JSON NOT NULL, 
	max_concurrent INTEGER NOT NULL, 
	last_assigned_at TIMESTAMP WITH TIME ZONE, 
	enabled BOOLEAN NOT NULL, 
	email VARCHAR(254) NOT NULL, 
	last_active_at TIMESTAMP WITH TIME ZONE, 
	assignment_order INTEGER NOT NULL, 
	active_conversation_id VARCHAR(64), 
	created_at TIMESTAMP WITH TIME ZONE NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE NOT NULL, 
	PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS internal_notes (
	id VARCHAR(64) NOT NULL, 
	tenant_id VARCHAR(64) NOT NULL, 
	conversation_id VARCHAR(64) NOT NULL, 
	author_id VARCHAR(128) NOT NULL, 
	author_name VARCHAR(128) NOT NULL, 
	text TEXT NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE NOT NULL, 
	PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS agent_status_changes (
	id VARCHAR(64) NOT NULL, 
	tenant_id VARCHAR(64) NOT NULL, 
	agent_id VARCHAR(128) NOT NULL, 
	previous_status VARCHAR(16) NOT NULL, 
	status VARCHAR(16) NOT NULL, 
	changed_by VARCHAR(128) NOT NULL, 
	conversation_id VARCHAR(64), 
	created_at TIMESTAMP WITH TIME ZONE NOT NULL, 
	PRIMARY KEY (id), 
	FOREIGN KEY(agent_id) REFERENCES human_agents (id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS queue_entries (
	id VARCHAR(64) NOT NULL, 
	tenant_id VARCHAR(64) NOT NULL, 
	conversation_id VARCHAR(64) NOT NULL, 
	customer_id VARCHAR(128) NOT NULL, 
	source_event_id VARCHAR(64) NOT NULL, 
	status VARCHAR(16) NOT NULL, 
	priority INTEGER NOT NULL, 
	reason VARCHAR(128) NOT NULL, 
	intent VARCHAR(32) NOT NULL, 
	language VARCHAR(8) NOT NULL, 
	sentiment FLOAT NOT NULL, 
	tier VARCHAR(16) NOT NULL, 
	summary TEXT NOT NULL, 
	handoff JSON, 
	handler VARCHAR(64) NOT NULL, 
	frustrated BOOLEAN NOT NULL, 
	offered_to VARCHAR(128), 
	offered_at TIMESTAMP WITH TIME ZONE, 
	assigned_to VARCHAR(128), 
	rejected_by JSON NOT NULL, 
	enqueued_at TIMESTAMP WITH TIME ZONE NOT NULL, 
	assigned_at TIMESTAMP WITH TIME ZONE, 
	resolved_at TIMESTAMP WITH TIME ZONE, 
	assignment_count INTEGER NOT NULL, 
	timed_out BOOLEAN NOT NULL, 
	PRIMARY KEY (id), 
	UNIQUE (source_event_id), 
	FOREIGN KEY(offered_to) REFERENCES human_agents (id) ON DELETE SET NULL, 
	FOREIGN KEY(assigned_to) REFERENCES human_agents (id) ON DELETE SET NULL
);

CREATE TABLE IF NOT EXISTS agent_assignments (
	id VARCHAR(64) NOT NULL, 
	tenant_id VARCHAR(64) NOT NULL, 
	queue_entry_id VARCHAR(64) NOT NULL, 
	conversation_id VARCHAR(64) NOT NULL, 
	agent_id VARCHAR(128), 
	action VARCHAR(32) NOT NULL, 
	actor_id VARCHAR(128) NOT NULL, 
	created_at TIMESTAMP WITH TIME ZONE NOT NULL, 
	PRIMARY KEY (id), 
	FOREIGN KEY(queue_entry_id) REFERENCES queue_entries (id) ON DELETE CASCADE, 
	FOREIGN KEY(agent_id) REFERENCES human_agents (id) ON DELETE SET NULL
);
