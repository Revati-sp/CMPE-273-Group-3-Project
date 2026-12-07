-- Generated from app.main:Base by scripts/db/render_baseline.py.

CREATE TABLE IF NOT EXISTS processed_events (
	event_id VARCHAR(64) NOT NULL, 
	tenant_id VARCHAR(64) NOT NULL, 
	event_type VARCHAR(64) NOT NULL, 
	PRIMARY KEY (event_id)
);

CREATE TABLE IF NOT EXISTS products (
	id VARCHAR(64) NOT NULL, 
	tenant_id VARCHAR(64) NOT NULL, 
	name VARCHAR(128) NOT NULL, 
	category VARCHAR(64) NOT NULL, 
	price FLOAT NOT NULL, 
	stock INTEGER NOT NULL, 
	rating FLOAT NOT NULL, 
	description VARCHAR(512) NOT NULL, 
	visible BOOLEAN NOT NULL, 
	PRIMARY KEY (id)
);
