CREATE TABLE hubs (
    id VARCHAR PRIMARY KEY
);

CREATE TABLE sensors (
    id VARCHAR PRIMARY KEY,
    hub_id VARCHAR NOT NULL REFERENCES hubs(id),
    type VARCHAR NOT NULL,
    active BOOLEAN NOT NULL
);

CREATE TABLE scenarios (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    hub_id VARCHAR NOT NULL REFERENCES hubs(id),
    name VARCHAR NOT NULL,
    UNIQUE (hub_id, name)
);

CREATE TABLE conditions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    type VARCHAR NOT NULL,
    operation VARCHAR NOT NULL,
    value INTEGER
);

CREATE TABLE actions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    type VARCHAR NOT NULL,
    value INTEGER
);

CREATE TABLE scenario_conditions (
    scenario_id BIGINT NOT NULL REFERENCES scenarios(id),
    sensor_id VARCHAR NOT NULL REFERENCES sensors(id),
    condition_id BIGINT NOT NULL UNIQUE REFERENCES conditions(id),
    PRIMARY KEY (scenario_id, sensor_id, condition_id)
);

CREATE TABLE scenario_actions (
    scenario_id BIGINT NOT NULL REFERENCES scenarios(id),
    sensor_id VARCHAR NOT NULL REFERENCES sensors(id),
    action_id BIGINT NOT NULL UNIQUE REFERENCES actions(id),
    PRIMARY KEY (scenario_id, sensor_id, action_id)
);

CREATE FUNCTION check_hub_id()
RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    IF (SELECT hub_id FROM scenarios WHERE id = NEW.scenario_id)
        IS DISTINCT FROM (SELECT hub_id FROM sensors WHERE id = NEW.sensor_id) THEN
        RAISE EXCEPTION 'Hub IDs do not match for scenario_id % and sensor_id %', NEW.scenario_id, NEW.sensor_id;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER scenario_conditions_hub_id_check
BEFORE INSERT OR UPDATE ON scenario_conditions
FOR EACH ROW EXECUTE FUNCTION check_hub_id();

CREATE TRIGGER scenario_actions_hub_id_check
BEFORE INSERT OR UPDATE ON scenario_actions
FOR EACH ROW EXECUTE FUNCTION check_hub_id();

CREATE TABLE hub_snapshots (
    hub_id VARCHAR PRIMARY KEY REFERENCES hubs(id),
    timestamp TIMESTAMPTZ NOT NULL
);

CREATE TABLE sensor_readings (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    hub_id VARCHAR NOT NULL REFERENCES hub_snapshots(hub_id),
    sensor_id VARCHAR NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    data BYTEA NOT NULL,
    UNIQUE (hub_id, sensor_id)
);

CREATE TABLE snapshot_offsets (
    topic VARCHAR NOT NULL,
    partition_id INTEGER NOT NULL,
    processed_offset BIGINT NOT NULL,
    PRIMARY KEY (topic, partition_id)
);

CREATE TABLE pending_actions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic VARCHAR NOT NULL,
    partition_id INTEGER NOT NULL,
    snapshot_offset BIGINT NOT NULL,
    hub_id VARCHAR NOT NULL,
    scenario_name VARCHAR NOT NULL,
    sensor_id VARCHAR NOT NULL,
    type VARCHAR NOT NULL,
    value INTEGER,
    timestamp TIMESTAMPTZ NOT NULL
);

CREATE INDEX pending_actions_source_idx ON pending_actions (topic, partition_id, snapshot_offset, id);
