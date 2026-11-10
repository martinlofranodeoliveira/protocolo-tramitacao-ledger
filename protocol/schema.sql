-- Codex support: schema missing from the incomplete primary output. Authored
-- from the frozen contract and the two fully read complete Go modules.
-- Executed only by InitializeNew in its bootstrap transaction, in a fresh lab.
CREATE SCHEMA protocol_v1;
SET LOCAL search_path = protocol_v1, pg_catalog;
CREATE ROLE protocol_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS;
ALTER ROLE protocol_runtime SET search_path = protocol_v1, pg_catalog;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
DO $$ BEGIN EXECUTE format('REVOKE TEMPORARY ON DATABASE %I FROM PUBLIC',current_database()); END $$;

CREATE TABLE protocol_meta (
 id integer PRIMARY KEY CHECK(id=1), schema_version integer NOT NULL CHECK(schema_version=1),
 max_cases integer NOT NULL CHECK(max_cases BETWEEN 0 AND 16),
 max_events integer NOT NULL CHECK(max_events BETWEEN 0 AND 128),
 max_documents integer NOT NULL CHECK(max_documents BETWEEN 0 AND 16),
 max_versions integer NOT NULL CHECK(max_versions BETWEEN 0 AND 8),
 max_version_bytes integer NOT NULL CHECK(max_version_bytes BETWEEN 0 AND 262144),
 max_case_bytes integer NOT NULL CHECK(max_case_bytes BETWEEN 0 AND 2097152),
 max_total_bytes integer NOT NULL CHECK(max_total_bytes BETWEEN 0 AND 16777216),
 config_sha256 bytea NOT NULL CHECK(octet_length(config_sha256)=32)
);
CREATE TABLE global_state (
 id integer PRIMARY KEY CHECK(id=1),
 case_count integer NOT NULL CHECK(case_count BETWEEN 0 AND 16),
 total_bytes bigint NOT NULL CHECK(total_bytes BETWEEN 0 AND 16777216)
);
CREATE TABLE units (unit_id text PRIMARY KEY CHECK(unit_id ~ '^[A-Za-z0-9_][A-Za-z0-9_-]{0,31}$'));
CREATE TABLE credentials (
 actor_id text PRIMARY KEY CHECK(actor_id ~ '^[A-Za-z0-9_][A-Za-z0-9_-]{0,31}$'),
 unit_id text NOT NULL REFERENCES units(unit_id),
 role text NOT NULL CHECK(role IN ('OPERATOR','AUDITOR')),
 token_sha256 bytea UNIQUE NOT NULL CHECK(octet_length(token_sha256)=32),
 UNIQUE(actor_id,unit_id)
);
CREATE TABLE cases (
 case_id text PRIMARY KEY CHECK(case_id ~ '^[A-Za-z0-9_][A-Za-z0-9_-]{0,31}$'),
 title text NOT NULL CHECK(octet_length(title) BETWEEN 1 AND 512),
 revision integer NOT NULL CHECK(revision BETWEEN 1 AND 128),
 custodian_unit text NOT NULL REFERENCES units(unit_id),
 pending_transfer_id text,
 doc_count integer NOT NULL CHECK(doc_count BETWEEN 0 AND 16),
 byte_size bigint NOT NULL CHECK(byte_size BETWEEN 0 AND 2097152)
);
CREATE TABLE case_participants (
 case_id text NOT NULL REFERENCES cases(case_id),unit_id text NOT NULL REFERENCES units(unit_id),
 PRIMARY KEY(case_id,unit_id)
);
ALTER TABLE cases ADD CONSTRAINT custodian_participates FOREIGN KEY(case_id,custodian_unit)
 REFERENCES case_participants(case_id,unit_id) DEFERRABLE INITIALLY DEFERRED;
CREATE TABLE document_versions (
 case_id text NOT NULL REFERENCES cases(case_id),
 document_id text NOT NULL CHECK(document_id ~ '^[A-Za-z0-9_][A-Za-z0-9_-]{0,31}$'),
 version integer NOT NULL CHECK(version BETWEEN 1 AND 8),
 size integer NOT NULL CHECK(size BETWEEN 0 AND 262144),
 sha256 text NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'),
 event_seq integer NOT NULL CHECK(event_seq BETWEEN 1 AND 128),
 content bytea NOT NULL CHECK(octet_length(content)=size),
 PRIMARY KEY(case_id,document_id,version),
 UNIQUE(case_id,document_id,version,size,sha256)
);
CREATE TABLE transfers (
 case_id text NOT NULL REFERENCES cases(case_id),
 transfer_id text NOT NULL CHECK(transfer_id ~ '^[A-Za-z0-9_][A-Za-z0-9_-]{0,31}$'),
 origin_unit text NOT NULL,destination_unit text NOT NULL CHECK(destination_unit<>origin_unit),
 kind text NOT NULL CHECK(kind IN ('FORWARD','RETURN')),
 return_of text,reason text,
 state text NOT NULL CHECK(state IN ('PENDING','ACCEPTED','CANCELLED')),
 created_seq integer NOT NULL CHECK(created_seq BETWEEN 1 AND 127),
 terminal_seq integer CHECK(terminal_seq BETWEEN 1 AND 128),
 manifest_sha256 text NOT NULL CHECK(manifest_sha256 ~ '^[0-9a-f]{64}$'),
 PRIMARY KEY(case_id,transfer_id),
 UNIQUE(case_id,created_seq),
 FOREIGN KEY(case_id,origin_unit) REFERENCES case_participants(case_id,unit_id),
 FOREIGN KEY(case_id,destination_unit) REFERENCES case_participants(case_id,unit_id),
 FOREIGN KEY(case_id,return_of) REFERENCES transfers(case_id,transfer_id),
 CHECK((kind='FORWARD' AND return_of IS NULL AND reason IS NULL) OR
       (kind='RETURN' AND return_of IS NOT NULL AND reason IS NOT NULL AND octet_length(reason) BETWEEN 1 AND 512)),
 CHECK((state='PENDING' AND terminal_seq IS NULL) OR (state<>'PENDING' AND terminal_seq>created_seq))
);
CREATE UNIQUE INDEX one_pending_per_case ON transfers(case_id) WHERE state='PENDING';
ALTER TABLE cases ADD CONSTRAINT pending_transfer_exists FOREIGN KEY(case_id,pending_transfer_id)
 REFERENCES transfers(case_id,transfer_id) DEFERRABLE INITIALLY DEFERRED;
CREATE TABLE transfer_manifest_items (
 case_id text NOT NULL,transfer_id text NOT NULL,document_id text NOT NULL,
 version integer NOT NULL,size integer NOT NULL,sha256 text NOT NULL,
 PRIMARY KEY(case_id,transfer_id,document_id),
 FOREIGN KEY(case_id,transfer_id) REFERENCES transfers(case_id,transfer_id),
 FOREIGN KEY(case_id,document_id,version,size,sha256) REFERENCES document_versions(case_id,document_id,version,size,sha256)
);
CREATE TABLE events (
 case_id text NOT NULL REFERENCES cases(case_id),
 event_seq integer NOT NULL CHECK(event_seq BETWEEN 1 AND 128),
 revision integer NOT NULL CHECK(revision=event_seq),
 operation text NOT NULL CHECK(operation IN ('CREATED','DOCUMENT_APPENDED','SEND','ACCEPT','CANCEL')),
 actor_id text NOT NULL,actor_unit text NOT NULL,
 custodian_unit text NOT NULL,
 pending_transfer_id text,transfer_id text,document_id text,document_version integer,reason text,
 PRIMARY KEY(case_id,event_seq),
 FOREIGN KEY(actor_id,actor_unit) REFERENCES credentials(actor_id,unit_id),
 FOREIGN KEY(case_id,actor_unit) REFERENCES case_participants(case_id,unit_id),
 FOREIGN KEY(case_id,custodian_unit) REFERENCES case_participants(case_id,unit_id),
 FOREIGN KEY(case_id,transfer_id) REFERENCES transfers(case_id,transfer_id) DEFERRABLE INITIALLY DEFERRED,
 FOREIGN KEY(case_id,pending_transfer_id) REFERENCES transfers(case_id,transfer_id) DEFERRABLE INITIALLY DEFERRED,
 FOREIGN KEY(case_id,document_id,document_version) REFERENCES document_versions(case_id,document_id,version) DEFERRABLE INITIALLY DEFERRED
);
ALTER TABLE document_versions ADD CONSTRAINT version_event_exists FOREIGN KEY(case_id,event_seq)
 REFERENCES events(case_id,event_seq) DEFERRABLE INITIALLY DEFERRED;
ALTER TABLE transfers ADD CONSTRAINT transfer_created_event FOREIGN KEY(case_id,created_seq)
 REFERENCES events(case_id,event_seq) DEFERRABLE INITIALLY DEFERRED;
ALTER TABLE transfers ADD CONSTRAINT transfer_terminal_event FOREIGN KEY(case_id,terminal_seq)
 REFERENCES events(case_id,event_seq) DEFERRABLE INITIALLY DEFERRED;
CREATE TABLE receipts (
 case_id text NOT NULL REFERENCES cases(case_id),actor_id text NOT NULL REFERENCES credentials(actor_id),
 idempotency_key text NOT NULL CHECK(idempotency_key ~ '^[A-Za-z0-9_-]{1,64}$'),
 fingerprint bytea NOT NULL,
 receipt_json bytea NOT NULL CHECK(octet_length(receipt_json) BETWEEN 1 AND 16384),
 PRIMARY KEY(case_id,actor_id,idempotency_key)
);
CREATE FUNCTION reject_immutable_change() RETURNS trigger LANGUAGE plpgsql
 SET search_path = pg_catalog AS $$ BEGIN RAISE EXCEPTION USING ERRCODE='23514',MESSAGE='immutable ledger row'; END $$;
CREATE TRIGGER immutable_document_versions BEFORE UPDATE OR DELETE ON document_versions FOR EACH ROW EXECUTE FUNCTION reject_immutable_change();
CREATE TRIGGER immutable_participants BEFORE UPDATE OR DELETE ON case_participants FOR EACH ROW EXECUTE FUNCTION reject_immutable_change();
CREATE TRIGGER immutable_events BEFORE UPDATE OR DELETE ON events FOR EACH ROW EXECUTE FUNCTION reject_immutable_change();
CREATE TRIGGER immutable_receipts BEFORE UPDATE OR DELETE ON receipts FOR EACH ROW EXECUTE FUNCTION reject_immutable_change();
CREATE TRIGGER immutable_manifest BEFORE UPDATE OR DELETE ON transfer_manifest_items FOR EACH ROW EXECUTE FUNCTION reject_immutable_change();
REVOKE ALL ON SCHEMA protocol_v1 FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA protocol_v1 FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA protocol_v1 FROM PUBLIC;
GRANT USAGE ON SCHEMA protocol_v1 TO protocol_runtime;
GRANT SELECT ON ALL TABLES IN SCHEMA protocol_v1 TO protocol_runtime;
GRANT INSERT ON cases,case_participants,document_versions,transfers,transfer_manifest_items,events,receipts TO protocol_runtime;
GRANT UPDATE (revision,custodian_unit,pending_transfer_id,doc_count,byte_size) ON cases TO protocol_runtime;
GRANT UPDATE (state,terminal_seq) ON transfers TO protocol_runtime;
GRANT UPDATE (case_count,total_bytes) ON global_state TO protocol_runtime;
