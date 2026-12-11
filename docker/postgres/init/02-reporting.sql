-- Runs once, when the postgres volume is first created (make reset to run it again).
-- Kafka Connect's JDBC sink creates its tables here but cannot create the schema itself.
CREATE SCHEMA IF NOT EXISTS reporting;
