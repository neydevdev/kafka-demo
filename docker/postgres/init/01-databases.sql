-- Runs once, when the postgres volume is first created.
-- kafkademo (created by POSTGRES_DB): read models and the processed_events dedup table.
-- registry: Apicurio Registry storage, kept apart so `make reset-registry` can drop it alone.
CREATE DATABASE registry;
