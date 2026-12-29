-- Run once as a superuser or a role with CREATEROLE/CREATEDB.
-- Pick a strong password and repeat it in DATABASE_URL.
CREATE ROLE tgab LOGIN PASSWORD 'CHANGE_ME';
CREATE DATABASE tgab OWNER tgab;
\connect tgab
CREATE SCHEMA IF NOT EXISTS tgab AUTHORIZATION tgab;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
