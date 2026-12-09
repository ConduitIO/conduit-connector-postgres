-- Gives a stock postgres image the roles and databases the suite expects
-- (test/helper.go): repmgr (superuser, replication), meroxauser (owner of
-- meroxadb) and a SQL_ASCII database (test/initdb/01-sqlascii-db.sql).
CREATE ROLE meroxauser LOGIN PASSWORD 'meroxapass';
ALTER DATABASE meroxadb OWNER TO meroxauser;
CREATE DATABASE meroxadb_sqlascii
    WITH ENCODING 'SQL_ASCII' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0
    OWNER meroxauser;
