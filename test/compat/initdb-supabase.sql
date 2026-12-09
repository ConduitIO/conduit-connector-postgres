-- supabase/postgres runs its own init scripts as supabase_admin; this one
-- runs after them and adds what test/helper.go expects.
CREATE ROLE repmgr LOGIN SUPERUSER REPLICATION PASSWORD 'repmgrmeroxa';
CREATE ROLE meroxauser LOGIN PASSWORD 'meroxapass';
-- This image's template databases use the ICU provider, which cannot do
-- SQL_ASCII, hence LOCALE_PROVIDER libc below.
CREATE DATABASE meroxadb OWNER meroxauser;
CREATE DATABASE meroxadb_sqlascii
    WITH ENCODING 'SQL_ASCII' LOCALE_PROVIDER libc LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0
    OWNER meroxauser;
