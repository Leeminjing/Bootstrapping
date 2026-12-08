\set ON_ERROR_STOP on

SELECT 'CREATE ROLE bootstrapping LOGIN'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'bootstrapping')
\gexec
SELECT 'CREATE ROLE temporal LOGIN'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'temporal')
\gexec
SELECT 'CREATE ROLE keycloak LOGIN'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'keycloak')
\gexec

SELECT 'CREATE DATABASE bootstrapping OWNER bootstrapping'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'bootstrapping')
\gexec
SELECT 'CREATE DATABASE temporal OWNER temporal'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'temporal')
\gexec
SELECT 'CREATE DATABASE temporal_visibility OWNER temporal'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'temporal_visibility')
\gexec
SELECT 'CREATE DATABASE keycloak OWNER keycloak'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'keycloak')
\gexec

REVOKE CONNECT ON DATABASE bootstrapping, temporal, temporal_visibility, keycloak FROM PUBLIC;
GRANT CONNECT ON DATABASE bootstrapping TO bootstrapping;
GRANT CONNECT ON DATABASE temporal, temporal_visibility TO temporal;
GRANT CONNECT ON DATABASE keycloak TO keycloak;
