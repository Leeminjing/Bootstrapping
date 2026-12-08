CREATE ROLE temporal LOGIN PASSWORD 'integration-temporal';
CREATE DATABASE temporal OWNER temporal;
CREATE DATABASE temporal_visibility OWNER temporal;
CREATE ROLE keycloak LOGIN PASSWORD 'integration-keycloak';
CREATE DATABASE keycloak OWNER keycloak;
