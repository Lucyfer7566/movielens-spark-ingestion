#!/bin/sh
set -eu
: "${MONGO_ROOT_USERNAME:=${MONGO_INITDB_ROOT_USERNAME:?}}"
: "${MONGO_ROOT_PASSWORD:=${MONGO_INITDB_ROOT_PASSWORD:?}}"
: "${MONGO_SEED_USER:?}" "${MONGO_SEED_PASSWORD:?}" "${MONGO_READ_USER:?}" "${MONGO_READ_PASSWORD:?}" "${MONGO_DATABASE:?}"
case "$MONGO_SEED_USER$MONGO_SEED_PASSWORD$MONGO_READ_USER$MONGO_READ_PASSWORD$MONGO_DATABASE" in *[!a-zA-Z0-9_]* ) echo 'Mongo init values must be alphanumeric/underscore' >&2; exit 1;; esac
mongosh --quiet --host 127.0.0.1 --username "$MONGO_INITDB_ROOT_USERNAME" --password "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin --eval "
const d = db.getSiblingDB('$MONGO_DATABASE');
d.createUser({user:'$MONGO_SEED_USER',pwd:'$MONGO_SEED_PASSWORD',roles:[{role:'readWrite',db:'$MONGO_DATABASE'}]});
d.createUser({user:'$MONGO_READ_USER',pwd:'$MONGO_READ_PASSWORD',roles:[{role:'read',db:'$MONGO_DATABASE'}]});
"
