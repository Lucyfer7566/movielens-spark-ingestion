#!/bin/sh
set -eu
: "${MYSQL_READ_USER:?}" "${MYSQL_READ_PASSWORD:?}" "${MYSQL_DATABASE:?}"
case "$MYSQL_READ_USER$MYSQL_READ_PASSWORD$MYSQL_DATABASE" in *[!a-zA-Z0-9_]* ) echo 'MySQL init values must be alphanumeric/underscore' >&2; exit 1;; esac
mysql --protocol=socket -uroot -p"$MYSQL_ROOT_PASSWORD" <<SQL
CREATE USER IF NOT EXISTS '$MYSQL_READ_USER'@'%' IDENTIFIED BY '$MYSQL_READ_PASSWORD';
GRANT SELECT, SHOW VIEW ON \`$MYSQL_DATABASE\`.* TO '$MYSQL_READ_USER'@'%';
FLUSH PRIVILEGES;
SQL
