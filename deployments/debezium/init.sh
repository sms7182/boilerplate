#!/bin/sh
# One-shot setup for MySQL CDC, run by the `debezium-init` service.
# Safe to run again: the user is created only if missing and the connector
# config is PUT (create or update).
set -eu

echo "creating the debezium MySQL user"
mysql -h mysql -uroot -p"$MYSQL_ROOT_PASSWORD" <<SQL
CREATE USER IF NOT EXISTS 'debezium'@'%' IDENTIFIED BY 'debezium';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';
FLUSH PRIVILEGES;
SQL

echo "registering connector mysql-cdc"
curl -fsS -X PUT -H 'Content-Type: application/json' \
  --data @/debezium/mysql-connector.json \
  http://debezium:8083/connectors/mysql-cdc/config
echo
echo "done: change events go to topics mysql.app.<table>"
