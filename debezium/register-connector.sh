#!/bin/sh
curl -sf -X PUT -H "Content-Type: application/json" \
  --data @/debezium/mysql-connector.json \
  http://connect:8083/connectors/mysql-cdc/config
