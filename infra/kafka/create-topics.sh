#!/bin/sh
set -e
for t in ledger.commands ledger.events ledger.events.dlq ledger.webhooks.dlq; do
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists \
    --topic "$t" --partitions 6 --replication-factor 1
done
/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
