#!/usr/bin/env bash
# Cetak total LAG grup svc-a berulang kali sampai dihentikan.
while :; do
  lag=$(/opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server 192.168.56.12:9092 --describe --group svc-a 2>/dev/null |
    awk '$2 == "orders" && $6 ~ /^[0-9]+$/ {s += $6} END {print s + 0}')
  echo "$(date +%T) LAG=$lag"
  sleep 1
done
