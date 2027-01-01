#!/usr/bin/env bash
# Kirim 2.400 request ke API, lalu hitung waktu sampai semua pesanan masuk ke database.
# Waktu dihitung dari awal ab sampai baris terakhir tersimpan (created_at).
set -euo pipefail
cd ~/kafka-poc
N=2400
q() { psql -d orders -tAc "$1"; }
before=$(q 'SELECT count(*) FROM orders')
start=$(q 'SELECT clock_timestamp()')
ab -l -n $N -c 50 -p order.json -T application/json http://192.168.56.11:8000/orders 2>&1 | grep -E 'Complete requests|Failed requests|Non-2xx|Requests per second|Time taken|  95%'
for _ in $(seq 600); do
  now=$(q 'SELECT count(*) FROM orders')
  [ $((now - before)) -ge $N ] && break
  sleep 1
done
echo "Pesanan tersimpan: $((now - before))"
echo "Waktu antrean habis (detik): $(q "SELECT round(extract(epoch FROM max(created_at) - '$start'),1) FROM orders")"
q "SELECT consumer || ': ' || count(*) FROM orders WHERE created_at >= '$start' GROUP BY consumer ORDER BY consumer"
