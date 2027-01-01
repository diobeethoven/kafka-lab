# Implementasi Integrasi Apache Kafka di Ubuntu

PoC Kafka di dua VM Ubuntu Server 24.04 (VMware Workstation). API menerima pesanan dan mengirimnya ke topic `orders`. Consumer menyimpannya ke PostgreSQL. Dengan 3 consumer, antrean 2.400 pesanan habis dalam 18,5 detik. Dengan 1 consumer, 54,2 detik.

| VM | IP Host-only | Isi |
| --- | --- | --- |
| `vm1-app` | `192.168.56.11` | API (port 8000), consumer, PostgreSQL |
| `vm2-kafka` | `192.168.56.12` | Kafka 4.4.0 KRaft, satu broker (port 9092) |

Adapter pertama memakai NAT. Adapter kedua memakai Host-only (VMnet1, `192.168.56.0/24`) dan muncul sebagai `ens37`.

## Instalasi

1. Salin `netplan/60-hostonly.yaml` tiap VM ke `/etc/netplan/`, jalankan `sudo chmod 600` pada file itu, lalu `sudo netplan apply`.
2. Salin folder `vm2-kafka` ke VM2, lalu jalankan `bash vm2-kafka/install.sh`.
3. Salin folder `vm1-app` ke VM1, lalu jalankan `bash vm1-app/install.sh`.

Setelah firewall aktif, SSH hanya bisa lewat IP Host-only.

## Hasil uji

VM masing-masing 2 CPU dan RAM 2 GB. Data mentah ada di `hasil/`.

| Uji | Hasil |
| --- | --- |
| A: 2.400 request, 1 consumer | 674 request/detik, antrean habis 54,2 detik, LAG tertinggi yang terlihat 2.249 |
| A: 2.400 request, 3 consumer | 676 request/detik, antrean habis 18,5 detik, LAG tertinggi yang terlihat 2.036 |
| B: firewall dari Windows | Port 9092 tertutup, port 8000 terbuka |
| C: trafik Kafka | Isi pesanan terbaca di `tcpdump`, karena tanpa TLS |
| D: latency 100 ms, loss 1%, 3 consumer | 195 request/detik, antrean habis 21,4 detik |
| E: Kafka mati | API membalas 503 setelah 10 detik, lalu 202 setelah Kafka hidup |

Ulangi Uji A dengan `bash vm1-app/uji-beban.sh` di VM1 dan `bash vm2-kafka/pantau-lag.sh` di VM2.

![Uji A dengan 3 consumer](docs/screenshot/04-uji-a-lag.png)

Screenshot lain ada di `docs/screenshot/`. Semua perintah langkah demi langkah ada di [docs/perintah.md](docs/perintah.md), dan versi gambarnya di `docs/kode/`.

## Batasan

- Satu broker dengan replication factor 1. Kalau VM2 mati, API tidak bisa menerima pesanan.
- Kafka dan API tidak memakai TLS atau login. Jangan buka port ini ke internet.
