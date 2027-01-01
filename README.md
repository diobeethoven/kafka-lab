# Implementasi Integrasi Apache Kafka di Ubuntu

Proyek ini memisahkan aplikasi dan Apache Kafka ke dua VM Ubuntu Server. API menerima pesanan dan mengirimnya ke topic `orders`. Consumer membaca topic itu dan menyimpan pesanan ke PostgreSQL.

Saat 2.400 request masuk bersamaan, antrean habis dalam **18,5 detik dengan 3 consumer**, dibanding **54,2 detik dengan 1 consumer**.

## Daftar isi

- [Arsitektur](#arsitektur)
- [Lingkungan](#lingkungan)
- [Struktur repo](#struktur-repo)
- [Cara instalasi](#cara-instalasi)
- [Cara pakai](#cara-pakai)
- [Cara uji](#cara-uji)
- [Hasil](#hasil)
- [Jika ada masalah](#jika-ada-masalah)
- [Batasan](#batasan)
- [Sumber](#sumber)

## Arsitektur

```mermaid
flowchart LR
  subgraph VM1["VM1: vm1-app, 192.168.56.11"]
    AB["Load test (ab)"] --> API["API producer :8000"]
    C["Consumer 1, 2, 3<br/>group svc-a"] --> DB[("PostgreSQL :5432")]
  end
  subgraph VM2["VM2: vm2-kafka, 192.168.56.12"]
    K["Kafka broker :9092<br/>topic orders, 3 partisi"]
  end
  API -->|publish| K
  K -->|consume| C
```

1. API menerima `POST /orders`, mengirim pesanan ke Kafka, lalu membalas `202` setelah Kafka mengonfirmasi.
2. Kafka menampung pesanan di 3 partisi. Antrean yang belum diproses terlihat sebagai `LAG`.
3. Consumer menyimpan pesanan ke PostgreSQL, baru menyimpan offset. `order_id` yang unik mencegah data ganda.

## Lingkungan

| Komponen | Versi atau nilai |
| --- | --- |
| Hypervisor | VMware Workstation |
| OS kedua VM | Ubuntu Server 24.04 |
| CPU dan RAM per VM | 2 CPU, 2 GB |
| Kafka | 4.4.0, mode KRaft, satu broker |
| Java | OpenJDK 21 |
| Python | 3.12 |
| Library Python | `aiokafka` 0.15.0, `fastapi` 0.170.9, `uvicorn` 0.58.0, `psycopg` 3.3.11 |

| VM | IP Host-only | Port | Boleh diakses dari |
| --- | --- | --- | --- |
| `vm1-app` | `192.168.56.11` | 22 (SSH), 8000 (API) | `192.168.56.0/24` |
| `vm2-kafka` | `192.168.56.12` | 22 (SSH) | `192.168.56.0/24` |
| `vm2-kafka` | `192.168.56.12` | 9092 (Kafka) | `192.168.56.11` saja |

## Struktur repo

| Lokasi | Isi |
| --- | --- |
| `vm1-app/` | API, consumer, service systemd, netplan, skrip instalasi, skrip uji beban |
| `vm2-kafka/` | Konfigurasi Kafka, service systemd, netplan, skrip instalasi, skrip pantau LAG |
| `hasil/` | Output mentah tiap uji |
| `docs/perintah.md` | Semua perintah manual, langkah demi langkah |
| `docs/screenshot/` | Screenshot hasil |
| `docs/terminal/` | Screenshot terminal tiap langkah, termasuk isi file konfigurasi |

## Cara instalasi

Langkah ini memakai skrip. Kalau mau mengetik sendiri tiap perintah, ikuti [docs/perintah.md](docs/perintah.md).

### 1. Siapkan jaringan VM

Di VMware Workstation, beri setiap VM dua adapter:

- Adapter pertama: **NAT**, untuk internet. Di Ubuntu muncul sebagai `ens33`.
- Adapter kedua: **Host-only (VMnet1)** dengan subnet `192.168.56.0/24`. Di Ubuntu muncul sebagai `ens37`.

Cek nama interface dengan `ip -4 a`. Kalau bukan `ens37`, ubah dulu di file `netplan/60-hostonly.yaml`.

### 2. Salin file ke VM

Jalankan dari folder repo di komputer host. Ganti `USER1`, `USER2`, dan IP NAT sesuai VM Anda.

```bash
scp -r vm1-app USER1@IP_NAT_VM1:~/
scp -r vm2-kafka USER2@IP_NAT_VM2:~/
```

### 3. Pasang IP statis

Di VM1:

```bash
sudo install -m 600 ~/vm1-app/netplan/60-hostonly.yaml /etc/netplan/
sudo netplan apply
```

Di VM2:

```bash
sudo install -m 600 ~/vm2-kafka/netplan/60-hostonly.yaml /etc/netplan/
sudo netplan apply
```

Dari VM1, pastikan `ping -c 2 192.168.56.12` berhasil. Setelah itu masuk lewat IP `192.168.56.x`, karena firewall di langkah berikutnya menutup SSH lewat IP NAT.

### 4. Instal Kafka di VM2

Kerjakan VM2 lebih dulu, karena instalasi VM1 mengecek koneksi ke Kafka.

```bash
bash ~/vm2-kafka/install.sh
```

Output terakhir harus menampilkan `PartitionCount: 3`.

### 5. Instal aplikasi di VM1

```bash
bash ~/vm1-app/install.sh
systemctl is-active orders-api orders-consumer@1
```

Kedua service harus `active`. Semua service di kedua VM hidup sendiri setelah reboot.

## Cara pakai

Kirim satu pesanan dari VM1:

```bash
curl -i -X POST http://192.168.56.11:8000/orders \
  -H 'Content-Type: application/json' \
  -d '{"item":"buku","qty":1}'
```

API membalas `202` dengan `order_id`, `partition`, dan `offset`. Lihat pesanan yang tersimpan:

```bash
psql -d orders -c 'SELECT * FROM orders ORDER BY created_at DESC LIMIT 5'
```

Tambah atau kurangi consumer di VM1:

```bash
sudo systemctl start orders-consumer@2 orders-consumer@3
sudo systemctl stop orders-consumer@2 orders-consumer@3
```

## Cara uji

| Uji | Cara |
| --- | --- |
| A: request padat | Jalankan `bash ~/vm2-kafka/pantau-lag.sh` di VM2 dan `bash ~/vm1-app/uji-beban.sh` di VM1. Ulangi setelah menyalakan consumer 2 dan 3. |
| B: firewall | Di PowerShell Windows, jalankan `Test-NetConnection 192.168.56.12 -Port 9092` dan `Test-NetConnection 192.168.56.11 -Port 8000`. |
| C: trafik Kafka | Di VM2, jalankan `sudo tcpdump -i ens37 -nn -A port 9092`, lalu kirim satu pesanan dari VM1. Atau di Windows, rekam adapter VMnet1 dengan Wireshark dan pakai filter `kafka`. |
| D: jaringan lambat | Di VM1, jalankan `sudo tc qdisc add dev ens37 root netem delay 100ms loss 1%`, ulangi Uji A, lalu hapus dengan `sudo tc qdisc del dev ens37 root`. |
| E: Kafka mati | Di VM2, jalankan `sudo systemctl stop kafka`, kirim satu pesanan, lalu nyalakan lagi dengan `sudo systemctl start kafka`. |

## Hasil

### Uji A: 1 dan 3 consumer

| Ukuran | 1 consumer | 3 consumer |
| --- | --- | --- |
| Request berhasil | 2.400 dari 2.400 | 2.400 dari 2.400 |
| Request per detik di API | 674 | 676 |
| Waktu antrean habis | 54,2 detik | 18,5 detik |
| `LAG` tertinggi yang terlihat | 2.249 | 2.036 |

Jumlah consumer hampir tidak mengubah kecepatan API, karena API hanya menunggu Kafka. Yang berubah adalah waktu antrean habis, sekitar 2,9 kali lebih cepat. Dengan 3 consumer, tiap consumer memegang satu partisi dan memproses 788 sampai 806 pesanan.

Tiap pesan diberi jeda 20 ms sebagai simulasi kerja.

![LAG per partisi setelah beban, lalu 0 setelah antrean habis](docs/screenshot/04-uji-a-lag.png)

Gambar di atas dari satu putaran lain dengan 3 consumer. Tabel `psql` di dalamnya menghitung pesanan dari semua uji.

### Uji B: firewall

Dari Windows, port 9092 tertutup dan port 8000 terbuka.

![Test-NetConnection ke port 9092 dan 8000](docs/screenshot/05-uji-b-firewall.png)

### Uji C: trafik Kafka

Isi pesanan terbaca langsung di Wireshark dan `tcpdump`, karena koneksi ini tidak memakai TLS. Paket 22 adalah `Produce` dari VM1 ke VM2, dan isi pesanannya terlihat di panel kanan bawah.

![Paket Kafka Produce di Wireshark dengan isi pesanan yang terbaca](docs/screenshot/07-uji-c-wireshark.png)

Rekaman yang bisa dibuka di Wireshark: [hasil/uji-c-kafka.pcap](hasil/uji-c-kafka.pcap). Cuplikan `tcpdump`: [hasil/uji-c-trafik.txt](hasil/uji-c-trafik.txt).

### Uji D: jaringan lambat

Kedua baris memakai 3 consumer.

| Kondisi | Request per detik di API | Waktu antrean habis |
| --- | --- | --- |
| Normal | 676 | 18,5 detik |
| Latency 100 ms, packet loss 1% | 195 | 21,4 detik |

Tidak ada request yang gagal.

### Uji E: Kafka mati

API membalas `503` setelah sekitar 10 detik. Setelah Kafka hidup lagi, API kembali membalas `202` tanpa perlu restart.

![API membalas 503 saat Kafka mati, lalu 202 setelah Kafka hidup](docs/screenshot/06-uji-e-kafka-mati.png)

### Kondisi setelah instalasi

Jaringan kedua VM:

![IP kedua VM dan hasil ping](docs/screenshot/01-jaringan.png)

Kafka di VM2:

![Service Kafka, topic orders, dan port yang terbuka di VM2](docs/screenshot/02-kafka-vm2.png)

Aplikasi di VM1:

![Service VM1, respons API, dan isi tabel orders](docs/screenshot/03-api-vm1.png)

## Jika ada masalah

| Gejala | Periksa |
| --- | --- |
| Kafka tidak `active` | `sudo journalctl -u kafka -n 50 --no-pager` di VM2 |
| Port 9092 tidak bisa dibuka dari VM1 | `sudo ufw status` di VM2, dan pastikan IP VM1 `192.168.56.11` |
| API tidak jalan | `sudo journalctl -u orders-api -n 50 --no-pager` di VM1 |
| `LAG` tidak turun | `sudo journalctl -u orders-consumer@1 -n 50 --no-pager` di VM1 |
| SSH tidak bisa masuk | Pakai IP `192.168.56.x`, bukan IP NAT |
| Disk penuh | `df -h /` di kedua VM |

## Batasan

- Hanya ada satu broker dengan replication factor 1. Kalau VM2 mati, API tidak bisa menerima pesanan.
- Kafka dan API tidak memakai TLS atau login. Jangan buka port ini ke internet.
- Load test berjalan di VM yang sama dengan API, jadi keduanya berebut CPU.
- Pesan bisa diproses ulang setelah gangguan. `order_id` yang unik mencegah data ganda di database.

## Sumber

- [Kafka 4.4 Quick Start](https://kafka.apache.org/44/getting-started/quickstart/)
- [Unduhan Apache Kafka](https://kafka.apache.org/community/downloads/)
