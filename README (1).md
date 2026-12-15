# Analisis Review Video Games Amazon (2023) dengan Hadoop, Spark, Kafka, dan Cassandra

Proyek UAS mata kuliah Analisis Big Data, Program Studi S1 Sains Data, Universitas Negeri Surabaya.

Proyek ini membangun pipeline big data end-to-end di atas Docker Compose. Data review video game dari Amazon (4,6 juta baris) disimpan di HDFS dan diolah dengan Apache Spark. Sebagai jalur lanjutan, review juga dialirkan sebagai event ke Apache Kafka, diolah Spark Structured Streaming per jendela waktu, lalu ringkasannya disimpan di Apache Cassandra.

## Pertanyaan bisnis

1. Bagaimana tren jumlah review dan rata-rata rating dari waktu ke waktu, dan apakah ada pola musiman?
2. Apakah review dari pembelian terverifikasi berbeda dalam rating dan helpful vote dibandingkan review yang tidak terverifikasi?
3. Produk mana yang paling banyak direview, dan bagaimana rating serta helpful vote-nya?
4. Bagaimana hubungan antara rating, panjang review, dan helpful vote?
5. Jika review diterima sebagai aliran event, bagaimana ringkasan harian per status pembelian dihitung dan disimpan agar cepat dibaca?

## Arsitektur

```
Jalur batch (wajib)
Dataset JSONL -> HDFS -> Spark batch (DataFrame, Spark SQL) -> Parquet dan CSV di HDFS -> Visualisasi
                  |
                 YARN (job MapReduce)

Jalur streaming (lanjutan)
Parquet bersih di HDFS -> Producer PySpark -> Kafka (review_events) -> Spark Structured Streaming -> Cassandra
```

Semua komponen berjalan sebagai container Docker pada satu jaringan Docker Compose.

| Service | Image | Peran |
|---|---|---|
| namenode, datanode | apache/hadoop:3.4.2 | HDFS |
| resourcemanager, nodemanager | apache/hadoop:3.4.2 | YARN dan MapReduce |
| spark-master, spark-worker | spark:3.5.9-python3 | Spark standalone (batch dan streaming) |
| kafka | apache/kafka:3.9.1 | Antrean event, mode KRaft tanpa ZooKeeper |
| cassandra | cassandra:5.0 | Penyimpanan ringkasan hasil streaming |

## Struktur folder

```
proyek-uas/
  docker-compose.yml
  config                      konfigurasi Hadoop (variabel lingkungan)
  data/                       dataset mentah dan CSV hasil (tidak ikut di-push)
  jobs/
    analisis_batch.py         pembersihan dan 4 analisis Spark (jalur batch)
    kirim_event.py            producer: Parquet bersih menjadi event di Kafka
    streaming.py              Spark Structured Streaming: Kafka ke Cassandra
  cassandra/
    schema.cql                keyspace dan tabel Cassandra
  visualisasi/                skrip dan gambar visualisasi
```

## Prasyarat

- Docker Desktop (Windows, macOS) atau Docker Engine dengan plugin Compose (Linux).
- RAM 8 GB untuk jalur batch. Untuk jalur streaming, batas memori Docker sebaiknya minimal 6 GB.
- Ruang disk kosong minimal 20 GB.
- Koneksi internet saat pertama kali menjalankan (mengunduh image dan paket Spark).

**Windows dengan WSL2.** Batas memori diatur lewat file `C:\Users\<nama>\.wslconfig`:

```
[wsl2]
memory=6GB
swap=4GB
```

Lalu jalankan `wsl --shutdown` dan buka lagi Docker Desktop. Tanpa langkah ini batas bawaan bisa hanya sekitar 3,7 GB. Pada pengujian kelompok, Cassandra dihentikan Docker (exit 137, OOMKilled) saat batas masih 3,7 GB.

## Dataset

- Nama: Amazon Reviews 2023, kategori Video Games (file review `Video_Games.jsonl`).
- Penyedia: McAuley Lab, University of California San Diego.
- Halaman dataset: https://amazon-reviews-2023.github.io/
- Ukuran: 4.624.615 baris, 10 kolom, sekitar 2,5 GB. Diunduh pada 2 Desember 2026.
- Letakkan berkas di `data/Video_Games.jsonl`. Folder `data/` tidak ikut repositori karena ukurannya besar.

**Lisensi.** Dataset ini tidak memiliki lisensi resmi. Pengelola dataset menyatakan tidak berada pada posisi menetapkan lisensi atau syarat pemakaian ([diskusi Hugging Face no. 1](https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023/discussions/1), 8 Maret 2024). Data dirilis terutama untuk riset, dan pengguna wajib mengikuti etika serta aturan hukum yang berlaku. Lisensi MIT pada repositori GitHub dataset hanya berlaku untuk skripnya. Proyek ini memakai data untuk tugas kuliah nonkomersial. Kolom `user_id` dianonimkan dengan SHA-256 dan kolom aslinya dibuang dari data hasil pembersihan.

**Sitasi.** Hou, Y., Li, J., He, Z., Yan, A., Chen, X., dan McAuley, J. (2024). Bridging Language and Items for Retrieval and Recommendation. arXiv:2403.03952. https://arxiv.org/abs/2403.03952

## Cara menjalankan

Semua perintah ditulis satu baris agar aman di Windows PowerShell. Jalankan dari folder proyek.

### A. Jalur batch

**1. Nyalakan klaster**

```
docker compose up -d
docker compose ps
```

Tunggu sekitar 1 menit sampai HDFS siap. Pastikan `Live datanodes (1)`:

```
docker compose exec namenode hdfs dfsadmin -report
```

Antarmuka web: HDFS http://localhost:9870, YARN http://localhost:8088, Spark http://localhost:8080.

**2. Matikan service yang tidak dipakai batch** (menghemat RAM)

```
docker compose stop resourcemanager nodemanager kafka cassandra
```

**3. Muat data ke HDFS** (beberapa menit)

```
docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/raw
docker compose exec namenode hdfs dfs -put /data/Video_Games.jsonl /user/hadoop/raw/
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/raw
```

**4. Jalankan job Spark batch** (sekitar 6 sampai 7 menit)

```
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 1g /opt/jobs/analisis_batch.py
```

Job ini membersihkan data (4.624.615 baris menjadi 4.570.960 baris), menyimpan Parquet bersih ke `/user/hadoop/clean/reviews_bersih`, lalu menyimpan empat hasil analisis (Parquet dan CSV) ke `/user/hadoop/output`.

**5. Cek hasil dan ambil CSV untuk visualisasi**

```
docker compose exec namenode hdfs dfs -ls /user/hadoop/output
docker compose exec namenode hdfs dfs -cat "/user/hadoop/output/verified_vs_non_csv/part-*"
docker compose exec namenode hdfs dfs -get /user/hadoop/output/verified_vs_non_csv /data/
python visualisasi/visualisasi.py
```

Ulangi perintah `-get` untuk folder `tren_bulanan_csv`, `produk_teratas_csv`, dan `panjang_per_rating_csv`.

**6. Job MapReduce (YARN)**

```
docker compose start resourcemanager nodemanager
docker compose exec resourcemanager yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.2.jar pi 10 15
```

### B. Jalur streaming (Kafka, Spark Structured Streaming, Cassandra)

**1. Siapkan service**

```
docker compose stop resourcemanager nodemanager
docker compose start kafka cassandra
docker compose exec cassandra nodetool status
```

Ulangi `nodetool status` sampai node berstatus `UN` (1 sampai 2 menit).

**2. Buat tabel Cassandra dan topic Kafka**

```
docker compose exec cassandra cqlsh -f /init/schema.cql
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic review_events --bootstrap-server kafka:9092 --partitions 3 --replication-factor 1
```

**3. Terminal A: job streaming.** Biarkan terbuka dan jangan dijalankan lebih dari satu kali.

```
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 1 --executor-memory 512m --driver-memory 512m --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 /opt/jobs/streaming.py
```

Pertama kali akan mengunduh paket (sekitar 3 sampai 6 menit). Tunggu sampai log berhenti bergerak tanpa `ERROR`.

**4. Terminal B: producer.** Buka jendela PowerShell baru setelah terminal A tenang.

```
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --total-executor-cores 1 --executor-memory 512m --driver-memory 512m --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9 /opt/jobs/kirim_event.py 2020-01-01 2020-05-01 10
```

Argumennya adalah tanggal mulai, tanggal akhir, dan jeda antar minggu dalam detik. Producer mengirim event per minggu dan di akhir mencetak jumlah event di topic (193.494). Jika kurang dari 100.000, producer berhenti dan rentang tanggal perlu diperlebar.

**5. Verifikasi, lalu hentikan terminal A**

```
docker compose exec cassandra cqlsh -e "SELECT SUM(jumlah_review) FROM uas.ringkasan_review_harian;"
docker compose exec cassandra cqlsh -e "SELECT COUNT(*) FROM uas.ringkasan_review_harian;"
docker compose exec cassandra cqlsh -e "SELECT * FROM uas.ringkasan_review_harian WHERE bulan='2020-02' AND status_pembelian='terverifikasi';"
```

Hasil yang diharapkan: `SUM` bernilai 193494 (sama dengan jumlah event di topic) dan `COUNT` bernilai 242 (121 hari dikali 2 status pembelian). Jika `SUM` sudah 193494, tekan `Ctrl+C` di terminal A.

### Mengulang streaming dari awal

```
docker compose exec cassandra cqlsh -e "TRUNCATE uas.ringkasan_review_harian;"
docker compose exec namenode hdfs dfs -rm -r -f /user/hadoop/checkpoint/streaming
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --delete --topic review_events --bootstrap-server kafka:9092
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic review_events --bootstrap-server kafka:9092 --partitions 3 --replication-factor 1
```

Jalankan producer dua kali tanpa reset membuat event dobel di topic. Job streaming membuang duplikat berdasarkan `id_event`, tetapi reset tetap lebih rapi.

## Desain streaming

- **Event** (193.494 buah, Januari sampai April 2020) memiliki tujuh field: `id_event`, `waktu`, `parent_asin`, `rating`, `helpful_vote`, `verified_purchase`, dan `panjang_review`.
- **Spark Structured Streaming** membaca topic, membuang event ganda berdasarkan `id_event`, memasang watermark 10 hari, lalu mengagregasi per jendela waktu 1 hari dan status pembelian.
- **Tabel Cassandra** `uas.ringkasan_review_harian` memakai partition key `(bulan, status_pembelian)` dan clustering key `hari`, sehingga kueri ringkasan satu bulan untuk satu status pembelian hanya membaca satu partisi.

## Hasil ringkas

| Item | Nilai |
|---|---|
| Baris mentah | 4.624.615 |
| Baris setelah pembersihan | 4.570.960 |
| Event streaming di Kafka | 193.494 |
| Baris ringkasan di Cassandra | 242 |
| Jumlah review pada ringkasan | 193.494 |

Penjelasan lengkap dan visualisasi ada pada laporan.

## Catatan penting dan kendala umum

| Gejala | Penyebab | Solusi |
|---|---|---|
| HDFS kosong setelah container dinyalakan ulang | `ENSURE_NAMENODE_DIR` menunjuk folder yang salah sehingga NameNode memformat ulang setiap start | Gunakan `ENSURE_NAMENODE_DIR: "/tmp/hadoop-hadoop/dfs/name"` di service namenode. Pakai `docker compose stop` dan `start`, jangan `docker compose down` (data HDFS ikut terhapus) |
| Cassandra berhenti sendiri (exit 137) | Memori Docker kurang | Naikkan memori WSL2 menjadi 6 GB dan hentikan YARN selama streaming |
| `CONCURRENT_STREAM_LOG_UPDATE` atau job streaming menunggu resource | Dua job streaming memakai checkpoint yang sama dan menghabiskan core worker | `docker compose restart spark-master spark-worker`, hapus checkpoint, lalu jalankan satu job streaming saja |
| `schema.cql` tidak ditemukan | Volume `./cassandra:/init` salah letak | Pastikan volume berada di service `cassandra`, lalu buat ulang container |
| `Permission denied` saat Spark menulis ke HDFS | Spark menulis sebagai pengguna lain | Pastikan `HADOOP_USER_NAME: hadoop` ada di service Spark |
| `Connection refused` ke `namenode:8020` | NameNode belum siap | Tunggu beberapa detik setelah `docker compose up -d` |
| `cqlsh` gagal terhubung | Cassandra belum selesai start | Tunggu sampai `nodetool status` menampilkan `UN` |

Catatan: data di HDFS, Kafka, dan Cassandra hilang jika container dibuat ulang (`docker compose down`). Simpan dataset asli di folder `data/` dan ulangi langkah pemuatan data bila klaster dibuat ulang.

## Anggota kelompok

| No | Nama | NIM |
|---|---|---|
| 1 | Frista Reynata Budi Atmaja | 23031554154 |
| 2 | Reiviena Bellia Agitha | 23031554143 |
| 3 | Darren Eduardo Manuel Simanjuntak | 23031554187 |
