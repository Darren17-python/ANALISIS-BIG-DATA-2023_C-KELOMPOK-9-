CREATE KEYSPACE IF NOT EXISTS uas
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Pola kueri: ringkasan harian pada satu bulan untuk satu status pembelian.
-- Partition key  : (bulan, status_pembelian), data satu bulan berada dalam satu partisi
-- Clustering key : hari, baris terurut menurut tanggal sehingga tren mudah dibaca
CREATE TABLE IF NOT EXISTS uas.ringkasan_review_harian (
  bulan             text,
  status_pembelian  text,
  hari              timestamp,
  jumlah_review     bigint,
  rata_rating       double,
  total_helpful     bigint,
  PRIMARY KEY ((bulan, status_pembelian), hari)
) WITH CLUSTERING ORDER BY (hari ASC);
