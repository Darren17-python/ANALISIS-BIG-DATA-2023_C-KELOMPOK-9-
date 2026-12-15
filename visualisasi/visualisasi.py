import glob
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

BASE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(BASE, "..", "data")
OUT = os.path.join(BASE, "gambar")
os.makedirs(OUT, exist_ok=True)


def baca(nama):
    """Baca semua part-*.csv dari folder hasil Spark (hasil hdfs dfs -get)."""
    berkas = glob.glob(os.path.join(DATA, nama + "_csv", "part-*.csv"))
    if not berkas:
        raise SystemExit("CSV tidak ditemukan untuk: " + nama)
    return pd.concat([pd.read_csv(f) for f in berkas], ignore_index=True)


def simpan(fig, nama):
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, nama + ".png"), dpi=150)
    plt.close(fig)
    print("Tersimpan:", nama + ".png")


# 1. Tren review dan rating
tren = baca("tren_bulanan")
tren["tanggal"] = pd.to_datetime(dict(year=tren["tahun"], month=tren["bulan"], day=1))
tren = tren.sort_values("tanggal")
tren["jumlah_x_rating"] = tren["jumlah_review"] * tren["rata_rating"]
tahunan = tren.groupby("tahun").agg(jumlah=("jumlah_review", "sum"),
                                    skor=("jumlah_x_rating", "sum"))
tahunan["rata_rating"] = tahunan["skor"] / tahunan["jumlah"]
musiman = tren.groupby("bulan")["jumlah_review"].sum()

fig, ax = plt.subplots(3, 1, figsize=(10, 11))
ax[0].plot(tren["tanggal"], tren["jumlah_review"], color="#2a6fb0")
ax[0].set_title("Jumlah review per bulan")
ax[0].set_ylabel("Jumlah review")
ax[1].plot(tahunan.index, tahunan["rata_rating"], marker="o", color="#d9822b")
ax[1].set_title("Rata-rata rating per tahun")
ax[1].set_ylabel("Rata-rata rating")
ax[1].set_ylim(1, 5)
ax[2].bar(musiman.index, musiman.values, color="#3a9a6b")
ax[2].set_title("Total review menurut bulan kalender (semua tahun)")
ax[2].set_xlabel("Bulan")
ax[2].set_ylabel("Jumlah review")
ax[2].set_xticks(range(1, 13))
simpan(fig, "1_tren")

# 2. Verified vs non-verified
ver = baca("verified_vs_non")
ver["label"] = ver["verified_purchase"].astype(str).map(
    {"True": "Terverifikasi", "False": "Tidak terverifikasi"})
fig, ax = plt.subplots(1, 3, figsize=(12, 4))
for a, kolom, judul in zip(ax, ["jumlah_review", "rata_rating", "rata_helpful"],
                           ["Jumlah review", "Rata-rata rating", "Rata-rata helpful vote"]):
    a.bar(ver["label"], ver[kolom], color=["#2a6fb0", "#d9822b"])
    a.set_title(judul)
    for i, v in enumerate(ver[kolom]):
        a.text(i, v, f"{v:,.2f}" if kolom != "jumlah_review" else f"{int(v):,}",
               ha="center", va="bottom", fontsize=9)
simpan(fig, "2_verified")

# 3. Produk teratas
top = baca("produk_teratas").sort_values("jumlah_review")
fig, ax = plt.subplots(figsize=(9, 5))
ax.barh(top["parent_asin"], top["jumlah_review"], color="#2a6fb0")
for i, (j, r) in enumerate(zip(top["jumlah_review"], top["rata_rating"])):
    ax.text(j, i, f"  {int(j):,} (rating {r:.2f})", va="center", fontsize=8)
ax.set_title("10 produk dengan review terbanyak")
ax.set_xlabel("Jumlah review")
ax.set_xlim(0, top["jumlah_review"].max() * 1.3)
simpan(fig, "3_produk_teratas")

# 4. Panjang review dan helpful vote per rating
pj = baca("panjang_per_rating").sort_values("rating")
pj["rating"] = pj["rating"].astype(int)
fig, ax = plt.subplots(1, 3, figsize=(13, 4))
ax[0].bar(pj["rating"], pj["jumlah_review"], color="#3a9a6b")
ax[0].set_title("Jumlah review per rating")
ax[1].bar(pj["rating"], pj["rata_panjang"], color="#2a6fb0")
ax[1].set_title("Rata-rata panjang review (karakter)")
ax[2].bar(pj["rating"], pj["rata_helpful"], color="#d9822b")
ax[2].set_title("Rata-rata helpful vote")
for a in ax:
    a.set_xlabel("Rating")
simpan(fig, "4_panjang_per_rating")
