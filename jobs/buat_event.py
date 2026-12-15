import hashlib
import json
import math
import os
import sys
from datetime import datetime, timezone

BASE = os.path.dirname(os.path.abspath(__file__))
SUMBER = os.path.join(BASE, "..", "data", "Video_Games.jsonl")
OUT = os.path.join(BASE, "..", "data", "events")
mulai = sys.argv[1] if len(sys.argv) > 1 else "2019-12-01"
akhir = sys.argv[2] if len(sys.argv) > 2 else "2020-02-01"
BAGIAN = int(sys.argv[3]) if len(sys.argv) > 3 else 13


def ms(tgl):
    d = datetime.strptime(tgl, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    return int(d.timestamp() * 1000)


t0, t1 = ms(mulai), ms(akhir)
os.makedirs(OUT, exist_ok=True)
for f in os.listdir(OUT):
    if f.endswith(".jsonl"):
        os.remove(os.path.join(OUT, f))

ada, ev = set(), []
with open(SUMBER, encoding="utf-8") as f:
    for baris in f:
        try:
            d = json.loads(baris)
        except ValueError:
            continue
        ts, r = d.get("timestamp"), d.get("rating")
        if ts is None or r is None or not (t0 <= ts < t1) or not (1 <= r <= 5):
            continue
        kunci = f"{d.get('user_id')}|{d.get('parent_asin')}|{ts}"
        idr = hashlib.sha256(kunci.encode()).hexdigest()[:16]
        if idr in ada:
            continue
        ada.add(idr)
        waktu = datetime.fromtimestamp(ts / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        ev.append((ts, {"id_review": idr, "waktu": waktu,
                        "parent_asin": d.get("parent_asin"), "rating": int(r),
                        "helpful_vote": int(d.get("helpful_vote") or 0),
                        "verified_purchase": bool(d.get("verified_purchase"))}))

ev.sort(key=lambda x: x[0])
n = len(ev)
ukuran = math.ceil(n / BAGIAN)
for i in range(BAGIAN):
    potong = ev[i * ukuran:(i + 1) * ukuran]
    if not potong:
        break
    nama = os.path.join(OUT, f"bagian_{i + 1:02d}.jsonl")
    with open(nama, "w", encoding="utf-8", newline="\n") as o:
        for _, e in potong:
            o.write(json.dumps(e, separators=(",", ":")) + "\n")
print("Jumlah event:", n)
if n:
    print("Dari", ev[0][1]["waktu"], "sampai", ev[-1][1]["waktu"])
