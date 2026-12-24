import csv
import re
import subprocess
from collections import defaultdict

SCALES = [2.0, 8.0, 18.0]
MODES = ["fixed", "adaptive"]
SEEDS = [42, 43, 44]
METRICS = ["arrived", "queue", "waiting", "speed_kmh", "occupancy", "travel_time", "stops"]

def parse_summary(output):
    patterns = {
        "arrived": r"Tamamlanan araç\s*:\s*(\d+)",
        "queue": r"Ort\. kuyruk uzunluğu\s*:\s*([\d.]+)",
        "waiting": r"Ort\. bekleme süresi\s*:\s*([\d.]+)",
        "speed_kmh": r"Ort\. hız\s*:\s*[\d.]+\s*m/s\s*\(([\d.]+)\s*km/h\)",
        "occupancy": r"Ort\. doluluk\s*:\s*([\d.]+)",
        "travel_time": r"Ort\. seyahat süresi\s*:\s*([\d.]+)",
        "stops": r"Toplam duruş sayısı\s*:\s*(\d+)",
    }
    data = {}
    for key, pat in patterns.items():
        m = re.search(pat, output)
        data[key] = float(m.group(1)) if m else 0.0
    return data

rows = []
for scale in SCALES:
    for mode in MODES:
        for seed in SEEDS:
            print(f"Çalışıyor -> Mod: {mode.upper()} | Yoğunluk: {scale}x | Seed: {seed}")
            res = subprocess.run(
                [
                    "python", "traffic_controller.py",
                    "--mode", mode,
                    "--scale", str(scale),
                    "--seed", str(seed)
                ],
                capture_output=True, text=True, encoding="utf-8", errors="ignore"
            )
            metrics = parse_summary(res.stdout)
            metrics.update({"scale": scale, "mode": mode, "seed": seed})
            rows.append(metrics)

# Ham sonuçları kaydet
with open("all_experiments_raw.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=["scale", "mode", "seed"] + METRICS)
    writer.writeheader()
    writer.writerows(rows)

# Ortalamaları hesapla
grouped = defaultdict(list)
for r in rows:
    grouped[(r["scale"], r["mode"])].append(r)

summary = {}
summary_rows = []
print("\n=== ORTALAMA SONUÇLAR (3 Seed Ortalaması) ===")
print(f"{'Scale':>6} {'Mode':>10} {'Arrived':>8} {'Queue':>7} {'Wait':>8} {'Speed':>8} {'Occ%':>7} {'TravelT':>8} {'Stops':>7}")
for scale in SCALES:
    for mode in MODES:
        items = grouped[(scale, mode)]
        avg = {m: round(sum(x[m] for x in items) / len(items), 2) for m in METRICS}
        summary[(scale, mode)] = avg
        summary_rows.append({"scale": scale, "mode": mode, **avg})
        print(
            f"{scale:6.1f} {mode:>10} {avg['arrived']:8.2f} {avg['queue']:7.2f} "
            f"{avg['waiting']:8.2f} {avg['speed_kmh']:8.2f} {avg['occupancy']:7.2f} "
            f"{avg['travel_time']:8.2f} {avg['stops']:7.2f}"
        )

with open("experiments_summary.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=["scale", "mode"] + METRICS)
    writer.writeheader()
    writer.writerows(summary_rows)

# Yüzde iyileşme tablosu
print("\n=== YÜZDE DEĞİŞİM (ADAPTIVE vs FIXED) ===")
for scale in SCALES:
    f_m = summary[(scale, "fixed")]
    a_m = summary[(scale, "adaptive")]
    print(f"\n--- Senaryo: {scale}x ---")
    for col, label, lower_better in [
        ("waiting", "Bekleme Süresi", True),
        ("queue", "Kuyruk Uzunluğu", True),
        ("travel_time", "Seyahat Süresi", True),
        ("stops", "Duruş Sayısı", True),
        ("occupancy", "Doluluk (%)", True),
        ("speed_kmh", "Ortalama Hız", False),
        ("arrived", "Tamamlanan Araç (Throughput)", False),
    ]:
        pct = 0.0 if f_m[col] == 0 else ((a_m[col] - f_m[col]) / f_m[col]) * 100
        durum = "iyileşme" if (pct < 0 and lower_better) or (pct > 0 and not lower_better) else "artış/değişim"
        print(f"  {label:30s}: {f_m[col]:7.2f} -> {a_m[col]:7.2f}  ({pct:+.2f}% {durum})")
