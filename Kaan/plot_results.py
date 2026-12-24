import csv
import glob
import re
from collections import defaultdict
import matplotlib.pyplot as plt

def load_csv(path):
    steps_queue = defaultdict(float)
    steps_wait = defaultdict(float)
    total_q, total_w, total_s, count = 0.0, 0.0, 0.0, 0

    with open(path, encoding="utf-8") as f:
        for row in csv.DictReader(f):
            step = int(row["step"])
            q = float(row["queue_length"])
            w = float(row["waiting_time"])
            s = float(row["avg_speed"]) * 3.6  # km/h
            steps_queue[step] += q
            steps_wait[step] += w
            total_q += q
            total_w += w
            total_s += s
            count += 1

    return {
        "avg_queue": total_q / max(count, 1),
        "avg_wait": total_w / max(count, 1),
        "avg_speed": total_s / max(count, 1),
        "series_step": sorted(steps_queue.keys()),
        "series_queue": [steps_queue[k] for k in sorted(steps_queue.keys())],
    }

data = {}
for path in sorted(glob.glob("results_*_scale*.csv")):
    m = re.match(r"results_(fixed|adaptive)_scale([0-9.]+)\.csv", path)
    if m:
        mode, scale = m.group(1), float(m.group(2))
        data.setdefault(scale, {})[mode] = load_csv(path)

scales = sorted(s for s, d in data.items() if "fixed" in d and "adaptive" in d)
if not scales:
    print("Eşleşen fixed/adaptive CSV dosyası bulunamadı!")
    raise SystemExit(1)

labels = [f"{s}x Trafik" for s in scales]
x = range(len(scales))
width = 0.35

# 1) Senaryo Bazlı Bar Grafikleri (Kuyruk, Bekleme, Hız)
fig, axes = plt.subplots(1, 3, figsize=(15, 4.8))
metrics = [
    ("avg_queue", "Ort. Kuyruk Uzunluğu (araç)", "Kavşak Kuyruk Karşılaştırması"),
    ("avg_wait", "Ort. Bekleme Süresi (sn)", "Bekleme Süresi Karşılaştırması"),
    ("avg_speed", "Ort. Hız (km/h)", "Ortalama Hız Karşılaştırması"),
]

for ax, (key, ylabel, title) in zip(axes, metrics):
    f_vals = [data[s]["fixed"][key] for s in scales]
    a_vals = [data[s]["adaptive"][key] for s in scales]
    b1 = ax.bar([i - width / 2 for i in x], f_vals, width, label="Sabit Zamanlı", color="#d9534f")
    b2 = ax.bar([i + width / 2 for i in x], a_vals, width, label="Adaptif", color="#5cb85c")
    ax.set_title(title)
    ax.set_ylabel(ylabel)
    ax.set_xticks(list(x))
    ax.set_xticklabels(labels)
    ax.legend()
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    ax.bar_label(b1, fmt="%.2f", padding=2, fontsize=8)
    ax.bar_label(b2, fmt="%.2f", padding=2, fontsize=8)

plt.tight_layout()
plt.savefig("karsilastirma_ozet.png", dpi=200)
plt.close()

# 2) En Yoğun Senaryoda Zaman İçinde Toplam Kuyruk Değişimi
max_scale = scales[-1]
plt.figure(figsize=(11, 4.5))
plt.plot(
    data[max_scale]["fixed"]["series_step"],
    data[max_scale]["fixed"]["series_queue"],
    label="Sabit Zamanlı", color="#d9534f", alpha=0.85
)
plt.plot(
    data[max_scale]["adaptive"]["series_step"],
    data[max_scale]["adaptive"]["series_queue"],
    label="Adaptif Kontrol", color="#2e8b57", alpha=0.9
)
plt.title(f"Zaman İçinde Toplam Kavşak Kuyruğu ({max_scale}x Yoğun Trafik)")
plt.xlabel("Simülasyon Saniyesi")
plt.ylabel("Toplam Bekleyen Araç (3 Kavşak)")
plt.legend()
plt.grid(linestyle="--", alpha=0.4)
plt.tight_layout()
plt.savefig("kuyruk_zaman_serisi.png", dpi=200)
plt.close()

print("Grafikler kaydedildi: karsilastirma_ozet.png, kuyruk_zaman_serisi.png")