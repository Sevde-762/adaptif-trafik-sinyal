"""
Rapor icin tablolar ve grafikler

analyze_results.py'nin urettigi CSV dosyalarini ve kuyruk ciktilarini okur;
sabit ve adaptif kontrolu karsilastiran grafikleri ve Markdown tablolarini uretir.
Adaptif kosular henuz yoksa grafikler sadece sabit kontrolle cizilir.

Uretilen dosyalar (report/figures/ klasorunde):
    fig1_bekleme_suresi.png      senaryo bazinda ortalama bekleme (3 seed ort. +/- std)
    fig2_seyahat_suresi.png      senaryo bazinda ortalama seyahat suresi
    fig3_kavsak_kuyruk.png       kavsak bazinda ortalama kuyruk uzunlugu
    fig4_kuyruk_zaman.png        yogun kavsakta kuyrugun zamana gore degisimi
    fig5_iyilesme.png            adaptif kontrolun yuzde iyilesmesi (adaptif varsa)
    tablolar.md                  rapora kopyalanacak sonuc tablolari

Kullanim (once analyze_results.py calistirilmali):
    python analysis/make_figures.py
"""
import argparse
import json
import os
import xml.etree.ElementTree as ET

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_CONFIG = os.path.join(REPO_ROOT, "analysis", "experiment_config.json")
FIG_DIR = os.path.join(REPO_ROOT, "report", "figures")

# Renkler: yontem kimligi (sabit = mavi, adaptif = turuncu); metin renkleri ayri
COLORS = {"fixed": "#257de0", "adaptive": "#f47230"}
LABELS = {"fixed": "Sabit zamanlı", "adaptive": "Adaptif"}
SCEN_LABELS = {"normal": "Normal", "s1": "S1: Bağdat\nani talep", "s2": "S2: Çetin Emeç\nşerit kapanması"}
TEXT, TEXT2, GRID = "#191919", "#666666", "#e6e6e6"
# Zaman grafigi icin: her yogunluk senaryosunda en cok etkilenen kavsak ve yogunluk donemi
STRESS = {"s1": ("GS_1570458616", 1200, 2400), "s2": ("GS_1568106160", 900, 2700)}

plt.rcParams.update({
    "font.size": 10, "axes.edgecolor": TEXT2, "axes.labelcolor": TEXT,
    "xtick.color": TEXT2, "ytick.color": TEXT2, "axes.titlesize": 11,
    "axes.titleweight": "bold", "axes.titlecolor": TEXT, "figure.dpi": 150,
})


def style(ax):
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def grouped_bars(ax, data, value, err, methods, scenarios, fmt="{:.1f}"):
    """Senaryo gruplari icinde yontem basina bir cubuk; ustunde deger etiketi."""
    width = 0.36
    x = np.arange(len(scenarios))
    for i, m in enumerate(methods):
        vals = [data.loc[(m, s), value] if (m, s) in data.index else np.nan for s in scenarios]
        errs = [data.loc[(m, s), err] if (m, s) in data.index else 0 for s in scenarios]
        pos = x + (i - (len(methods) - 1) / 2) * (width + 0.02)
        ax.bar(pos, vals, width, color=COLORS[m], label=LABELS[m],
               yerr=errs, error_kw={"ecolor": TEXT2, "elinewidth": 1, "capsize": 3})
        for p, v, e in zip(pos, vals, errs):
            if not np.isnan(v):
                ax.text(p, v + (e or 0) + ax.get_ylim()[1] * 0.01, fmt.format(v),
                        ha="center", va="bottom", fontsize=8.5, color=TEXT)
    ax.set_xticks(x, [SCEN_LABELS.get(s, s) for s in scenarios])
    style(ax)


def queue_timeseries(results_dir, method, scenario, seeds, edges, demand_end, smooth=90):
    """Bir kavsagin kuyrugunu (m) zamana gore okur; seed ortalamasi + kayan ortalama."""
    series = []
    for seed in seeds:
        path = os.path.join(results_dir, f"{method}_{scenario}_seed{seed}_queue.xml")
        if not os.path.exists(path):
            continue
        q = np.zeros(int(demand_end) + 1)
        for _, el in ET.iterparse(path):
            if el.tag == "data":
                t = int(float(el.get("timestep")))
                if t <= demand_end:
                    q[t] = sum(float(l.get("queueing_length")) for l in el.iter("lane")
                               if l.get("id").rsplit("_", 1)[0] in edges)
                el.clear()
        series.append(q)
    if not series:
        return None
    mean = np.mean(series, axis=0)
    return pd.Series(mean).rolling(smooth, min_periods=1).mean()


def main():
    parser = argparse.ArgumentParser(description="Rapor grafikleri ve tablolari")
    parser.add_argument("--config", default=DEFAULT_CONFIG)
    args = parser.parse_args()
    with open(args.config, encoding="utf-8") as f:
        config = json.load(f)
    results_dir = os.path.join(REPO_ROOT, config["results_dir"])
    os.makedirs(FIG_DIR, exist_ok=True)

    mean = pd.read_csv(os.path.join(results_dir, "summary_mean.csv")).set_index(["method", "scenario"])
    queues = pd.read_csv(os.path.join(results_dir, "queue_per_tls.csv"))
    methods = [m for m in ("fixed", "adaptive") if m in mean.index.get_level_values(0)]
    scenarios = [s for s in ("normal", "s1", "s2") if s in mean.index.get_level_values(1)]
    seeds = config["seeds"]

    # Sekil 1-2: bekleme ve seyahat suresi
    for name, value, title, ylabel in [
        ("fig1_bekleme_suresi.png", "waiting_time_s", "Araç başına ortalama bekleme süresi", "saniye"),
        ("fig2_seyahat_suresi.png", "travel_time_s", "Araç başına ortalama seyahat süresi", "saniye"),
    ]:
        fig, ax = plt.subplots(figsize=(7, 4))
        ax.set_ylim(0, mean[value].max() * 1.25)
        grouped_bars(ax, mean, value, value + "_std", methods, scenarios)
        ax.set_title(title, loc="left")
        ax.set_ylabel(ylabel)
        if len(methods) > 1:
            ax.legend(frameon=False, loc="upper left")
        fig.text(0.01, 0.01, "3 seed ortalaması; hata çubukları standart sapma", fontsize=8, color=TEXT2)
        fig.tight_layout(rect=(0, 0.03, 1, 1))
        fig.savefig(os.path.join(FIG_DIR, name))
        plt.close(fig)

    # Sekil 3: kavsak bazinda kuyruk (senaryo basina bir panel, ayni y ekseni)
    tls_order = ["ust", "alt", "sag"]
    tls_label = {"ust": "Üst", "alt": "Alt", "sag": "Sağ"}
    fig, axes = plt.subplots(1, len(scenarios), figsize=(9, 3.6), sharey=True)
    axes = np.atleast_1d(axes)
    ymax = queues["queue_avg_m"].max() * 1.25
    for ax, s in zip(axes, scenarios):
        sub = queues[queues["scenario"] == s].set_index(["method", "tls_name"])
        x = np.arange(len(tls_order))
        for i, m in enumerate(methods):
            vals = [sub.loc[(m, t), "queue_avg_m"] if (m, t) in sub.index else np.nan for t in tls_order]
            pos = x + (i - (len(methods) - 1) / 2) * 0.38
            ax.bar(pos, vals, 0.36, color=COLORS[m], label=LABELS[m])
            for p, v in zip(pos, vals):
                if not np.isnan(v):
                    ax.text(p, v + ymax * 0.01, f"{v:.0f}", ha="center", va="bottom", fontsize=8, color=TEXT)
        ax.set_xticks(x, [tls_label[t] for t in tls_order])
        ax.set_title(SCEN_LABELS[s].replace("\n", " "), fontsize=9.5, loc="left")
        ax.set_ylim(0, ymax)
        style(ax)
    axes[0].set_ylabel("ortalama kuyruk (m)")
    if len(methods) > 1:
        axes[0].legend(frameon=False, loc="upper left", fontsize=8.5)
    fig.suptitle("Kavşak bazında ortalama kuyruk uzunluğu", x=0.01, ha="left",
                 fontweight="bold", fontsize=11, color=TEXT)
    fig.tight_layout()
    fig.savefig(os.path.join(FIG_DIR, "fig3_kavsak_kuyruk.png"))
    plt.close(fig)

    # Sekil 4: yogun kavsakta kuyrugun zamana gore degisimi
    stress = [s for s in ("s1", "s2") if s in scenarios]
    if stress:
        fig, axes = plt.subplots(1, len(stress), figsize=(9, 3.6))
        axes = np.atleast_1d(axes)
        for ax, s in zip(axes, stress):
            tls, a, b = STRESS[s]
            edges = set(config["tls_approach_edges"][tls])
            ax.axvspan(a / 60, b / 60, color="#f2f2f2", zorder=0)
            ax.text((a + b) / 120, 0.02, "yoğunluk dönemi", transform=ax.get_xaxis_transform(),
                    ha="center", va="bottom", fontsize=8, color=TEXT2)
            for m in methods:
                q = queue_timeseries(results_dir, m, s, seeds, edges, config["demand_end_s"])
                if q is not None:
                    ax.plot(np.arange(len(q)) / 60, q, color=COLORS[m], linewidth=2, label=LABELS[m])
            name = config["tls_names"].get(tls, tls)
            ax.set_title(f"{SCEN_LABELS[s].replace(chr(10), ' ')}: {tls_label.get(name, name)} kavşak",
                         fontsize=9.5, loc="left")
            ax.set_xlabel("simülasyon zamanı (dk)")
            ax.set_ylim(bottom=0)
            style(ax)
        axes[0].set_ylabel("kuyruk uzunluğu (m)")
        if len(methods) > 1:
            axes[0].legend(frameon=False, loc="upper left", fontsize=8.5)
        fig.suptitle("Yoğun kavşakta kuyruğun zamana göre değişimi (3 seed ort., 90 sn kayan ortalama = 1 sinyal devresi)",
                     x=0.01, ha="left", fontweight="bold", fontsize=11, color=TEXT)
        fig.tight_layout()
        fig.savefig(os.path.join(FIG_DIR, "fig4_kuyruk_zaman.png"))
        plt.close(fig)

    # Sekil 5 + tablolar: adaptif kosular varsa yuzde iyilesme
    lines = ["# Sonuç tabloları", "",
             "Tüm değerler 3 seed (1, 2, 3) ortalamasıdır; parantez içi standart sapmadır.", ""]
    metric_rows = [("waiting_time_s", "Bekleme süresi (sn)"), ("travel_time_s", "Seyahat süresi (sn)"),
                   ("time_loss_s", "Zaman kaybı (sn)"), ("avg_speed_ms", "Ortalama hız (m/s)"),
                   ("stops", "Duruş sayısı (araç başına)"), ("throughput_vph", "Throughput (araç/saat)"),
                   ("queue_avg_m", "Ortalama kuyruk (m)"), ("queue_max_m", "Maksimum kuyruk (m)")]
    comp_path = os.path.join(results_dir, "comparison.csv")
    comp = pd.read_csv(comp_path).set_index("scenario") if ("adaptive" in methods and os.path.exists(comp_path)) else None

    for s in scenarios:
        lines += [f"## {SCEN_LABELS[s].replace(chr(10), ' ')}", ""]
        header = "| Metrik | " + " | ".join(LABELS[m] for m in methods)
        sep = "|---|" + "---|" * len(methods)
        if comp is not None:
            header += " | Değişim |"
            sep += "---|"
        else:
            header += " |"
        lines += [header, sep]
        for key, label in metric_rows:
            cells = []
            for m in methods:
                v, sd = mean.loc[(m, s), key], mean.loc[(m, s), key + "_std"]
                cells.append(f"{v:.2f} ({sd:.2f})")
            row = f"| {label} | " + " | ".join(cells)
            if comp is not None and s in comp.index:
                imp = comp.loc[s, f"{key}_improvement_pct"]
                row += f" | {'+' if imp >= 0 else ''}{imp:.1f}% |"
            else:
                row += " |"
            lines.append(row)
        lines.append("")
    if comp is not None:
        lines += ["Değişim sütunu: adaptif kontrolün sabit kontrole göre iyileşmesi. Pozitif değer iyileşme, "
                  "negatif değer kötüleşme demektir (bekleme, kuyruk vb. için azalma; hız ve throughput için artış).", ""]

        fig, ax = plt.subplots(figsize=(8, 4))
        keys = [("waiting_time_s", "Bekleme"), ("travel_time_s", "Seyahat süresi"),
                ("stops", "Duruş sayısı"), ("queue_avg_m", "Ort. kuyruk")]
        x = np.arange(len(keys))
        scen_colors = {"normal": "#9c9c9c", "s1": "#00b894", "s2": "#6a4ce2"}
        for i, s in enumerate([s for s in scenarios if s in comp.index]):
            vals = [round(comp.loc[s, f"{k}_improvement_pct"], 1) + 0.0 for k, _ in keys]
            pos = x + (i - 1) * 0.27
            ax.bar(pos, vals, 0.25, color=scen_colors[s], label=SCEN_LABELS[s].replace("\n", " "))
            for p, v in zip(pos, vals):
                ax.text(p, v + (1 if v >= 0 else -1), f"{v:+.0f}%".replace("+0%", "0%").replace("-0%", "0%"), ha="center",
                        va="bottom" if v >= 0 else "top", fontsize=8, color=TEXT)
        ax.axhline(0, color=TEXT2, linewidth=0.8)
        ax.set_xticks(x, [l for _, l in keys])
        ax.set_ylabel("iyileşme (%)")
        ax.set_title("Adaptif kontrolün sabit kontrole göre iyileşmesi", loc="left")
        ax.legend(frameon=False, fontsize=8.5)
        style(ax)
        fig.tight_layout()
        fig.savefig(os.path.join(FIG_DIR, "fig5_iyilesme.png"))
        plt.close(fig)

    with open(os.path.join(FIG_DIR, "tablolar.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    print("Grafikler ve tablolar:", FIG_DIR)
    for name in sorted(os.listdir(FIG_DIR)):
        print("  ", name)


if __name__ == "__main__":
    main()
