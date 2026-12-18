"""
Deney sonuclarinin analizi

results/ klasorundeki SUMO ciktilarini (tripinfos, stats, queue) okur ve
her kosu icin trafik metriklerini hesaplar. Sonra 3 seed'in ortalamasini
alir ve sabit (fixed) ile adaptif (adaptive) kontrol arasindaki yuzde
degisimi hesaplar.

Uretilen dosyalar (results/ klasorunde):
    summary_runs.csv        her kosunun metrikleri
    summary_mean.csv        yontem x senaryo icin 3 seed ortalamasi ve std
    comparison.csv          sabit -> adaptif yuzde degisim (adaptif kosular varsa)
    queue_per_tls.csv       kavsak bazinda ortalama ve maksimum kuyruk

Metrikler (arac basina ortalama, sadece yolculugunu tamamlayan araclar):
    waiting_time_s   bekleme suresi (hiz < 0,1 m/s oldugu sure)
    travel_time_s    seyahat suresi (aga giris bekleme suresi dahil)
    depart_delay_s   aga giris icin bekleme (asiri sikisiklik gostergesi)
    time_loss_s      serbest akisa gore zaman kaybi
    avg_speed_ms     ortalama hiz (yol uzunlugu / sure)
    stops            durus sayisi (waitingCount)
    throughput_vph   talep suresi icinde yolculugunu tamamlayan arac / saat
    teleports        SUMO'nun sikisma nedeniyle isinladigi arac sayisi
Kuyruk: kavsaga giren yollardaki (olcum yollari dahil) toplam kuyruk uzunlugu (m).

Kullanim (repo kok klasorunde):
    python analysis/analyze_results.py
"""
import argparse
import json
import os
import re
import xml.etree.ElementTree as ET

import pandas as pd

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_CONFIG = os.path.join(REPO_ROOT, "analysis", "experiment_config.json")
FILE_RE = re.compile(r"^(?P<method>[a-z]+)_(?P<scenario>[a-z0-9]+)_seed(?P<seed>\d+)_tripinfos\.xml$")

# Dusuk olmasi iyi olan metrikler (yuzde iyilesme = azalma)
LOWER_IS_BETTER = ["waiting_time_s", "travel_time_s", "depart_delay_s", "time_loss_s",
                   "stops", "teleports", "queue_avg_m", "queue_max_m"]
HIGHER_IS_BETTER = ["avg_speed_ms", "throughput_vph"]


def trip_metrics(path, demand_end):
    rows = []
    for _, el in ET.iterparse(path):
        if el.tag == "tripinfo":
            rows.append({
                "duration": float(el.get("duration")),
                "depart_delay": float(el.get("departDelay")),
                "waiting": float(el.get("waitingTime")),
                "stops": int(el.get("waitingCount")),
                "time_loss": float(el.get("timeLoss")),
                "length": float(el.get("routeLength")),
                "arrival": float(el.get("arrival")),
            })
            el.clear()
    df = pd.DataFrame(rows)
    return {
        "vehicles": len(df),
        "waiting_time_s": df["waiting"].mean(),
        "travel_time_s": (df["duration"] + df["depart_delay"]).mean(),
        "depart_delay_s": df["depart_delay"].mean(),
        "time_loss_s": df["time_loss"].mean(),
        "avg_speed_ms": (df["length"] / df["duration"]).mean(),
        "stops": df["stops"].mean(),
        "throughput_vph": (df["arrival"] <= demand_end).sum() * 3600.0 / demand_end,
    }


def teleports(path):
    if not os.path.exists(path):
        return float("nan")
    node = ET.parse(path).getroot().find("teleports")
    return int(node.get("total")) if node is not None else float("nan")


def queue_metrics(path, tls_edges, demand_end):
    """Her zaman adiminda kavsaga giren yollardaki kuyruklari toplar."""
    edge_to_tls = {e: t for t, edges in tls_edges.items() for e in edges}
    per_step = {t: {} for t in tls_edges}
    for _, el in ET.iterparse(path):
        if el.tag != "data":
            continue
        step = float(el.get("timestep"))
        if step <= demand_end:
            totals = dict.fromkeys(tls_edges, 0.0)
            for lane in el.iter("lane"):
                edge = lane.get("id").rsplit("_", 1)[0]
                tls = edge_to_tls.get(edge)
                if tls:
                    totals[tls] += float(lane.get("queueing_length"))
            for t, v in totals.items():
                per_step[t][step] = v
        el.clear()
    result = {}
    for t, series in per_step.items():
        # queue ciktisi kuyruk olmayan adimlari yazmaz; o adimlar 0 sayilir
        n_steps = int(demand_end)
        values = list(series.values()) + [0.0] * (n_steps - len(series))
        result[t] = (sum(values) / n_steps, max(values) if values else 0.0)
    return result


def main():
    parser = argparse.ArgumentParser(description="SUMO deney sonuclarini analiz eder")
    parser.add_argument("--config", default=DEFAULT_CONFIG)
    args = parser.parse_args()
    with open(args.config, encoding="utf-8") as f:
        config = json.load(f)

    results_dir = os.path.join(REPO_ROOT, config["results_dir"])
    demand_end = config["demand_end_s"]
    tls_edges = config["tls_approach_edges"]
    tls_names = config.get("tls_names", {})

    run_rows, queue_rows = [], []
    for name in sorted(os.listdir(results_dir)):
        m = FILE_RE.match(name)
        if not m:
            continue
        method, scenario, seed = m["method"], m["scenario"], int(m["seed"])
        prefix = os.path.join(results_dir, f"{method}_{scenario}_seed{seed}_")
        print(f"Okunuyor: {method} | {scenario} | seed {seed}")

        row = {"method": method, "scenario": scenario, "seed": seed}
        row.update(trip_metrics(prefix + "tripinfos.xml", demand_end))
        row["teleports"] = teleports(prefix + "stats.xml")

        queues = queue_metrics(prefix + "queue.xml", tls_edges, demand_end)
        row["queue_avg_m"] = sum(avg for avg, _ in queues.values()) / len(queues)
        row["queue_max_m"] = max(mx for _, mx in queues.values())
        run_rows.append(row)
        for tls, (avg, mx) in queues.items():
            queue_rows.append({"method": method, "scenario": scenario, "seed": seed,
                               "tls_id": tls, "tls_name": tls_names.get(tls, tls),
                               "queue_avg_m": avg, "queue_max_m": mx})

    if not run_rows:
        raise SystemExit(f"{results_dir} icinde kosu ciktisi bulunamadi.")

    runs = pd.DataFrame(run_rows)
    metrics = LOWER_IS_BETTER + HIGHER_IS_BETTER
    runs.round(3).to_csv(os.path.join(results_dir, "summary_runs.csv"), index=False)

    grouped = runs.groupby(["method", "scenario"])
    mean = grouped[metrics].mean()
    std = grouped[metrics].std().add_suffix("_std")
    summary = pd.concat([mean, std], axis=1)
    summary["n_seeds"] = grouped.size()
    summary.round(3).to_csv(os.path.join(results_dir, "summary_mean.csv"))

    q = pd.DataFrame(queue_rows).groupby(["method", "scenario", "tls_id", "tls_name"])[
        ["queue_avg_m", "queue_max_m"]].mean()
    q.round(2).to_csv(os.path.join(results_dir, "queue_per_tls.csv"))

    print("\n=== 3 seed ortalamasi ===")
    print(mean[["waiting_time_s", "travel_time_s", "avg_speed_ms", "stops",
                "throughput_vph", "queue_avg_m"]].round(2).to_string())

    methods = set(runs["method"])
    if {"fixed", "adaptive"} <= methods:
        comp = []
        for scenario in sorted(set(runs["scenario"])):
            if ("fixed", scenario) not in mean.index or ("adaptive", scenario) not in mean.index:
                continue
            f, a = mean.loc[("fixed", scenario)], mean.loc[("adaptive", scenario)]
            row = {"scenario": scenario}
            for k in metrics:
                change = (a[k] - f[k]) / f[k] * 100 if f[k] else float("nan")
                row[f"{k}_fixed"] = f[k]
                row[f"{k}_adaptive"] = a[k]
                row[f"{k}_change_pct"] = change
                # iyilesme: dusuk-iyi metriklerde azalma, yuksek-iyi metriklerde artis
                row[f"{k}_improvement_pct"] = -change if k in LOWER_IS_BETTER else change
            comp.append(row)
        comp_df = pd.DataFrame(comp)
        comp_df.round(2).to_csv(os.path.join(results_dir, "comparison.csv"), index=False)
        print("\n=== Adaptif kontrolun iyilesmesi (%) ===")
        cols = [f"{k}_improvement_pct" for k in ["waiting_time_s", "travel_time_s",
                                                  "stops", "queue_avg_m", "throughput_vph"]]
        print(comp_df.set_index("scenario")[cols].round(1).to_string())
    else:
        print("\nAdaptif kosu ciktilari henuz yok; karsilastirma (comparison.csv) atlandi.")

    print("\nCSV dosyalari:", results_dir)


if __name__ == "__main__":
    main()
