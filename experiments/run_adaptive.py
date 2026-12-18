"""
Adaptif kontrol deney koşuları
3 senaryo x 3 seed = 9 koşuyu sırayla çalıştırır.

Her koşu için:
  1) Karar servisini yeniden başlatır (önceki koşunun hafızası silinsin)
  2) sumo-bridge'i ilgili senaryo / seed / RUN_ID ile çalıştırır
  3) Başlangıç-bitiş zamanlarını results/adaptive_runs_log.csv'ye yazar

Kullanım (repo kök klasöründen):
  python experiments/run_adaptive.py                      # 9 koşunun hepsi
  python experiments/run_adaptive.py --scenarios s2 --seeds 1 --max-steps 600   # kısa test
"""
import argparse
import csv
import os
import subprocess
import sys
import time
from datetime import datetime, timezone

SCENARIOS = {
    "normal": "sumo/scenarios/normal.sumocfg",
    "s1": "sumo/scenarios/s1_bagdat_surge.sumocfg",
    "s2": "sumo/scenarios/s2_cetinemec_closure.sumocfg",
}
LOG_FILE = os.path.join("results", "adaptive_runs_log.csv")


def now_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def run(cmd):
    """Bir komutu çalıştırır, çıktısını ekrana aktarır, çıkış kodunu döner."""
    print(">>", " ".join(cmd), flush=True)
    return subprocess.call(cmd)


def append_log(row):
    new_file = not os.path.exists(LOG_FILE)
    os.makedirs(os.path.dirname(LOG_FILE), exist_ok=True)
    with open(LOG_FILE, "a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        if new_file:
            writer.writerow(["run_id", "scenario", "seed", "max_steps",
                             "start_utc", "end_utc", "exit_code"])
        writer.writerow(row)


def main():
    parser = argparse.ArgumentParser(description="Adaptif kontrol deney koşuları")
    parser.add_argument("--scenarios", nargs="+", default=list(SCENARIOS),
                        choices=list(SCENARIOS), help="Koşulacak senaryolar")
    parser.add_argument("--seeds", nargs="+", type=int, default=[1, 2, 3])
    parser.add_argument("--max-steps", type=int, default=4200)
    parser.add_argument("--prefix", default="adaptive",
                        help="RUN_ID ön eki (testlerde 'test_adaptive' verin)")
    parser.add_argument("--warmup", type=int, default=60,
                        help="Sistem açıldıktan sonra Spark için bekleme (sn)")
    args = parser.parse_args()

    runs = [(s, seed) for s in args.scenarios for seed in args.seeds]
    print(f"Toplam {len(runs)} koşu: {runs}")

    # Ana servisleri aç (köprü hariç); Spark'ın hazır olması için bekle
    if run(["docker", "compose", "up", "-d",
            "kafka", "spark", "decision-service", "clickhouse", "grafana"]) != 0:
        sys.exit("Servisler açılamadı. Docker Desktop açık mı?")
    print(f"Spark'ın hazır olması için {args.warmup} sn bekleniyor...", flush=True)
    time.sleep(args.warmup)

    for i, (scenario, seed) in enumerate(runs, start=1):
        run_id = f"{args.prefix}_{scenario}_seed{seed}"
        print("\n" + "=" * 70)
        print(f"[{i}/{len(runs)}] {run_id} başlıyor ({now_utc()} UTC)")
        print("=" * 70, flush=True)

        # 1) Karar servisini sıfırla
        run(["docker", "compose", "restart", "decision-service"])
        time.sleep(10)

        # 2) Koşuyu çalıştır
        start = now_utc()
        code = run([
            "docker", "compose", "run", "--rm",
            "-e", f"SUMO_CONFIG={SCENARIOS[scenario]}",
            "-e", f"SEED={seed}",
            "-e", f"RUN_ID={run_id}",
            "-e", f"MAX_STEPS={args.max_steps}",
            "-e", "START_DELAY_S=0",
            "-e", "INITIAL_PROGRAM=fixed",
            "sumo-bridge",
        ])
        end = now_utc()

        # 3) Kayıt
        append_log([run_id, scenario, seed, args.max_steps, start, end, code])
        print(f"[{i}/{len(runs)}] {run_id} bitti (çıkış kodu {code})", flush=True)

        # Spark son pencereleri kapatsın
        time.sleep(15)

    print(f"\nTüm koşular bitti. Kayıt: {LOG_FILE}")


if __name__ == "__main__":
    main()