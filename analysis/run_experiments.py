"""
Sabit zamanli deney kosulari

Her senaryoyu her seed ile SUMO'da (ekransiz) calistirir. Ciktilar
results/ klasorune su adlarla yazilir:
    fixed_<senaryo>_seed<N>_tripinfos.xml
    fixed_<senaryo>_seed<N>_stats.xml
    fixed_<senaryo>_seed<N>_queue.xml
Adaptif kosular ayni adlandirmayla (adaptive_...) sumo-bridge tarafindan uretilir.

Senaryo configleri ../tls/signal_plans.add.xml dosyasini yukler; bu dosyada
"fixed" plan en son tanimlandigi icin her kavsak simulasyon boyunca "fixed"
planinda calisir. Script bunu her kosunun basinda TraCI ile kontrol eder.

Ayarlar analysis/experiment_config.json dosyasindan okunur.

Kullanim (repo kok klasorunde):
    python analysis/run_experiments.py
    python analysis/run_experiments.py --scenarios s1 --seeds 2
"""
import argparse
import csv
import json
import os
import shutil
import subprocess
import sys
import time

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_CONFIG = os.path.join(REPO_ROOT, "analysis", "experiment_config.json")
TLS_IDS = ["GS_1570458616", "GS_1568106160", "GS_11781404280"]
METHOD = "fixed"


def find_sumo(name):
    """SUMO_HOME/bin icinde, yoksa PATH'te SUMO programini bulur."""
    sumo_home = os.environ.get("SUMO_HOME")
    if sumo_home:
        for candidate in (name, name + ".exe"):
            path = os.path.join(sumo_home, "bin", candidate)
            if os.path.isfile(path):
                return path
    path = shutil.which(name)
    if path:
        return path
    sys.exit(f"HATA: '{name}' bulunamadi. SUMO kurulu mu, SUMO_HOME ayarli mi?")


def check_initial_programs(sumo, cfg_path):
    """Simulasyon baslarken uc kavsagin da 'fixed' planinda oldugunu dogrular."""
    import traci
    traci.start([sumo, "-c", cfg_path, "--no-warnings", "--duration-log.statistics", "false",
                 "--tripinfo-output", os.devnull, "--statistic-output", os.devnull,
                 "--queue-output", os.devnull], stdout=subprocess.DEVNULL)
    try:
        programs = {t: traci.trafficlight.getProgram(t) for t in TLS_IDS}
    finally:
        traci.close()
    wrong = {t: p for t, p in programs.items() if p != "fixed"}
    if wrong:
        sys.exit(f"HATA: Bu kavsaklar 'fixed' ile baslamiyor: {wrong}")


def run_one(sumo, cfg_path, scenario, seed, results_dir):
    # SUMO, --output-prefix'i config klasorune gore cozer; bu yuzden goreli yol verilir
    rel_dir = os.path.relpath(results_dir, os.path.dirname(cfg_path))
    prefix = os.path.join(rel_dir, f"{METHOD}_{scenario}_seed{seed}_")
    cmd = [sumo, "-c", cfg_path, "--seed", str(seed),
           "--output-prefix", prefix, "--no-warnings"]
    start = time.time()
    result = subprocess.run(cmd, capture_output=True, text=True)
    elapsed = round(time.time() - start, 1)
    if result.returncode != 0:
        print(result.stderr[-2000:])
    return result.returncode, elapsed


def main():
    parser = argparse.ArgumentParser(description="Sabit zamanli SUMO kosulari")
    parser.add_argument("--config", default=DEFAULT_CONFIG)
    parser.add_argument("--scenarios", nargs="*", help="ornek: normal s1 s2")
    parser.add_argument("--seeds", nargs="*", type=int, help="ornek: 1 2 3")
    args = parser.parse_args()

    with open(args.config, encoding="utf-8") as f:
        config = json.load(f)

    scenarios = args.scenarios or list(config["scenarios"])
    seeds = args.seeds or config["seeds"]
    results_dir = os.path.join(REPO_ROOT, config["results_dir"])
    os.makedirs(results_dir, exist_ok=True)
    # Kosu ciktilari buyuk dosyalar; GitHub'a gitmesinler diye klasore kendi .gitignore'u konur
    gitignore = os.path.join(results_dir, ".gitignore")
    if not os.path.exists(gitignore):
        with open(gitignore, "w", encoding="utf-8") as f:
            f.write("# Kosu ciktilari repoya eklenmez\n*\n")
    sumo = find_sumo(config["sumo_binary"])

    print(f"SUMO: {sumo}")
    print(f"Senaryolar: {scenarios} | Seedler: {seeds} | Cikti: {results_dir}\n")

    log_path = os.path.join(results_dir, f"{METHOD}_run_log.csv")
    new_log = not os.path.exists(log_path)
    with open(log_path, "a", newline="", encoding="utf-8") as log_file:
        log = csv.writer(log_file)
        if new_log:
            log.writerow(["method", "scenario", "seed", "return_code", "wall_time_s", "finished_at"])

        for scenario in scenarios:
            cfg_path = os.path.join(REPO_ROOT, config["scenarios"][scenario])
            check_initial_programs(sumo, cfg_path)
            for seed in seeds:
                print(f"-> {METHOD} | {scenario} | seed {seed} ...", end=" ", flush=True)
                code, elapsed = run_one(sumo, cfg_path, scenario, seed, results_dir)
                status = "tamam" if code == 0 else f"HATA (kod {code})"
                print(f"{status} ({elapsed} sn)")
                log.writerow([METHOD, scenario, seed, code, elapsed,
                              time.strftime("%Y-%m-%d %H:%M:%S")])
                log_file.flush()

    print("\nBitti. Ciktilar:", results_dir)


if __name__ == "__main__":
    main()
