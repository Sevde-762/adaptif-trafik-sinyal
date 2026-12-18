"""
sumo-bridge (2.3 sürüm)
- SUMO'yu TraCI ile çalıştırır, her adımda sinyalize kavşakların durumunu
  okuyup traffic-raw topic'ine JSON olarak gönderir.
- signal-commands topic'ini dinler; gelen plan değiştirme komutlarını
  traci.trafficlight.setProgram ile uygular ve sonucu signal-applied
  topic'ine yazar (uçtan uca gecikme ölçümü için).
- Simülasyon, SPEED_FACTOR ile belirlenen hızda koşar.
- INITIAL_PROGRAM: tüm kavşaklar simülasyona bu planla başlar (ör. fixed).
- RUN_ID + OUTPUT_DIR: SUMO çıktı dosyalarının önüne eklenir (--output-prefix).
  OUTPUT_DIR, senaryo (sumocfg) dosyasının bulunduğu klasöre göre çözülür.
- MEASURE_EDGES_FILE: kavşak başına ek ölçüm yolları (kısa yol parçaları için).
- START_DELAY_S: başlamadan önce bekleme (Spark'ın hazır olması için).
"""
import json
import os
import time
import uuid

import traci
from kafka import KafkaConsumer, KafkaProducer, TopicPartition

# ---------------------------------------------------------------
# Ayarlar: ortam değişkenlerinden okunur, yoksa varsayılan kullanılır
# ---------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_RAW = os.getenv("TOPIC_RAW", "traffic-raw")
TOPIC_COMMANDS = os.getenv("TOPIC_COMMANDS", "signal-commands")
TOPIC_APPLIED = os.getenv("TOPIC_APPLIED", "signal-applied")
SUMO_BINARY = os.getenv("SUMO_BINARY", "sumo-gui")        # ekransız çalıştırmak için: sumo
SUMO_CONFIG = os.getenv("SUMO_CONFIG", "sumo/scenarios/normal.sumocfg")
SEED = int(os.getenv("SEED", "1"))
PUBLISH_EVERY_STEPS = int(os.getenv("PUBLISH_EVERY_STEPS", "1"))
MAX_STEPS = int(os.getenv("MAX_STEPS", "4200"))
SPEED_FACTOR = float(os.getenv("SPEED_FACTOR", "1"))      # 1 = gerçek zaman, 5 = 5 kat hızlı, 0 = sınırsız
INITIAL_PROGRAM = os.getenv("INITIAL_PROGRAM", "")        # ör. fixed; boşsa dokunulmaz
RUN_ID = os.getenv("RUN_ID", "")                          # ör. adaptive_s1_seed2
OUTPUT_DIR = os.getenv("OUTPUT_DIR", "../../results/")    # sumocfg klasörüne göre
MEASURE_EDGES_FILE = os.getenv("MEASURE_EDGES_FILE", "bridge/measure_edges.json")
START_DELAY_S = float(os.getenv("START_DELAY_S", "0"))    # başlamadan önce bekleme
CREATE_TEST_PROGRAMS = os.getenv("CREATE_TEST_PROGRAMS", "0") == "1"
TEST_PROGRAM_IDS = os.getenv("TEST_PROGRAM_IDS", "fixed,high_main").split(",")


def now_ms():
    return int(time.time() * 1000)


def send_json(producer, topic, key, payload):
    producer.send(topic,
                  key=key.encode("utf-8"),
                  value=json.dumps(payload).encode("utf-8"))


def create_command_consumer():
    """signal-commands topic'ine grup kullanmadan doğrudan bağlanır.
    Sadece bağlandıktan SONRA gelen komutları okur."""
    consumer = KafkaConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        enable_auto_commit=False,
    )
    partitions = consumer.partitions_for_topic(TOPIC_COMMANDS) or {0}
    topic_partitions = [TopicPartition(TOPIC_COMMANDS, p) for p in partitions]
    consumer.assign(topic_partitions)
    consumer.seek_to_end(*topic_partitions)
    for tp in topic_partitions:
        consumer.position(tp)   # "sondan başla" konumunu hemen sabitle
    return consumer


def build_output_prefix():
    """RUN_ID varsa SUMO'ya verilecek çıktı ön ekini hazırlar ve klasörü oluşturur."""
    if not RUN_ID:
        return None
    prefix = f"{OUTPUT_DIR}{RUN_ID}_"
    # SUMO göreli yolu sumocfg'nin klasörüne göre çözer; klasörü biz de aynı şekilde buluruz
    config_dir = os.path.dirname(os.path.abspath(SUMO_CONFIG))
    output_folder = os.path.normpath(os.path.join(config_dir, OUTPUT_DIR))
    os.makedirs(output_folder, exist_ok=True)
    print(f"Cikti klasoru: {output_folder}")
    return prefix


def load_measure_edges(path):
    """Kavşak başına ek ölçüm yollarını okur. Dosya yoksa boş döner."""
    if not os.path.exists(path):
        print(f"Ek olcum yolu dosyasi yok ({path}), sadece kavsak seritleri kullanilacak.")
        return {}
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    return {k: v for k, v in data.items() if not k.startswith("_")}


def build_measured_lanes(tls_ids, extra_edges):
    """Her kavşak için ölçülecek şeritler = kavşağın kendi şeritleri + ek yolların şeritleri."""
    measured = {}
    for tls_id in tls_ids:
        lanes = set(traci.trafficlight.getControlledLanes(tls_id))
        for edge_id in extra_edges.get(tls_id, []):
            try:
                lane_count = traci.edge.getLaneNumber(edge_id)
            except traci.TraCIException:
                print(f"UYARI: {edge_id} adli yol bulunamadi, atlaniyor.")
                continue
            lanes.update(f"{edge_id}_{i}" for i in range(lane_count))
        measured[tls_id] = sorted(lanes)
        print(f"{tls_id}: {len(measured[tls_id])} serit olculecek")
    return measured


def collect_tls_metrics(tls_id, lanes):
    """Bir kavşağın ölçüm şeritlerinden göstergeleri toplar."""
    vehicle_count = 0
    queue_length = 0
    total_waiting = 0.0
    speed_sum = 0.0
    occupancy_sum = 0.0

    for lane in lanes:
        n = traci.lane.getLastStepVehicleNumber(lane)
        vehicle_count += n
        queue_length += traci.lane.getLastStepHaltingNumber(lane)
        total_waiting += traci.lane.getWaitingTime(lane)
        speed_sum += traci.lane.getLastStepMeanSpeed(lane) * n
        occupancy_sum += traci.lane.getLastStepOccupancy(lane)

    return {
        "msg_id": str(uuid.uuid4()),
        "produced_at_ms": now_ms(),
        "sim_time": traci.simulation.getTime(),
        "tls_id": tls_id,
        "program_id": traci.trafficlight.getProgram(tls_id),
        "phase": traci.trafficlight.getPhase(tls_id),
        "vehicle_count": vehicle_count,
        "queue_length": queue_length,
        "total_waiting_time": round(total_waiting, 2),
        "avg_speed": round(speed_sum / vehicle_count, 2) if vehicle_count else None,
        "occupancy": round(occupancy_sum / len(lanes), 2) if lanes else 0.0,
    }


def available_programs(tls_id):
    return {logic.programID for logic in traci.trafficlight.getAllProgramLogics(tls_id)}


def create_test_programs(tls_ids):
    """TEST AMAÇLI: mevcut planın kopyasını verilen adlarla ekler (gerçek planlar yoksa)."""
    for tls_id in tls_ids:
        current_id = traci.trafficlight.getProgram(tls_id)
        logics = traci.trafficlight.getAllProgramLogics(tls_id)
        base = next(l for l in logics if l.programID == current_id)
        existing = {l.programID for l in logics}

        for program_id in TEST_PROGRAM_IDS:
            if program_id in existing:
                continue
            phases = [traci.trafficlight.Phase(p.duration, p.state, p.minDur, p.maxDur)
                      for p in base.phases]
            new_logic = traci.trafficlight.Logic(program_id, base.type, 0, phases)
            traci.trafficlight.setProgramLogic(tls_id, new_logic)

        traci.trafficlight.setProgram(tls_id, current_id)
        print(f"[TEST] {tls_id}: planlar = {sorted(available_programs(tls_id))}")


def set_initial_program(tls_ids, program_id):
    """Tüm kavşakları başlangıç planına geçirir."""
    for tls_id in tls_ids:
        if program_id in available_programs(tls_id):
            traci.trafficlight.setProgram(tls_id, program_id)
            print(f"{tls_id}: baslangic plani = {program_id}")
        else:
            print(f"UYARI: {tls_id} kavsaginda '{program_id}' plani yok! "
                  f"Mevcut planlar: {sorted(available_programs(tls_id))}")


def apply_command(command, tls_ids):
    """Bir plan değiştirme komutunu uygular, sonucu döner."""
    tls_id = command.get("tls_id")
    program_id = command.get("program_id")

    if tls_id not in tls_ids:
        status = "unknown_tls"
    elif program_id not in available_programs(tls_id):
        status = "unknown_program"
    else:
        traci.trafficlight.setProgram(tls_id, program_id)
        status = "applied"

    return {
        "decision_id": command.get("decision_id"),
        "tls_id": tls_id,
        "program_id": program_id,
        "status": status,
        "sim_time": traci.simulation.getTime(),
        "source_produced_at_ms": command.get("source_produced_at_ms"),
        "decided_at_ms": command.get("decided_at_ms"),
        "applied_at_ms": now_ms(),
    }


def main():
    if START_DELAY_S > 0:
        print(f"Diger servislerin hazir olmasi icin {START_DELAY_S:.0f} sn bekleniyor...")
        time.sleep(START_DELAY_S)

    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    consumer = create_command_consumer()

    sumo_cmd = [SUMO_BINARY, "-c", SUMO_CONFIG,
                "--seed", str(SEED), "--start", "--quit-on-end"]
    output_prefix = build_output_prefix()
    if output_prefix:
        sumo_cmd += ["--output-prefix", output_prefix]
    print("SUMO komutu:", " ".join(sumo_cmd))
    traci.start(sumo_cmd)

    tls_ids = traci.trafficlight.getIDList()
    step_length = traci.simulation.getDeltaT()
    print("Sinyalize kavşaklar:", tls_ids)
    print(f"Adım süresi: {step_length} sn, hız: {SPEED_FACTOR}x, en fazla {MAX_STEPS} adım")

    if CREATE_TEST_PROGRAMS:
        create_test_programs(tls_ids)
    if INITIAL_PROGRAM:
        set_initial_program(tls_ids, INITIAL_PROGRAM)

    measured_lanes = build_measured_lanes(tls_ids, load_measure_edges(MEASURE_EDGES_FILE))

    step = 0
    sent = 0
    applied = 0
    start_wall = time.time()
    try:
        while step < MAX_STEPS and traci.simulation.getMinExpectedNumber() > 0:
            traci.simulationStep()
            step += 1

            # 1) Ham veriyi gönder
            if step % PUBLISH_EVERY_STEPS == 0:
                for tls_id in tls_ids:
                    send_json(producer, TOPIC_RAW, tls_id,
                              collect_tls_metrics(tls_id, measured_lanes[tls_id]))
                    sent += 1

            # 2) Gelen komutları beklemeden kontrol et ve uygula
            records = consumer.poll(timeout_ms=0)
            for batch in records.values():
                for record in batch:
                    try:
                        command = json.loads(record.value.decode("utf-8"))
                    except ValueError:
                        continue
                    result = apply_command(command, tls_ids)
                    send_json(producer, TOPIC_APPLIED, str(result["tls_id"]), result)
                    applied += 1
                    print(f"  <<< KOMUT: {result['tls_id']} -> {result['program_id']} "
                          f"[{result['status']}] sim={result['sim_time']}")

            if step % 100 == 0:
                print(f"Adım {step}: {sent} mesaj gönderildi, {applied} komut işlendi")

            # 3) Hız ayarı
            if SPEED_FACTOR > 0:
                target_elapsed = step * step_length / SPEED_FACTOR
                actual_elapsed = time.time() - start_wall
                if target_elapsed > actual_elapsed:
                    time.sleep(target_elapsed - actual_elapsed)
    finally:
        producer.flush()
        producer.close()
        consumer.close()
        traci.close()
        print(f"Simülasyon bitti. {sent} mesaj gönderildi, {applied} komut işlendi.")


if __name__ == "__main__":
    main()