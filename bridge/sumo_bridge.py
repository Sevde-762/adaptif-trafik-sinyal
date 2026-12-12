"""
sumo-bridge (1.1 sürüm)
SUMO'yu TraCI ile çalıştırır, her adımda sinyalize kavşakların
durumunu okur ve Kafka'daki ham veri topic'ine JSON olarak gönderir.
Simülasyon, SPEED_FACTOR ile belirlenen hızda (gerçek zamana göre) koşar.
"""
import json
import os
import time
import uuid

import traci
from kafka import KafkaProducer

# ---------------------------------------------------------------
# Ayarlar: ortam değişkenlerinden okunur, yoksa varsayılan kullanılır
# ---------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_RAW = os.getenv("TOPIC_RAW", "traffic-raw")
SUMO_BINARY = os.getenv("SUMO_BINARY", "sumo-gui")        # ekransız çalıştırmak için: sumo
SUMO_CONFIG = os.getenv("SUMO_CONFIG", "sumo/osm.sumocfg")
SEED = int(os.getenv("SEED", "42"))
PUBLISH_EVERY_STEPS = int(os.getenv("PUBLISH_EVERY_STEPS", "1"))
MAX_STEPS = int(os.getenv("MAX_STEPS", "3600"))
SPEED_FACTOR = float(os.getenv("SPEED_FACTOR", "1"))      # 1 = gerçek zaman, 5 = 5 kat hızlı, 0 = sınırsız


def collect_tls_metrics(tls_id):
    """Bir kavşağın kontrol ettiği şeritlerden göstergeleri toplar."""
    lanes = sorted(set(traci.trafficlight.getControlledLanes(tls_id)))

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
        "produced_at_ms": int(time.time() * 1000),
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


def main():
    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)

    traci.start([SUMO_BINARY, "-c", SUMO_CONFIG,
                 "--seed", str(SEED), "--start", "--quit-on-end"])

    tls_ids = traci.trafficlight.getIDList()
    step_length = traci.simulation.getDeltaT()   # bir adımın simülasyon süresi (saniye)
    print("Sinyalize kavşaklar:", tls_ids)
    print(f"Adım süresi: {step_length} sn, hız: {SPEED_FACTOR}x")

    step = 0
    sent = 0
    start_wall = time.time()
    try:
        while step < MAX_STEPS and traci.simulation.getMinExpectedNumber() > 0:
            traci.simulationStep()
            step += 1

            if step % PUBLISH_EVERY_STEPS == 0:
                for tls_id in tls_ids:
                    message = collect_tls_metrics(tls_id)
                    producer.send(
                        TOPIC_RAW,
                        key=tls_id.encode("utf-8"),
                        value=json.dumps(message).encode("utf-8"),
                    )
                    sent += 1

            if step % 100 == 0:
                print(f"Adım {step}: toplam {sent} mesaj gönderildi")

            # Hız ayarı: istenen hızdan öndeysek, aradaki fark kadar bekle
            if SPEED_FACTOR > 0:
                target_elapsed = step * step_length / SPEED_FACTOR
                actual_elapsed = time.time() - start_wall
                if target_elapsed > actual_elapsed:
                    time.sleep(target_elapsed - actual_elapsed)
    finally:
        producer.flush()
        producer.close()
        traci.close()
        print(f"Simülasyon bitti. Toplam {sent} mesaj gönderildi.")


if __name__ == "__main__":
    main()