"""
Karar servisi
traffic-metrics topic'indeki pencere göstergelerini okur, her kavşak için
yoğunluk seviyesini (LOW / MEDIUM / HIGH) eşik kurallarıyla belirler ve
gerektiğinde signal-commands topic'ine plan değiştirme komutu gönderir.

Kurallar:
- Hysteresis: HIGH'a girmek için high_enter, çıkmak için high_exit eşiği
- Ardışık pencere: plan değişikliği için seviye art arda N pencere sürmeli
- Minimum kontrol aralığı: iki plan değişikliği arasında en az X sim. saniyesi
"""
import json
import os
import time
import uuid

from kafka import KafkaConsumer, KafkaProducer

# ---------------------------------------------------------------
# Ayarlar: ortam değişkenlerinden okunur
# ---------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_METRICS = os.getenv("TOPIC_METRICS", "traffic-metrics")
TOPIC_COMMANDS = os.getenv("TOPIC_COMMANDS", "signal-commands")
GROUP_ID = os.getenv("GROUP_ID", "decision-service")
CONFIG_PATH = os.getenv("DECISION_CONFIG", "decision/config.json")


def load_config(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def params_for(config, tls_id):
    """Varsayılan ayarları alır, o kavşağa özel ayar varsa üzerine yazar."""
    params = dict(config["default"])
    params.update(config.get("overrides", {}).get(tls_id, {}))
    return params


class TlsState:
    """Bir kavşağın karar servisi tarafından takip edilen durumu."""

    def __init__(self, program_id):
        self.program_id = program_id      # şu an uygulandığını bildiğimiz plan
        self.level = "LOW"                # son yoğunluk seviyesi
        self.high_streak = 0              # art arda kaç pencere HIGH
        self.low_streak = 0               # art arda kaç pencere LOW
        self.last_change_sim = None       # son plan değişikliğinin sim. zamanı


def classify(value, previous_level, p):
    """Hysteresis'li yoğunluk sınıflandırması."""
    if previous_level == "HIGH":
        if value >= p["high_exit"]:
            return "HIGH"
    elif value >= p["high_enter"]:
        return "HIGH"
    if value <= p["low_max"]:
        return "LOW"
    return "MEDIUM"


def decide(state, metrics, p):
    """Yeni pencereye göre seviyeyi günceller; plan değişmeliyse (yeni_plan, sebep) döner."""
    value = metrics.get(p["metric"]) or 0.0
    sim_now = metrics.get("sim_time_end") or 0.0

    # Yeni bir simülasyon başladıysa (sim. zamanı geri gittiyse) durumu sıfırla
    if state.last_change_sim is not None and sim_now < state.last_change_sim:
        state.__init__(metrics.get("program_id", state.program_id))

    state.level = classify(value, state.level, p)
    state.high_streak = state.high_streak + 1 if state.level == "HIGH" else 0
    state.low_streak = state.low_streak + 1 if state.level == "LOW" else 0

    # Minimum kontrol aralığı dolmadıysa karar verme
    if (state.last_change_sim is not None
            and sim_now - state.last_change_sim < p["min_control_interval_s"]):
        return None

    n = p["consecutive_windows"]
    if state.program_id != p["program_high"] and state.high_streak >= n:
        return p["program_high"], (
            f"{p['metric']}={value} >= {p['high_enter']} ({state.high_streak} ardisik pencere HIGH)")
    if state.program_id == p["program_high"] and state.low_streak >= n:
        return p["program_normal"], (
            f"{p['metric']}={value} <= {p['low_max']} ({state.low_streak} ardisik pencere LOW)")
    return None


def main():
    config = load_config(CONFIG_PATH)
    print(f"Karar servisi basladi. Ayar dosyasi: {CONFIG_PATH}")
    print("Varsayilan ayarlar:", config["default"])

    consumer = KafkaConsumer(
        TOPIC_METRICS,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=GROUP_ID,
        auto_offset_reset="latest",
    )
    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)

    states = {}
    try:
        for message in consumer:
            try:
                metrics = json.loads(message.value.decode("utf-8"))
                tls_id = metrics["tls_id"]
            except (ValueError, KeyError):
                continue  # bozuk mesajı atla

            p = params_for(config, tls_id)
            state = states.setdefault(tls_id, TlsState(metrics.get("program_id", "")))
            result = decide(state, metrics, p)

            print(f"[{tls_id}] sim={metrics.get('sim_time_end')} "
                  f"{p['metric']}={metrics.get(p['metric'])} seviye={state.level} "
                  f"plan={state.program_id}")

            if result is None:
                continue

            new_program, reason = result
            command = {
                "decision_id": str(uuid.uuid4()),
                "tls_id": tls_id,
                "previous_program_id": state.program_id,
                "program_id": new_program,
                "density_level": state.level,
                "reason": reason,
                "window_end_ms": metrics.get("window_end_ms"),
                "source_produced_at_ms": metrics.get("last_produced_at_ms"),
                "decided_at_ms": int(time.time() * 1000),
            }
            producer.send(TOPIC_COMMANDS,
                          key=tls_id.encode("utf-8"),
                          value=json.dumps(command).encode("utf-8"))
            producer.flush()

            print(f"  >>> KARAR: {tls_id} {state.program_id} -> {new_program} | {reason}")
            state.program_id = new_program
            state.last_change_sim = metrics.get("sim_time_end") or 0.0
            state.high_streak = 0
            state.low_streak = 0
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()