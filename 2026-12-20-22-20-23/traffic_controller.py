import argparse
import csv
import json
import time
from datetime import datetime, timezone
import traci

# Kural tabanlı adaptif kontrol parametreleri (ML yok)
MIN_GREEN = 10            # Minimum yeşil süresi (sn)
MAX_GREEN = 35            # Maksimum yeşil süresi (sn)
HIGH_QUEUE_THRESH = 6     # Yoğun trafik eşiği (araç)
MED_QUEUE_THRESH = 3      # Orta trafik eşiği (araç)
CORRIDOR_THRESH = 5       # Komşu kavşak koridor baskı eşiği
CONSECUTIVE_WINDOWS = 3   # Hysteresis: yüksek yoğunluk için ardışık adım sayısı

JUNCTION_NAME_MAP = {
    "5648171774": "kavsak_1",
    "7850547805": "kavsak_2",
    "cluster_3972288918_523097698": "kavsak_3",
}


def map_phase_lanes(tls_id):
    """Her kavşak için Faz 0 ve Faz 2'de yeşil yanan şeritleri otomatik ayırır."""
    logic = traci.trafficlight.getAllProgramLogics(tls_id)[0]
    state_0 = logic.phases[0].state
    state_2 = logic.phases[2].state
    links = traci.trafficlight.getControlledLinks(tls_id)

    phase_lanes = {0: set(), 2: set()}
    for i, link_group in enumerate(links):
        if not link_group:
            continue
        in_lane = link_group[0][0]
        if state_0[i] in ("G", "g") and state_2[i] == "r":
            phase_lanes[0].add(in_lane)
        elif state_2[i] in ("G", "g") and state_0[i] == "r":
            phase_lanes[2].add(in_lane)

    for p, st in ((0, state_0), (2, state_2)):
        if not phase_lanes[p]:
            for i, link_group in enumerate(links):
                if link_group and st[i] in ("G", "g"):
                    phase_lanes[p].add(link_group[0][0])

    all_lanes = list(set(traci.trafficlight.getControlledLanes(tls_id)))
    return {0: list(phase_lanes[0]), 2: list(phase_lanes[2]), "all": all_lanes}


def collect_metrics(lanes):
    """Şeritlerden kuyruk, bekleme süresi, ortalama hız (m/s) ve doluluk (%) toplar."""
    queue = sum(traci.lane.getLastStepHaltingNumber(l) for l in lanes)
    waiting = sum(traci.lane.getWaitingTime(l) for l in lanes)

    total_veh = 0
    weighted_speed = 0.0
    occ_sum = 0.0
    for l in lanes:
        n = traci.lane.getLastStepVehicleNumber(l)
        occ_sum += traci.lane.getLastStepOccupancy(l)
        if n > 0:
            total_veh += n
            weighted_speed += traci.lane.getLastStepMeanSpeed(l) * n

    if total_veh > 0:
        avg_speed = weighted_speed / total_veh
    else:
        avg_speed = sum(traci.lane.getMaxSpeed(l) for l in lanes) / max(len(lanes), 1)

    avg_occupancy = occ_sum / max(len(lanes), 1)
    return queue, round(avg_speed, 2), round(waiting, 2), round(avg_occupancy, 2)


def run_simulation(args):
    sumo_bin = "sumo-gui" if args.gui else "sumo"
    cmd = [
        sumo_bin,
        "-c", args.config,
        "--scale", str(args.scale),
        "--seed", str(args.seed),
        "--no-step-log", "true",
        "--no-warnings", "true",
    ]
    if args.gui:
        cmd.append("--start")

    producer = None
    if args.kafka:
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=args.kafka_broker,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
        print(f"Kafka bağlantısı aktif -> {args.kafka_broker} / {args.kafka_topic}")

    traci.start(cmd)

    tls_ids = list(traci.trafficlight.getIDList())
    lane_map = {tid: map_phase_lanes(tid) for tid in tls_ids}
    last_phase = {tid: traci.trafficlight.getPhase(tid) for tid in tls_ids}
    phase_elapsed = {tid: 0 for tid in tls_ids}
    high_consec_count = {tid: 0 for tid in tls_ids}
    last_plan = {tid: "FIXED" if args.mode == "fixed" else "ADAPTIVE_LOW" for tid in tls_ids}

    # Seyahat süresi ve duruş takibi
    depart_times = {}
    travel_times = []
    veh_prev_stopped = {}
    total_stops = 0

    csv_name = f"results_{args.mode}_scale{args.scale}_seed{args.seed}.csv"
    csv_file = open(csv_name, "w", newline="", encoding="utf-8")
    writer = csv.writer(csv_file)
    writer.writerow([
        "step", "timestamp", "junction_id", "queue_length",
        "avg_speed", "waiting_time", "occupancy", "active_plan"
    ])

    total_queue_sum = 0
    total_wait_sum = 0.0
    total_speed_sum = 0.0
    total_occ_sum = 0.0
    sample_count = 0
    total_arrived = 0

    print(
        f"\nSimülasyon başlıyor | Mod: {args.mode.upper()} | "
        f"Yoğunluk: {args.scale}x | Seed: {args.seed} | Süre: {args.steps} sn"
    )

    try:
        for step in range(args.steps):
            traci.simulationStep()

            # Seyahat süresi hesabı
            for vid in traci.simulation.getDepartedIDList():
                depart_times[vid] = step
            for vid in traci.simulation.getArrivedIDList():
                total_arrived += 1
                if vid in depart_times:
                    travel_times.append(step - depart_times.pop(vid))
                veh_prev_stopped.pop(vid, None)

            # Duruş sayısı (hızı 0.1 m/s altına her yeni düşüşte +1)
            for vid in traci.vehicle.getIDList():
                stopped = traci.vehicle.getSpeed(vid) < 0.1
                if stopped and not veh_prev_stopped.get(vid, False):
                    total_stops += 1
                veh_prev_stopped[vid] = stopped

            junction_stats = {}
            for tid in tls_ids:
                junction_stats[tid] = collect_metrics(lane_map[tid]["all"])

            corridor_congested = any(
                stats[0] >= CORRIDOR_THRESH for stats in junction_stats.values()
            )

            now_iso = datetime.now(timezone.utc).isoformat()

            for tid in tls_ids:
                q_all, spd_all, wait_all, occ_all = junction_stats[tid]
                cur_phase = traci.trafficlight.getPhase(tid)

                if cur_phase != last_phase[tid]:
                    last_phase[tid] = cur_phase
                    phase_elapsed[tid] = 0
                else:
                    phase_elapsed[tid] += 1

                # Hysteresis / ardışık pencere sayacı
                if q_all >= HIGH_QUEUE_THRESH:
                    high_consec_count[tid] += 1
                else:
                    high_consec_count[tid] = 0

                active_plan = "FIXED"

                if args.mode == "adaptive" and cur_phase in (0, 2):
                    other_phase = 2 if cur_phase == 0 else 0
                    active_lanes = lane_map[tid][cur_phase]
                    waiting_lanes = lane_map[tid][other_phase]

                    active_q = sum(traci.lane.getLastStepHaltingNumber(l) for l in active_lanes)
                    active_veh = sum(traci.lane.getLastStepVehicleNumber(l) for l in active_lanes)
                    waiting_q = sum(traci.lane.getLastStepHaltingNumber(l) for l in waiting_lanes)

                    effective_max = MAX_GREEN + 15 if (corridor_congested and cur_phase == 0) else MAX_GREEN

                    if high_consec_count[tid] >= CONSECUTIVE_WINDOWS:
                        active_plan = "ADAPTIVE_CORRIDOR" if corridor_congested else "ADAPTIVE_HIGH"
                    elif q_all >= MED_QUEUE_THRESH:
                        active_plan = "ADAPTIVE_MEDIUM"
                    else:
                        active_plan = "ADAPTIVE_LOW"

                    last_plan[tid] = active_plan

                    should_switch = False
                    if phase_elapsed[tid] >= MIN_GREEN:
                        if phase_elapsed[tid] >= effective_max and waiting_q > 0:
                            should_switch = True
                        elif active_q == 0 and active_veh <= 1 and waiting_q >= 1:
                            should_switch = True
                        elif waiting_q >= HIGH_QUEUE_THRESH and waiting_q > active_q + 2:
                            should_switch = True

                    if should_switch:
                        traci.trafficlight.setPhase(tid, cur_phase + 1)
                        last_phase[tid] = cur_phase + 1
                        phase_elapsed[tid] = 0
                    else:
                        if traci.trafficlight.getNextSwitch(tid) - step <= 1:
                            traci.trafficlight.setPhaseDuration(tid, 5)

                elif args.mode == "adaptive":
                    active_plan = "ADAPTIVE_YELLOW"

                payload = {
                    "timestamp": now_iso,
                    "junction_id": JUNCTION_NAME_MAP.get(tid, tid),
                    "queue_length": int(q_all),
                    "avg_speed": round(spd_all * 3.6, 2),  # m/s -> km/h
                    "waiting_time": round(wait_all, 2),
                    "occupancy": occ_all,
                    "active_plan": active_plan,
                }

                writer.writerow([
                    step, payload["timestamp"], payload["junction_id"],
                    payload["queue_length"], payload["avg_speed"],
                    payload["waiting_time"], payload["occupancy"],
                    payload["active_plan"],
                ])

                if producer:
                    producer.send(args.kafka_topic, value=payload)

                total_queue_sum += q_all
                total_wait_sum += wait_all
                total_speed_sum += spd_all
                total_occ_sum += occ_all
                sample_count += 1

            if producer and args.delay > 0:
                producer.flush()
                time.sleep(args.delay)

            if step > 100 and traci.simulation.getMinExpectedNumber() <= 0:
                print(f"Tüm araçlar {step}. saniyede tamamlandı.")
                break

    finally:
        traci.close()
        csv_file.close()
        if producer:
            producer.flush()
            producer.close()

    avg_q = total_queue_sum / max(sample_count, 1)
    avg_w = total_wait_sum / max(sample_count, 1)
    avg_s = total_speed_sum / max(sample_count, 1)
    avg_o = total_occ_sum / max(sample_count, 1)
    avg_tt = sum(travel_times) / max(len(travel_times), 1)

    print(f"\n=== ÖZET ({args.mode.upper()} | {args.scale}x | Seed: {args.seed}) ===")
    print(f"Kayıt dosyası       : {csv_name}")
    print(f"Tamamlanan araç     : {total_arrived}")
    print(f"Ort. kuyruk uzunluğu: {avg_q:.2f} araç")
    print(f"Ort. bekleme süresi : {avg_w:.2f} sn")
    print(f"Ort. hız            : {avg_s:.2f} m/s ({avg_s * 3.6:.2f} km/h)")
    print(f"Ort. doluluk        : {avg_o:.2f} %")
    print(f"Ort. seyahat süresi : {avg_tt:.2f} sn")
    print(f"Toplam duruş sayısı : {total_stops}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="SUMO TraCI Sabit/Adaptif Trafik Kontrolü")
    parser.add_argument("--config", default="osm.sumocfg", help="SUMO config dosyası")
    parser.add_argument("--mode", choices=["fixed", "adaptive"], default="adaptive", help="Kontrol modu")
    parser.add_argument("--steps", type=int, default=1800, help="Simülasyon süresi (saniye)")
    parser.add_argument("--scale", type=float, default=1.0, help="Trafik yoğunluk çarpanı (örn. 1.0, 2.0)")
    parser.add_argument("--seed", type=int, default=42, help="Rastgele tohum (seed)")
    parser.add_argument("--gui", action="store_true", help="SUMO-GUI ile görsel çalıştır")
    parser.add_argument("--kafka", action="store_true", help="Kafka'ya canlı veri bas")
    parser.add_argument("--kafka-broker", default="localhost:9092", help="Kafka adresi")
    parser.add_argument("--kafka-topic", default="traffic.raw", help="Kafka topic adı")
    parser.add_argument("--delay", type=float, default=0.0, help="Canlı Kafka yayınında adım arası bekleme (sn)")
    run_simulation(parser.parse_args())