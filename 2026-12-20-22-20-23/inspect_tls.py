import traci

traci.start(["sumo", "-c", "osm.sumocfg"])

for tls_id in traci.trafficlight.getIDList():
    print(f"\n=== Kavşak ID: {tls_id} ===")
    lanes = list(set(traci.trafficlight.getControlledLanes(tls_id)))
    print(f"Şerit sayısı: {len(lanes)} -> {lanes}")

    logics = traci.trafficlight.getAllProgramLogics(tls_id)
    for idx, phase in enumerate(logics[0].phases):
        print(f"  Faz {idx}: süre={phase.duration}sn | durum='{phase.state}'")

traci.close()