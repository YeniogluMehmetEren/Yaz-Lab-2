import traci

# Eğer osm.sumocfg ayrı bir 'sumo' klasöründeyse "sumo/osm.sumocfg" yap
SUMO_CONFIG = "osm.sumocfg"

# 'sumo-gui' yerine 'sumo' yazarsan arayüz açılmadan çok hızlı çalışır
traci.start(["sumo-gui", "-c", SUMO_CONFIG, "--start"])

tls_ids = traci.trafficlight.getIDList()
print("Bulunan Trafik Işığı ID'leri:", tls_ids)

for step in range(200):
    traci.simulationStep()

    # Terminali boğmamak için her 10 saniyede bir yazdır
    if step % 10 == 0:
        print(f"\n--- Saniye: {step} ---")
        for tls_id in tls_ids:
            # Işığın kontrol ettiği şeritleri al (tekrarları temizle)
            lanes = list(set(traci.trafficlight.getControlledLanes(tls_id)))
            
            queue = sum(traci.lane.getLastStepHaltingNumber(lane) for lane in lanes)
            waiting_time = sum(traci.lane.getWaitingTime(lane) for lane in lanes)
            phase = traci.trafficlight.getPhase(tls_id)
            
            print(f"Kavşak {tls_id} | Faz: {phase} | Kuyruk: {queue} araç | Bekleme: {waiting_time:.1f} sn")

traci.close()