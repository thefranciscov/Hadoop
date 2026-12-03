import json
import time
import requests
from confluent_kafka import Producer

API_URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
TOPICO = "bicing_abastecimiento_thefranciscov"
BOOTSTRAP_SERVERS = "172.27.1.16:9092"
INTERVALO_SEGUNDOS = 20


def crear_productor():
    return Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "acks": "all"
    })


def consultar_y_publicar(producer, ciclo):
    respuesta = requests.get(API_URL, timeout=15)
    respuesta.raise_for_status()
    estaciones = respuesta.json().get("data", {}).get("stations", [])

    muestras_por_particion = {}
    enviados = 0

    def entrega_callback(err, msg):
        nonlocal enviados
        if err is not None:
            print(f"Error al publicar: {err}", flush=True)
        else:
            enviados += 1
            part = msg.partition()
            if part not in muestras_por_particion:
                st_id = msg.key().decode("utf-8") if msg.key() else ""
                muestras_por_particion[part] = (st_id, msg.offset())

    for est in estaciones:
        station_id = str(est.get("station_id"))
        mensaje = {
            "station_id": station_id,
            "num_bikes_available": int(est.get("num_bikes_available", 0)),
            "num_docks_available": int(est.get("num_docks_available", 0)),
            "last_reported": int(est.get("last_reported", 0))
        }
        producer.produce(
            TOPICO,
            key=station_id.encode("utf-8"),
            value=json.dumps(mensaje).encode("utf-8"),
            callback=entrega_callback
        )
        producer.poll(0)

    producer.flush(15)

    print(f"\n[Ciclo {ciclo}] Publicadas {enviados} estaciones en '{TOPICO}':", flush=True)
    for part in sorted(muestras_por_particion.keys()):
        st_id, off = muestras_por_particion[part]
        print(f"  -> Partición {part} | Offset {off} | station_id={st_id}", flush=True)


if __name__ == "__main__":
    producer = crear_productor()
    ciclo = 1
    try:
        while True:
            consultar_y_publicar(producer, ciclo)
            ciclo += 1
            time.sleep(INTERVALO_SEGUNDOS)
    except KeyboardInterrupt:
        print("\nProductor detenido por el usuario.")
    finally:
        producer.flush(10)
