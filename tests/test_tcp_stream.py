from __future__ import annotations

import json
import logging
import random
import threading
import time
from datetime import datetime, timezone

from ArduinoSensorsStream.streaming.tcp_stream import TCPPublisher, TCPReceiver


def iso_utc() -> str:
    return datetime.now(timezone.utc).isoformat()


def simulate_dht11() -> dict:
    # DHT11 típico: temp ~ 15-40 C, umidade ~ 20-90 %
    temperature_c = round(random.uniform(18.0, 33.0), 1)
    humidity_pct = round(random.uniform(30.0, 85.0), 1)

    # Algumas leituras ruins podem ocorrer (opcional)
    # Ex.: raramente sai 0 ou 100%. Aqui mantemos sempre plausível.
    return {
        "sensor": "DHT11",
        "temperature_c": temperature_c,
        "humidity_pct": humidity_pct,
    }


def simulate_ina3222() -> dict:
    # INA3222: 3 canais. Simulamos bus voltage e corrente.
    channels = []
    for ch in (1, 2, 3):
        bus_v = round(random.uniform(4.7, 5.2), 3)       # V
        current_ma = round(random.uniform(10.0, 800.0), 1)  # mA
        channels.append(
            {
                "channel": ch,
                "bus_voltage_v": bus_v,
                "current_ma": current_ma,
                "power_mw": round(bus_v * current_ma, 1),  # mW (aprox, V*mA)
            }
        )

    return {
        "sensor": "INA3222",
        "channels": channels,
    }


def make_payload(seq: int) -> dict:
    return {
        "ts": iso_utc(),
        "seq": seq,
        "device": "raspberrypi",  # label livre para o teste
        "readings": [
            simulate_dht11(),
            simulate_ina3222(),
        ],
    }


def main() -> None:
    logging.basicConfig(
        level=logging.DEBUG,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    address = "tcp://127.0.0.1:5556"

    pub = TCPPublisher(address=address)

    def on_msg(msg: str) -> None:
        # Receiver entrega string; aqui validamos que chega JSON
        obj = json.loads(msg)
        print("RECEIVED JSON:", json.dumps(obj, ensure_ascii=False))

    recv = TCPReceiver(address=address, callback=on_msg)

    pub.start()
    recv.start()

    # Publica em loop (em thread só para ficar fácil parar com Ctrl+C)
    stop_event = threading.Event()

    def publish_loop() -> None:
        seq = 1
        while not stop_event.is_set():
            payload = make_payload(seq)
            pub.publish(json.dumps(payload, ensure_ascii=False))
            seq += 1
            time.sleep(1.0)

    t = threading.Thread(target=publish_loop, daemon=True)
    t.start()

    # Teste opcional: manda uma mensagem inválida para confirmar "drop + warning"
    time.sleep(0.5)
    pub.publish("ISTO NAO EH JSON")  # deve ser dropado (warning no log), não quebra nada

    print("Rodando. Pressione Ctrl+C para parar.")
    try:
        while True:
            time.sleep(0.2)
    except KeyboardInterrupt:
        print("\nParando...")

    stop_event.set()
    pub.stop()
    recv.stop()


if __name__ == "__main__":
    main()