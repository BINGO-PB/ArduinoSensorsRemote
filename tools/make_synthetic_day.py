"""Gera um dia sintetico de leituras para validar o analisador.

Produz arquivos no mesmo formato do ``lna_case.ino`` (envelope aninhado) e um
registro das anomalias injetadas em ``injected.json``, permitindo comparar o
que foi plantado com o que o analisador detectou.

Uso:
    python tools/make_synthetic_day.py --outdir data_synth --date 2026-09-20
"""

from __future__ import annotations

import argparse
import json
import math
import random
from datetime import datetime, timedelta
from pathlib import Path

V_NOMINAL = 5.0
I_NOMINAL = 0.150        # A, igual para os tres canais
SHUNT_OHMS = 0.1
INTERVAL_S = 1.0


def _anomaly_plan(day: datetime) -> list[dict[str, object]]:
    """Anomalias plantadas, com horario conhecido (para conferencia)."""

    def at(hour: int, minute: int, second: int = 0) -> float:
        return (day + timedelta(hours=hour, minutes=minute, seconds=second)).timestamp()

    return [
        {
            "kind": "OVERCURRENT",
            "target": "CH2 Corrente",
            "start": at(14, 30),
            "end": at(14, 45),
            "note": "sobrecorrente sustentada no canal 2 durante observacao de RF",
        },
        {
            "kind": "VOLTAGE_SAG",
            "target": "CH3 Tensao",
            "start": at(17, 0),
            "end": at(17, 2),
            "note": "afundamento da alimentacao do canal 3",
        },
        {
            "kind": "UNDERCURRENT",
            "target": "CH1 Corrente",
            "start": at(19, 0),
            "end": at(19, 5),
            "note": "queda de consumo do canal 1 acompanhada de aquecimento lento",
        },
        {
            "kind": "MISSING",
            "target": "Temperatura do caso",
            "start": at(4, 12),
            "end": at(4, 12, 5),
            "note": "falha de leitura do DHT11",
        },
        {
            "kind": "GAP",
            "target": "Aquisicao",
            "start": at(21, 0),
            "end": at(21, 1, 30),
            "note": "lacuna de 90 s por queda do enlace",
        },
    ]


def generate(
    outdir: Path, day: datetime, seed: int = 42, interval_s: float = INTERVAL_S
) -> Path:
    random.seed(seed)
    plan = _anomaly_plan(day)

    day_dir = outdir / day.strftime("%Y-%m-%d")
    day_dir.mkdir(parents=True, exist_ok=True)
    target = day_dir / "stream.jsonl"

    total = int(24 * 3600 / interval_s)
    start = day.timestamp()
    written = 0

    with target.open("w", encoding="utf-8") as handle:
        for step in range(total):
            timestamp = start + step * interval_s
            moment = datetime.fromtimestamp(timestamp)

            # Lacuna plantada: simplesmente nao grava as amostras.
            if any(
                item["kind"] == "GAP" and float(item["start"]) <= timestamp < float(item["end"])
                for item in plan
            ):
                continue

            # Deriva termica lenta do dia (ambiente aquecendo e resfriando).
            hour_fraction = (moment.hour + moment.minute / 60.0) / 24.0
            temperature = 24.0 + 2.0 * math.sin(2 * math.pi * (hour_fraction - 0.25)) \
                + random.gauss(0.0, 0.05)
            humidity = 45.0 + 3.0 * math.sin(2 * math.pi * hour_fraction) \
                + random.gauss(0.0, 0.40)

            channels: dict[int, dict[str, float | None]] = {}
            for channel in (1, 2, 3):
                current = I_NOMINAL + random.gauss(0.0, 0.0008)
                voltage = V_NOMINAL + random.gauss(0.0, 0.002)

                for item in plan:
                    if not (float(item["start"]) <= timestamp < float(item["end"])):
                        continue
                    kind = item["kind"]
                    if kind == "OVERCURRENT" and channel == 2:
                        current = I_NOMINAL * 1.30 + random.gauss(0.0, 0.002)
                        temperature += 4.0
                    elif kind == "VOLTAGE_SAG" and channel == 3:
                        voltage = 4.20 + random.gauss(0.0, 0.004)
                    elif kind == "UNDERCURRENT" and channel == 1:
                        current = I_NOMINAL * 0.75 + random.gauss(0.0, 0.002)
                        temperature += 4.0

                # Quantizacao realista dos sensores:
                #   INA3221 -> 8 mV de LSB no barramento
                #   corrente -> 40 uV de LSB no shunt de 0,1 ohm = 0,4 mA
                current = round(round(current / 0.0004) * 0.0004, 6)
                voltage = round(round(voltage / 0.008) * 0.008, 4)

                channels[channel] = {
                    "bus_voltage_v": voltage,
                    "shunt_voltage_mv": round(current * SHUNT_OHMS * 1000.0, 3),
                    "current_a": current,
                }

            dht_null = any(
                item["kind"] == "MISSING"
                and float(item["start"]) <= timestamp < float(item["end"])
                for item in plan
            )

            record = {
                "sensor": "INA_CASE",
                "timestamp": round(timestamp, 3),
                "dht11": (
                    {"t_c": None, "rh": None}
                    if dht_null
                    # DHT11 tem resolucao de 1 C e 1 %.
                    else {"t_c": float(round(temperature)), "rh": float(round(humidity))}
                ),
                "ina3221": {
                    "i2c_address": "0x40",
                    "channel_1": channels[1],
                    "channel_2": channels[2],
                    "channel_3": channels[3],
                },
            }
            handle.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n")
            written += 1

    manifest = {
        "day": day.strftime("%Y-%m-%d"),
        "interval_s": interval_s,
        "samples": written,
        "anomalies": [
            {
                **item,
                "start_local": datetime.fromtimestamp(float(item["start"])).strftime("%d/%m/%Y %H:%M:%S"),
                "end_local": datetime.fromtimestamp(float(item["end"])).strftime("%d/%m/%Y %H:%M:%S"),
            }
            for item in plan
        ],
    }
    (day_dir / "injected.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return target


def main() -> int:
    parser = argparse.ArgumentParser(description="Gera um dia sintetico de leituras.")
    parser.add_argument("--outdir", default="data_synth", help="Diretorio de saida.")
    parser.add_argument("--date", default="2026-09-20", help="Data (AAAA-MM-DD).")
    parser.add_argument("--seed", type=int, default=42, help="Semente aleatoria.")
    parser.add_argument(
        "--interval-s", type=float, default=INTERVAL_S,
        help="Intervalo entre leituras em segundos (ex.: 300 para 5 minutos).",
    )
    args = parser.parse_args()

    day = datetime.strptime(args.date, "%Y-%m-%d")
    target = generate(Path(args.outdir), day, seed=args.seed,
                      interval_s=args.interval_s)
    size_mb = target.stat().st_size / 1024 / 1024
    print(f"Gerado: {target} ({size_mb:.1f} MB)")
    print(f"Manifesto: {target.parent / 'injected.json'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
