# Datasheet-LNA

Documentação de referência dos amplificadores de baixo ruído (LNA) instalados no
caso monitorado pelo sensor `lna_case`.

## Conteúdo

| Arquivo | Descrição |
|---|---|
| `WBA0913AS.pdf` | Datasheet do **WanTcom WBA0913AS** — 0.9–1.3 GHz Super Low Noise Amplifier, REV B, abril/2022 |

## Especificações extraídas (WBA0913AS)

Valores da tabela *Specifications* e das *Absolute Maximum Ratings*, a 25 °C.

| # | Item | Símbolo | Condição | Min | Nom | Max | Unidade |
|---|---|---|---|---|---|---|---|
| 1 | Ganho | S21 | 0.9–1.3 GHz | 36 | **38** | 40 | dB |
| 2 | Variação de ganho | ΔG | 0.9–1.3 GHz | | ±0.50 | ±0.8 | dB |
| 3 | Figura de ruído | NF | 0.9–1.3 GHz | | 0.35 | 0.45 | dB |
| 4 | VSWR entrada e saída | SWR1 | 0.9–1.3 GHz | | 1.25:1 | 1.5:1 | razão |
| 5 | VSWR de saída | SWR2 | 0.9–1.3 GHz | | 1.25:1 | 1.5:1 | razão |
| 6 | Isolamento reverso | S12 | 0.9–1.3 GHz | | 30 | | dB |
| 7 | P1dB de saída | P1dB | 0.9–1.3 GHz | 13 | 16 | | dBm |
| 8 | OIP3 | OIP3 | 1 MHz de separação, 0 dBm por tom | 26 | 30 | | dBm |
| 9 | Consumo de corrente | Idd | Vdd | | **90** | | mA |
| 10 | Tensão de alimentação | Vdd | WBA0913AS | **+4.7** | **+5.0** | **+5.3** | V |
| 11 | Resistência térmica | Rth | junção → carcaça, estágio final | | | 220 | °C/W |
| 12 | Temperatura de operação | To | | −40 | | +85 | °C |
| 13 | Potência máxima de entrada CW | PIN | DC–6 GHz | | | 13 | dBm |

### Máximos absolutos

| Parâmetro | Valor |
|---|---|
| Tensão de alimentação DC | 6 V |
| Corrente de dreno | 100 mA |
| Dissipação total | 0.6 W |
| Potência de entrada CW | 13 dBm |
| Temperatura de junção | 150 °C |
| Temperatura de armazenamento | −55 a 125 °C |

### Grandezas derivadas

- **Limite de compressão na entrada:** `P1dB(saída) − ganho = 16 − 38 = −22 dBm`.
  Acima disso o amplificador comprime. No pior caso de ganho (40 dB), o limite cai
  para −24 dBm.
- **Banda BINGO (980–1260 MHz)** está inteiramente contida na banda especificada
  de 0.9–1.3 GHz.

## Notas de uso

- O consumo nominal de **90 mA** e a faixa de **4.7–5.3 V** são os dois critérios
  externos usados pelo notebook `pos_processamento_LNA.ipynb` para avaliar o ponto
  de polarização dos LNAs a partir das leituras do INA3221.
- These are the *only* parameters the sensing chain can compare against: the system
  measures temperature, supply voltage and supply current — **not** RF gain,
  noise figure or output power.
- Para acrescentar outros modelos, salve o PDF nesta pasta e registre as
  especificações também em `tools/lna_limits.toml`, que é o arquivo consultado
  pelo analisador `tools/analyze_day.py`.
