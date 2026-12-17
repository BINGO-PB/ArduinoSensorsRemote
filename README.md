# ArduinoSensorsRemote

[![CI](https://github.com/BINGO-PB/ArduinoSensorsRemote/actions/workflows/ci.yml/badge.svg)](https://github.com/BINGO-PB/ArduinoSensorsRemote/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Python 3.9+](https://img.shields.io/badge/python-3.9+-blue.svg)](https://www.python.org/)
Utilitário de controle para capturar stream de dados de sensores conectados em um arduino conectado a um controlador remoto.

## Guia de alimentação do LNA

O notebook `guia_alimentacao_lna_lt3045.ipynb` orienta a análise e validação
em bancada de uma cadeia LM2596, filtro LC e módulo LT3045. Ele inclui cálculos
estimados, sequência de medições e critérios específicos do WBA0913AS.

**Atenção:** confirme os limites no datasheet do LNA e o esquema/pinout dos
módulos usados. O guia corrige a sugestão de 4–5 V: o WBA0913AS especifica
4,7–5,3 V, com 5,0 V nominal. Também não use 400 kΩ no SET do LT3045 como
se fosse um ajuste de 4–5 V; verifique a placa e o datasheet antes de qualquer
alteração.

## Pós-processamento das campanhas

Os dois notebooks leem `data/<dia>/stream.jsonl`, gravam tabelas e figuras em
`out/pos_processamento_<rótulo>/` e devem ser executados a partir da raiz do
projeto:

| Notebook | Campanha | O que muda |
|---|---|---|
| `pos_processamento_LNA_1medicao.ipynb` | 13–14/10/2026 | alimentação pelo Raspberry, caso sem ventilação forçada |
| `pos_processamento_LNA_2medicao.ipynb` | 17–18/10/2026 | fonte externa de 9 V no jack e duas ventoinhas de 12 V; carrega as duas campanhas e compara por hora do dia |

O notebook da 2ª campanha também corrige três leituras de temperatura corrompidas
da 1ª campanha (valor com o separador decimal perdido, que inflava a média da
janela de 43 °C para 58 °C) e separa esse artefato do comportamento térmico real.

```
jupyter nbconvert --to notebook --execute --inplace pos_processamento_LNA_2medicao.ipynb
```

Cada leitura transmitida pelo Raspberry inclui também o objeto `health`.
`health.raspberry` reporta as flags de alimentação/subtensão do `vcgencmd`,
recursos do Pi, estado das interfaces, listener/conexões TCP, porta USB-serial
e gravação local (incluindo destino, espaço livre e erros). `health.arduino`
reporta autotestes básicos do DHT11/INA3221, uptime e sequência de amostras,
além do estado serial visto pelo Pi. As métricas podem ser `unavailable` quando
o sistema não oferece a interface correspondente.

Exemplo simplificado:

```json
"health": {
  "raspberry": {
    "status": "ok",
    "power": {"status": "ok", "raw": "0x0000"},
    "usb_serial": {"status": "ok", "port_open": true},
    "tcp_publisher": {"status": "ok", "connected_clients": 1},
    "recording": {"status": "ok", "destination_kind": "pendrive"}
  },
  "arduino": {
    "status": "ok",
    "board_power": {
      "status": "ok",
      "rail_5v_mv": 5000,
      "method": "internal_bandgap_estimate"
    },
    "sample_sequence": 12,
    "dht11": "ok",
    "ina3221": "ok",
    "serial": {"status": "ok", "invalid_lines": 0, "timeouts": 0}
  }
}
```

Esses diagnósticos não são certificação física completa: a alimentação do
Arduino é estimada pelo bandgap interno do ATmega328P (referência nominal, sem
calibração de precisão); isso pode sinalizar desvios importantes, mas não
certifica a entrada USB ou a fonte. A porta USB-serial aberta e mensagens
válidas indicam comunicação, não integridade de todos os pinos ou componentes.
A rede reporta a interface e clientes conectados ao publicador, mas
não confirma que o computador tenha persistido cada registro. Falhas seriais
aparecem nos contadores da próxima leitura válida; se não houver nova leitura,
aparecem como lacuna no fluxo.

## Prometheus e persistência no PostgreSQL

O comando `arduino-sensors-stream listen` expõe as métricas em
`http://localhost:9090/metrics` e grava as leituras no PostgreSQL configurado em
`settings.toml`. As tabelas são criadas automaticamente. A senha não deve ser
colocada no TOML: antes de iniciar a aplicação, defina `SENSOR_DB_PASSWORD` no
ambiente do processo. Em um terminal Bash interativo, é possível solicitá-la sem
exibi-la nem gravá-la no histórico:

```sh
read -s -p "Senha PostgreSQL: " SENSOR_DB_PASSWORD; echo
export SENSOR_DB_PASSWORD
arduino-sensors-stream listen
unset SENSOR_DB_PASSWORD
```

O PostgreSQL existente precisa estar acessível a partir da máquina da aplicação;
os valores padrão de banco e usuário em `settings.toml` correspondem ao
container PostgreSQL atualmente usado neste ambiente. Altere-os se a conexão
for diferente.

### Médias por janela no banco

Por padrão o banco guarda **médias de janelas alinhadas** em vez de cada
leitura. A configuração fica em `[database]`:

| Chave | Padrão | Significado |
|---|---|---|
| `aggregate_window_s` | `600` | Tamanho da janela em segundos (600 = 10 min); `0` desabilita |
| `aggregate_min_samples` | `1` | Mínimo de amostras para gravar uma janela parcial |
| `store_raw` | `false` | Grava também cada leitura (1/s) em `sensor_readings` |

Com `aggregate_window_s = 600`, as janelas começam em :00, :10, :20... do
relógio (UTC). Cada linha de `sensor_aggregates` traz `window_s`, `window_start`,
`window_end`, `samples` (leituras recebidas) e um `payload` JSONB com a mesma
forma da leitura crua; cada grandeza vira
`{"avg", "min", "max", "n", "sum"}`. A chave primária é
`(window_s, window_start)`, então mudar o tamanho da janela não mistura séries
de tamanhos diferentes:

```json
{
  "dht11": {"t_c": {"avg": 45.31, "min": 45.2, "max": 45.4, "n": 600, "sum": 27186.0},
             "rh":  {"avg": 21.0,  "min": 21.0, "max": 22.0, "n": 300, "sum": 6300.0}},
  "ina3221": {"channel_1": {"bus_voltage_v": {"avg": 4.8, "min": 4.79, "max": 4.81, "n": 600, "sum": 2880.0},
                             "current_a":     {"avg": 0.1648, "min": 0.164, "max": 0.166, "n": 600, "sum": 98.88}}}
}
```

`sum` e `n` existem para fundir janelas parciais: se o processo reiniciar no
meio de uma janela, a segunda parcial é somada à primeira (`avg` recalculada,
`min`/`max` combinados) em vez de sobrescrever o que já estava gravado. No
encerramento o processo grava a parcial corrente (desde que tenha
`aggregate_min_samples`).

Consulta rápida:

```sql
SELECT window_start, samples,
       round((payload->'dht11'->'t_c'->>'avg')::numeric, 2) AS temp_med,
       round((payload->'dht11'->'t_c'->>'min')::numeric, 2) AS temp_min,
       round((payload->'dht11'->'t_c'->>'max')::numeric, 2) AS temp_max
FROM sensor_aggregates
ORDER BY window_start DESC
LIMIT 20;
```

As leituras cruas já gravadas em `sensor_readings` continuam lá; com
`store_raw = true` a aplicação volta a gravá-las.

### Topologia atual (bingo-02 → bingo-01)

| Componente | Máquina | Endereço |
|---|---|---|
| `arduino-sensors-stream listen` e `tools/log_stream.py` | bingo-02 | — |
| PostgreSQL (projeto `tymb`) | bingo-01 | `192.168.10.100:5432` |
| Prometheus | bingo-01 | <http://127.0.0.1:9091> |
| Publicador do payload | Raspberry Pi | `192.168.10.7:5556` |

Por isso `[database].host` aponta para `192.168.10.100` (e não `127.0.0.1`) e o
target em `monitoring/prometheus.yml` é `192.168.10.1:9090` (o bingo-02, onde a
aplicação escuta). No bingo-02 o código fica em
`/share/arduino-sensors-stream/ArduinoSensorsRemote`, o ambiente em
`/opt/miniforge3/envs/arduino-sensors-stream` e os dados NDJSON, por padrão, em
`/share/arduino-sensors-stream/data`.

Na seção `[streaming]`, `address` é o endereço de bind do publicador no
Raspberry (`0.0.0.0:5556`), enquanto `receiver_address` é o endereço roteável
que o listener no host usa para conectar ao Pi. Ajuste `receiver_address` se o
IP do Raspberry mudar.

Inicie o Prometheus em container a partir desta pasta:

```sh
docker compose -f docker-compose.monitoring.yml up -d
```

O Prometheus coleta as métricas a cada 5 segundos e mantém seus dados em um
volume Docker separado. A interface para consultar as séries fica em
<http://localhost:9091>; em **Status > Target health**, o target
`arduino-sensors` deve aparecer como `UP` quando a aplicação estiver ouvindo.
As leituras completas permanecem no PostgreSQL; o Prometheus guarda as amostras
das métricas que coleta, não substitui esse registro bruto.

## Execução contínua (systemd)

O listener (bingo-02) e o publicador (Raspberry) rodam como serviços de
**usuário** do systemd, com `Restart=always` e *linger* habilitado — assim
sobem no boot e se recuperam sozinhos de queda do processo:

| Host | Unidade | Log |
|---|---|---|
| bingo-02 | `arduino-sensors-listener` | `journalctl --user -u arduino-sensors-listener -f` |
| Raspberry | `arduino-sensors-publisher` | `journalctl --user -u arduino-sensors-publisher -f` |

```sh
systemctl --user status arduino-sensors-listener
systemctl --user restart arduino-sensors-listener
ssh uirapuru@192.168.10.7 systemctl --user restart arduino-sensors-publisher
```

Sob o systemd, o journal é a fonte principal das mensagens (com rotação); o
`./run_listen.sh` continua válido para subir o listener à mão, mas não deve ser
usado com a unidade ativa — as duas instâncias disputariam a porta 9090.

Com `[campaign].duration_hours = 0` a campanha não tem limite de duração. Se o
processo morrer, o systemd o reinicia em 5 s. Os utilitários `deploy_prod.py` e
`deploy-raspberry` detectam as unidades e usam `systemctl --user` para parar e
reiniciar, em vez de matar o PID (o que faria o systemd subir uma segunda
instância).

As unidades ficam versionadas em `deploy/systemd/`. Para reinstalar em uma
máquina limpa (usuário comum, sem root além do *linger*):

```sh
mkdir -p ~/.config/systemd/user
cp deploy/systemd/arduino-sensors-listener.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now arduino-sensors-listener
loginctl enable-linger "$USER"
```

No Raspberry, o mesmo com `arduino-sensors-publisher.service`, a partir de
`/home/uirapuru/arduino-sensors-stream`.

## Deploy do host de produção

O repositório de desenvolvimento e o diretório de produção são **cópias
separadas** (`/share/public/arduino-sensors-stream` e
`/share/arduino-sensors-stream/ArduinoSensorsRemote`). Para publicar o código
novo no bingo-02, reiniciando o listener:

```sh
python tools/deploy_prod.py --dry-run   # confere o plano
python tools/deploy_prod.py             # sincroniza e reinicia
python tools/deploy_prod.py --pi        # inclui o payload do Raspberry
```

O utilitário faz `rsync` por diretório (com `--backup` dos arquivos alterados em
`_deploy_backup/<data-hora>`), nunca apaga `data/`, `out/` ou `build/` de
produção e reinicia o listener com a mesma senha de PostgreSQL que o processo
antigo tinha no ambiente — a senha é enviada por `stdin` e apagada do destino,
nunca aparecendo em `ps` ou no log. Se não houver senha disponível, ele aborta
**antes** de encerrar o listener.

O teste final é a própria métrica: `curl -s http://192.168.10.1:9090/metrics`
deve trazer as séries `arduino_sensors_*`.

### Chave SSH do Raspberry

O deploy do payload usa `[raspberry].ssh_key`. Para não versionar o caminho de
uma chave pessoal, ele também aceita a variável `SENSOR_PI_SSH_KEY` e, como
último recurso, `~/.ssh/id_ed25519`/`id_rsa`/`id_ecdsa`. Só quando nenhuma
existe é que o comando pede senha interativamente:

```sh
export SENSOR_PI_SSH_KEY=~/.ssh/id_ed25519
arduino-sensors-stream deploy-raspberry --skip-arduino
```

`--skip-arduino` preserva o sketch já gravado. Regravar exige `arduino-cli` no
Raspberry; no host `uirapuru` ele está em `/home/uirapuru/local/bin/arduino-cli`
(ARMv7, v1.6.0).
