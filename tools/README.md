# Ferramentas de análise — ArduinoSensorsStream

Conjunto de ferramentas para **registrar uma campanha de leitura** e **verificar se os LNAs
operaram dentro do nominal, sem saturação**, além de localizar no tempo os dados
anormais.

| Arquivo | Função |
|---|---|
| `log_stream.py` | Grava o stream TCP em NDJSON rotacionado por dia, com reconexão, quarentena e metadados |
| `analyze_day.py` | Analisa o dia gravado: veredito por canal + eventos anômalos com horário |
| `plot_day.py` | Gera gráficos (temperatura, correntes, tensões, mapa de calor horário, correlações) e a matriz de Pearson |
| `merge_days.py` | Une os dados do host com os do pendrive do Raspberry Pi, sem duplicar amostras |
| `aggregate_day.py` | Agrega as leituras cruas (1 s) em janelas (padrão de 30 min) para a análise |
| `lna_limits.toml` | Valores nominais, limites absolutos, resolução dos sensores e parâmetros de detecção |
| `make_synthetic_day.py` | Gera um dia sintético com anomalias conhecidas, para validar o analisador |
| `observacoes_rf_exemplo.csv` | Modelo de agenda das janelas de observação de RF |

---

## Onde os dados são salvos

A campanha grava em **dois destinos independentes ao mesmo tempo**:

| Destino | Quem grava | Caminho |
|---|---|---|
| **Pendrive no Raspberry Pi** | `payload/server.py` (processo no Pi) | `/media/uirapuru/LNA_PENDRIVE/arduino-sensors-stream/AAAA-MM-DD/stream.jsonl` |
| **Host** | `tools/log_stream.py` (processo no PC) | `<outdir>/AAAA-MM-DD/stream.jsonl` |

Estrutura de cada dia:

```
AAAA-MM-DD/
├── stream.jsonl     uma leitura JSON por linha (a série)
├── status.jsonl     heartbeats do Pi (sinal de vida, fora da série)
├── errors.jsonl     linhas inválidas (só no host)
└── meta.json        contagem, duração e lacunas da sessão
```

O `status.jsonl` guarda a linha `{"type":"heartbeat", ...}` publicada pelo Pi a
cada `[streaming].heartbeat_interval_s` (padrão 3 s), mesmo quando não há leitura
nova. Ela **não** entra em `stream.jsonl`, então `analyze_day.py` e
`merge_days.py` não a veem como amostra; serve para distinguir "Pi caiu" de
"Pi vivo com a aquisição parada".

Os dois são **independentes**: se o host cair, o Pi continua gravando no pendrive;
se o pendrive for removido, o host continua gravando no PC. Nenhum depende do outro.

> **Atenção ao caminho do host.** O `--outdir` é relativo ao diretório de onde o
> comando é executado. Passe um caminho **absoluto** para não haver dúvida — e
> confira a primeira linha de log, que o programa resolve e imprime:
>
> ```
> Destino no host: C:\...\ArduinoSensorsRemote\data
> Destino no host: /home/uirapuru/campanha/data
> ```

Rodando `log_stream.py` e `listen` juntos, os dois recebem o mesmo fluxo, porque o
`TCPPublisher` aceita vários consumidores simultâneos.

### Quantas leituras por campanha

O Arduino amostra e transmite **uma leitura crua a cada 1 s**. O Raspberry
envia e grava cada uma imediatamente: **cada** destino recebe cerca de
**3.600 registros por hora**. Na campanha padrão de **2 h** (`[campaign]` no
`settings.toml`), são ~**7.200 registros** (~19 MB). O heartbeat de 3 s não
entra nesses arquivos — vai para `status.jsonl`. A janela de análise é obtida
depois com `tools/aggregate_day.py` (4 janelas de 30 min em 2 h).

### Unir os dois no final

```bash
python tools/merge_days.py --source host=data --source pendrive=data_pi \
    --outdir data_unificado --report out/uniao.md
```

O resultado usa a união das duas cópias, sem duplicar amostras, e aponta em quais
intervalos só um dos lados registrou dados.

---

## 1. Registrar uma campanha de leitura

```bash
python tools/log_stream.py --host 192.168.10.7 --port 5556 --outdir data --hours 2
```

Sem `--hours`, o gravador usa `[campaign].duration_hours` do `settings.toml`
(2 h neste projeto).

Gera:

```
data/2026-09-20/stream.jsonl    # uma mensagem JSON por linha
data/2026-09-20/status.jsonl    # heartbeats do Pi (sinal de vida)
data/2026-09-20/errors.jsonl    # linhas inválidas (quarentena)
data/2026-09-20/meta.json       # contagem, duração e lacunas da sessão
```

O gravador:

- rotaciona o arquivo automaticamente na virada do dia;
- reconecta com *backoff* exponencial (1 s → 30 s) se o enlace cair;
- **não aborta** por causa de uma linha corrompida — ela vai para a quarentena;
- faz `flush` + `fsync` a cada 5 s (sobrevive a queda de energia);
- encerra graciosamente com `Ctrl+C` e escreve `meta.json`.

O limite de inatividade se ajusta à cadência observada: 6× o intervalo mediano,
com piso de **20 s**. Com o heartbeat de 3 s do Pi, uma conexão muda por mais de
20 s é tratada como queda e reconectada na hora (antes o piso era 60 s e, sem
heartbeat, o limite subia para ~1800 s).

Isso vale **independente da cadência de análise**: o `stream.jsonl` recebe uma
leitura crua a cada 1 s, e a janela é montada depois, no pós-processamento. O
heartbeat continua chegando a cada 3 s e é ele que define o limite — por isso a
detecção de queda não volta a ser meia hora.

Use `--hours 0` para gravar indefinidamente.

### 1.1 Aquisição crua e agregação no pós-processamento

O sketch do Arduino **amostra e transmite uma leitura crua a cada 1 s**. O
Raspberry **grava no pendrive e só então publica** — sem agregar, para não gastar
CPU nem atrasar o envio:

- pelo TCP para o computador, onde `tools/log_stream.py` salva uma linha por leitura;
- para o gravador local do pendrive, também uma linha por leitura.

Assim, uma falha em qualquer destino custa no máximo **1 s** de dados (com a
janela agregada no Pi, seriam até 30 min). O volume continua baixo: ~7.200
leituras na campanha de 2 h, cerca de **19 MB** — a taxa de amostragem é
1 Hz.

A janela de 30 min é produzida **no pós-processamento**, com o mesmo formato que
`analyze_day.py`, `plot_day.py` e os notebooks esperam (`window_samples`,
`window_seconds`, `*_min`, `*_max`):

```bash
python tools/aggregate_day.py --source data --outdir data_janelas --window-s 1800
```

O analisador ajusta seus critérios à cadência real observada nos timestamps —
funciona tanto no conjunto cru quanto no agregado.

Além disso, os eventos passaram a distinguir a **força da evidência**:

| Critério | Exemplos | Exigência |
|---|---|---|
| Limite absoluto | corrente acima de `current_max_a`, tensão abaixo de `bus_voltage_min_v`, leitura nula, lacuna | limiar normal de amostras |
| Apenas estatístico | desvio `z` em relação ao nível local | ao menos **2 amostras** — um ponto fora da curva isolado é indistinguível de ruído |

Isso evita que, em cadência baixa, um único ponto de ruído apareça como falha.


---

## 2. Analisar o dia

```bash
python tools/analyze_day.py \
  --input data/2026-09-20 \
  --limits tools/lna_limits.toml \
  --observations tools/observacoes_rf_exemplo.csv \
  --report out/relatorio_2026-09-20.md \
  --json out/resultado_2026-09-20.json
```

O relatório Markdown responde às duas perguntas:

- **Seção 2** — percentual de amostras dentro da banda nominal de corrente e veredito
  (`NOMINAL` / `ATENCAO` / `ANOMALO`) por canal;
- **Seção 3** — tabela de eventos com **início, fim, duração, grandeza, tipo e valor
  extremo**, em horário local.

---

## 3. Calibrar `lna_limits.toml`

Esta é a etapa mais importante. Os valores marcados com `<< AJUSTAR` são exemplos.

### 3.1 Valores nominais por canal

```toml
[channel.1]
current_nominal_a = 0.150   # corrente típica medida em operação normal
current_min_a     = 0.120   # abaixo disso: LNA desligado ou degradado
current_max_a     = 0.180   # acima disso: sobrecorrente / saturação
```

Obtenha esses números do datasheet do LNA ou medindo com multímetro em série com o
canal durante operação normal. **Sem eles o analisador ainda funciona**: aprende a
banda das próprias leituras (mediana ± `sigma_k` × σ) e marca a origem como
`aprendido` no relatório.

### 3.2 Resolução dos sensores

```toml
[analysis.resolution]
temperature_c = 1.0      # DHT11
humidity_pct  = 1.0      # DHT11
bus_voltage_v = 0.008    # INA3221: LSB de 8 mV
current_a     = 0.0004   # 40 uV / 0.1 ohm
```

Este bloco **não é opcional na prática**. Sensores quantizados fazem o σ do ruído
medido ficar menor que um degrau do próprio sensor, e sem esse piso a análise
reportaria milhares de "anomalias" de 1 mV que são apenas quantização.

### 3.3 Desvio tolerado

```toml
[analysis.deviation]
current_a     = 0.020    # 20 mA de afastamento do ponto de operação local
bus_voltage_v = 0.25
```

Critério absoluto e independente da estatística — útil quando o sinal é quase
constante e o σ medido é próximo de zero.

---

## 4. Como o algoritmo decide

| Etapa | O que faz |
|---|---|
| **S1** Carregar | Normaliza o envelope aninhado (`dht11`/`ina3221`) ou o formato achatado |
| **S2** Qualidade | Intervalo de amostragem, lacunas, campos ausentes, disponibilidade |
| **S3** Referência | Mediana do dia + **nível local** (mediana móvel de 61 min) que remove a deriva lenta |
| **S4** Detectar | Limite absoluto → desvio absoluto → critério estatístico (respeitando a resolução) → tendência térmica → lacuna → mensagem congelada |
| **S5** Agrupar | Sinalizações próximas viram um evento com início, fim, duração e valor extremo |
| **S6** Veredito | Banda nominal por canal, tabela horária e cruzamento com as janelas de RF |

### Por que "nível local" e não uma média fixa

Temperatura e umidade variam naturalmente vários graus ao longo do dia. Comparar cada
amostra com uma referência **fixa** faria toda a variação diurna parecer anomalia (na
validação, isso gerou 174 eventos falsos). A mediana móvel acompanha a deriva e a
comparação passa a medir desvio **em relação ao ponto de operação daquele momento**.

### Por que um evento precisa persistir

Um detector puramente estatístico sempre aponta ~0,5% das amostras de ruído gaussiano
como "outliers". Por isso um evento só entra como falha se durar **≥ `min_event_seconds`**
e tiver **≥ `min_event_samples`** amostras. O que não passar disso continua listado,
com transparência, na seção de sinalizações informativas.

---

## 5. Validar as ferramentas sem o telescópio

```bash
python tools/make_synthetic_day.py --outdir data_synth --date 2026-09-20
python tools/analyze_day.py --input data_synth/2026-09-20 \
    --observations tools/observacoes_rf_exemplo.csv --report out/relatorio.md
```

O gerador planta cinco anomalias e registra o horário de cada uma em
`injected.json`, permitindo conferir se o analisador encontrou exatamente o que foi
plantado:

| Plantado | Horário | Detectado como |
|---|---|---|
| Sobrecorrente no CH2 | 14:30–14:45 | `OVERCURRENT` + `OVERHEAT` + `THERMAL_RISE` |
| Afundamento no CH3 | 17:00–17:02 | `VOLTAGE_SAG` |
| Queda de consumo no CH1 | 19:00–19:05 | `UNDERCURRENT` + `OVERHEAT` |
| Lacuna de enlace | 21:00 (90 s) | `GAP` |
| Falha do DHT11 | 04:12 | `MISSING` (informativo) |

---

## 6. Agenda das janelas de RF

CSV com cabeçalho `start,end,label`:

```csv
start,end,label
2026-09-20 14:00:00,2026-09-20 15:00:00,Sessao RF A - corneta
```

Aceita também apenas o horário (`14:00:00`), assumindo o dia do conjunto de dados.
Com esse arquivo, o relatório mostra quantos eventos relevantes caíram **dentro** de
cada observação — que é a correlação que interessa para avaliar saturação dos LNAs
durante a medição.

---

## 7. Gráficos

```bash
python tools/plot_day.py --input data/2026-09-20 \
    --events out/resultado_2026-09-20.json \
    --limits tools/lna_limits.toml \
    --outdir out/graficos_2026-09-20
```

Gera em `--outdir`:

| Arquivo | Conteúdo |
|---|---|
| `01_temperatura.png` | Temperatura × tempo (amostras, mediana por minuto e tendência), com as janelas de anomalia sombreadas |
| `02_umidade.png` | Idem para a umidade relativa |
| `03_correntes.png` | Corrente dos 3 canais, com os limites nominais pontilhados |
| `031..033_corrente_chN.png` | Um gráfico por canal, para inspeção individual |
| `04_tensoes.png` | Tensão de barramento dos 3 canais |
| `05_mapa_calor_horario.png` | **Intensidade horária**: hora × grandeza, em desvios-padrão da mediana do dia |
| `06_correlacao_temperatura_corrente.png` | Dispersão temperatura × corrente de cada canal, com o $r$ de Pearson |
| `07_matriz_correlacao.png` | Matriz completa de correlação |
| `08_distribuicoes.png` | Histogramas |
| `correlacoes.txt` | Os coeficientes em texto, para citar no relatório |

O `--events` recebe o JSON gerado por `analyze_day.py --json`, de modo que os
gráficos já mostram **onde** ficam as anomalias detectadas.

### Como ler a correlação

O relatório traz **duas** matrizes:

- **séries brutas** — inclui a deriva comum do dia; valores altos podem refletir
  apenas o ciclo térmico diurno, sem relação causal;
- **resíduos** (deriva lenta removida) — mede se as grandezas realmente variam
  juntas.

É a segunda que responde "quando a corrente do canal 2 subiu, a temperatura subiu
junto?". Canal com sinal perfeitamente constante (o caso de uma tensão quantizada
em 8 mV) resulta em `nan`, pois não há variância para correlacionar.

---

## 8. Diagnóstico de erro de escala

Se a corrente medida for sistematicamente menor (ou maior) que a esperada,
verifique nesta ordem:

1. **Valor físico do resistor de shunt.** Um resistor de `0,01 Ω` tratado como
   `0,1 Ω` erra por **10×**.
2. **Conversão de unidades.** A biblioteca `Adafruit_INA3221` retorna a tensão de
   shunt **em volts** (`getBusVoltage()` e `getShuntVoltage()` usam a mesma escala
   interna). Dividir por 1000 supondo milivolts erra por **1000×**.
3. **Numeração dos canais.** Versões recentes da biblioteca usam índices `0,1,2`;
   versões antigas usavam `1,2,3`. O *sketch* detecta isso no *boot* e publica o
   campo `ina_zero_based` na linha de inicialização.

O analisador também avisa: se um canal passar praticamente todo o dia fora da
banda nominal, o relatório emite um alerta de **possível erro de escala**.

---

## 9. Redundância: gravação no pendrive do Raspberry Pi

O caminho **padrão** de armazenamento continua sendo o host (`log_stream.py`).
A gravação no Pi é a **rede de segurança**: se o host cair, a série continua
existindo no pendrive.

### 9.1 Configurar

```toml
[recording]
enabled          = true
path             = "/media/uirapuru/LNA_PENDRIVE/arduino-sensors-stream"
fallback_path    = "/home/uirapuru/arduino-sensors-stream/data"
min_free_mb      = 200
flush_interval_s = 5.0
meta_interval_s  = 60.0
```

Descubra o ponto de montagem com `lsblk -o NAME,LABEL,SIZE,MOUNTPOINT` e **monte
pendrive antes de iniciar a medição**.

### 9.2 Comportamento

| Situação | O que acontece |
|---|---|
| Pendrive montado e gravável | Grava em `path` (`destino: pendrive`) |
| Pendrive ausente | Cai para `fallback_path` e **avisa no log** |
| Nenhum destino gravável | Desliga a gravação local e avisa; o TCP continua |
| Disco quase cheio | Suspende a gravação e registra o motivo no `meta.json` |
| Servidor reiniciado | **Retoma de onde parou**: abre em modo acrescimo e informa quantas leituras já existiam |

A retomada é o ponto central: o arquivo do dia **nunca é truncado**. O log do Pi
mostra, por exemplo:

```
RETOMANDO /media/.../2026-10-12/stream.jsonl: 43120 leituras ja gravadas,
ultima em 12/10 11:58:41. Novas leituras serao acrescentadas.
```

Garantia importante de projeto: **falha de gravação nunca derruba o streaming
TCP**. Qualquer erro de disco é capturado e registrado.

### 9.3 Unir host + pendrive

```bash
python tools/merge_days.py \
    --source host=data \
    --source pendrive=/media/usb/arduino-sensors-stream \
    --outdir data_unificado \
    --report out/uniao.md
```

A ordem dos `--source` define a preferência em caso de duplicata. O relatório
responde três perguntas:

| Seção | Responde |
|---|---|
| 1. Contribuição de cada fonte | Quantas amostras cada lado trouxe de exclusivo e quantas foram redundantes |
| 2. Quem cobriu cada intervalo | Em que janelas de tempo **só o pendrive** (ou só o host) gravou |
| 3. Lacunas reais | Intervalos em que **nenhuma** das fontes registrou nada |

Exemplo de saída com o host fora por uma hora:

```
| Fonte    | Linhas lidas | Exclusivas | Duplicadas |
| host     |        82710 |          0 |          0 |
| pendrive |        86310 |       3600 |      82710 |

## 2. Quem cobriu cada intervalo
| Inicio              | Fim                 | Duracao | Fontes    |
| 20/09 14:00:00      | 20/09 14:59:59      | 60.0 min| pendrive  |

## 3. Lacunas reais (nenhuma fonte registrou)
| 1 | 20/09 20:59:59 | 20/09 21:01:30 | 1.5 min |
```

Ou seja: a hora perdida pelo host foi reconstruída pelo pendrive, e a única
lacuna real foi a de 90 s que afetou **as duas** fontes — honestamente reportada.

O conjunto unificado é gravado em `data_unificado/AAAA-MM-DD/stream.jsonl`, no
mesmo formato, pronto para `analyze_day.py` e `plot_day.py`.

---

## 10. Testes

```bash
python -m pytest tests/test_analysis.py tests/test_local_recorder.py -v
```

Cobrem a normalização das mensagens, a relevância dos eventos, os casos difíceis
(sinal quantizado, ruído de um degrau, deriva térmica lenta, mensagem congelada)
e, para a redundância, a **retomada sem truncar**, o *fallback* quando o pendrive
está ausente, o limite de espaço e a união sem duplicatas.
