#include <Wire.h>
#include <DHT.h>
#include <Adafruit_INA3221.h>

// -------------------- Config --------------------
// DHT11
static const uint8_t DHT_PIN = 2;
static const uint8_t DHT_TYPE = DHT11;

// INA3221
static const uint8_t INA_ADDR = 0x40; // comum: 0x40..0x45

// Amostragem e envio: 1 leitura crua a cada 1 s. A agregacao em janelas fica
// no pos-processamento (tools/aggregate_day.py): o Pi nao gasta CPU agregando
// e cada leitura chega ao pendrive/host imediatamente.
static const unsigned long SAMPLE_INTERVAL_MS = 1000UL;

// Shunt resistors (Ohms) por canal.
// ATENCAO: confirme o valor FISICO do resistor de shunt (marcacao no
// componente ou medicao com multimetro). Este e o erro de escala mais comum:
// um shunt de 0,01 ohm analisado como 0,1 ohm erra a corrente por 10x.
static const float SHUNT_OHMS_CH1 = 0.1;
static const float SHUNT_OHMS_CH2 = 0.1;
static const float SHUNT_OHMS_CH3 = 0.1;

// -------------------- Globals --------------------
DHT dht(DHT_PIN, DHT_TYPE);
Adafruit_INA3221 ina3221;

unsigned long last_sample_ms = 0;
unsigned long sample_sequence = 0;
static bool ina_initialized = false;

static bool valid_reading(float value) {
  return !isnan(value) && !isinf(value);
}

static long read_board_5v_mv() {
#if defined(__AVR_ATmega328P__)
  ADMUX = _BV(REFS0) | _BV(MUX3) | _BV(MUX2) | _BV(MUX1);
  delay(2);
  ADCSRA |= _BV(ADSC);
  while (bit_is_set(ADCSRA, ADSC)) {}
  uint8_t low = ADCL;
  uint8_t high = ADCH;
  long adc = (long)high << 8 | low;
  if (adc == 0) return -1;
  return 1125300L / adc;
#else
  return -1;
#endif
}

static void print_float_or_null(float v, uint8_t decimals) {
  if (isnan(v) || isinf(v)) {
    Serial.print("null");
  } else {
    Serial.print(v, decimals);
  }
}

// A numeracao de canais mudou entre versoes da biblioteca Adafruit_INA3221:
// as versoes atuais usam indices 0, 1, 2 e as antigas usavam 1, 2, 3.
// Detectamos em tempo de execucao para funcionar com as duas (na versao
// atual o indice 3 esta fora do intervalo e retorna NaN).
static bool ina_zero_based = true;

static uint8_t ina_index(uint8_t channel_1_based) {
  return ina_zero_based ? (uint8_t)(channel_1_based - 1) : channel_1_based;
}

static float ina_bus_v(uint8_t channel_1_based) {
  return ina3221.getBusVoltage(ina_index(channel_1_based));
}

static float ina_shunt_v(uint8_t channel_1_based) {
  return ina3221.getShuntVoltage(ina_index(channel_1_based));
}

// A biblioteca retorna a tensao de shunt JA EM VOLTS (LSB de 40 uV), tanto
// que getBusVoltage() devolve volts e as duas grandezas usam a mesma escala
// interna. Dividir por 1000 (tratando como mV) fazia a corrente sair 1000x
// menor que a real: 87 mA apareciam como 87 uA.
static float shunt_v_to_current_a(float shunt_v, float shunt_ohms) {
  if (!(shunt_ohms > 0.0f)) return NAN;
  if (isnan(shunt_v) || isinf(shunt_v)) return NAN;
  return shunt_v / shunt_ohms;  // I = V / R
}

static void print_channel(uint8_t channel, float bus_v, float shunt_v, float current_a) {
  Serial.print(",\"channel_");
  Serial.print(channel);
  Serial.print("\":{\"bus_voltage_v\":");
  print_float_or_null(bus_v, 3);
  // O campo e gravado em milivolts, com a conversao feita explicitamente.
  Serial.print(",\"shunt_voltage_mv\":");
  print_float_or_null(shunt_v * 1000.0f, 3);
  Serial.print(",\"current_a\":");
  print_float_or_null(current_a, 6);
  Serial.print("}");
}

void setup() {
  Serial.begin(115200);
  Wire.begin();

  dht.begin();

  if (!ina3221.begin(INA_ADDR)) {
    ina_initialized = false;
    Serial.println("{\"status\":\"error\",\"msg\":\"INA3221 begin() failed\"}");
  } else {
    ina_initialized = true;
    // Com a biblioteca atual (indices 0,1,2) o indice 3 e invalido -> NaN.
    // Se retornar um numero, a biblioteca usa a numeracao antiga (1,2,3).
    ina_zero_based = isnan(ina3221.getShuntVoltage(3));
  }

  // Linha de boot com a configuracao efetiva e uma leitura crua de cada canal.
  // Serve de auto-teste: se algum canal aparecer como `null` aqui, o mapeamento
  // de indices esta errado ou o canal nao responde no barramento I2C.
  Serial.print("{\"status\":\"boot\",\"sensor\":\"lna_case\"");
  Serial.print(",\"ina_zero_based\":");
  Serial.print(ina_zero_based ? "true" : "false");
  Serial.print(",\"shunt_ohms\":[");
  Serial.print(SHUNT_OHMS_CH1, 4); Serial.print(",");
  Serial.print(SHUNT_OHMS_CH2, 4); Serial.print(",");
  Serial.print(SHUNT_OHMS_CH3, 4);
  Serial.print("],\"raw_bus_v\":[");
  print_float_or_null(ina_bus_v(1), 3); Serial.print(",");
  print_float_or_null(ina_bus_v(2), 3); Serial.print(",");
  print_float_or_null(ina_bus_v(3), 3);
  Serial.print("],\"raw_shunt_v\":[");
  print_float_or_null(ina_shunt_v(1), 6); Serial.print(",");
  print_float_or_null(ina_shunt_v(2), 6); Serial.print(",");
  print_float_or_null(ina_shunt_v(3), 6);
  Serial.print("]}");
  Serial.println();

  // Primeira leitura em SAMPLE_INTERVAL_MS.
  last_sample_ms = millis();
}

void loop() {
  unsigned long now = millis();
  if (now - last_sample_ms < SAMPLE_INTERVAL_MS) return;
  last_sample_ms = now;

  // --- DHT11 ---
  // A biblioteca Adafruit so refaz a leitura fisica a cada 2 s (MIN_INTERVAL)
  // e devolve o valor anterior nas chamadas seguintes. Para amostrar a 1 Hz,
  // forca-se UMA leitura por ciclo; temperatura e umidade saem do mesmo quadro.
  dht.read(true);
  float t = dht.readTemperature(); // Celsius
  float h = dht.readHumidity();    // %

  // --- INA3221 (Adafruit) ---
  float bus1 = ina_bus_v(1);
  float sh1  = ina_shunt_v(1);

  float bus2 = ina_bus_v(2);
  float sh2  = ina_shunt_v(2);

  float bus3 = ina_bus_v(3);
  float sh3  = ina_shunt_v(3);

  float cur1 = shunt_v_to_current_a(sh1, SHUNT_OHMS_CH1);
  float cur2 = shunt_v_to_current_a(sh2, SHUNT_OHMS_CH2);
  float cur3 = shunt_v_to_current_a(sh3, SHUNT_OHMS_CH3);
  bool dht_ok = valid_reading(t) && valid_reading(h);
  bool ina_ok = ina_initialized &&
                valid_reading(bus1) && valid_reading(sh1) &&
                valid_reading(cur1) &&
                valid_reading(bus2) && valid_reading(sh2) &&
                valid_reading(cur2) &&
                valid_reading(bus3) && valid_reading(sh3) &&
                valid_reading(cur3);
  long board_5v_mv = read_board_5v_mv();
  bool power_measured = board_5v_mv > 0;
  bool power_ok = power_measured && board_5v_mv >= 4200 && board_5v_mv <= 5700;

  Serial.print("{\"sensor\":\"INA_CASE\"");
  Serial.print(",\"sample_sequence\":"); Serial.print(++sample_sequence);
  Serial.print(",\"uptime_ms\":"); Serial.print(now);
  Serial.print(",\"health\":{\"status\":\"");
  Serial.print(dht_ok && ina_ok && power_ok ? "ok" : "warning");
  Serial.print("\",\"board_power\":{\"status\":\"");
  Serial.print(!power_measured ? "unavailable" : power_ok ? "ok" : "warning");
  Serial.print("\",\"rail_5v_mv\":");
  if (power_measured) Serial.print(board_5v_mv);
  else Serial.print("null");
  Serial.print(",\"method\":\"internal_bandgap_estimate\"}");
  Serial.print(",\"serial_output\":\"json_emitted\"");
  Serial.print(",\"dht11\":\""); Serial.print(dht_ok ? "ok" : "warning");
  Serial.print("\",\"ina3221\":\""); Serial.print(ina_ok ? "ok" : "warning");
  Serial.print("\"}");

  Serial.print(",\"dht11\":{");
  Serial.print("\"t_c\":"); print_float_or_null(t, 2);
  Serial.print(",\"rh\":");  print_float_or_null(h, 2);
  Serial.print("}");

  Serial.print(",\"ina3221\":{");
  Serial.print("\"i2c_address\":\"0x40\"");

  print_channel(1, bus1, sh1, cur1);
  print_channel(2, bus2, sh2, cur2);
  print_channel(3, bus3, sh3, cur3);

  Serial.print("}"); // ina3221

  Serial.println("}");
}