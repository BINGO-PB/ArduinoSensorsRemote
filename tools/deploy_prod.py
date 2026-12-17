"""Sincroniza este repositorio com o host de producao e reinicia o listener.

Contexto
--------
Topologia da campanha (ver ``README.md``):

* **bingo-02** roda ``arduino-sensors-stream listen`` (metricas em ``:9090``);
* **bingo-01** roda o Prometheus em container (``127.0.0.1:9091``);
* o **Raspberry Pi** publica as leituras no ``:5556``.

O codigo de producao fica em ``/share/arduino-sensors-stream/ArduinoSensorsRemote``,
que e um diretorio separado do repositorio de desenvolvimento. Este utilitario
faz a copia (``rsync`` com backup dos arquivos alterados), reinicia o listener
preservando a senha do PostgreSQL que ja estava no ambiente do processo antigo e,
opcionalmente, reenvia o payload para o Raspberry Pi.

A senha do banco **nunca** e impressa nem passada como argumento de linha de
comando (apareceria em ``ps``): quando o processo antigo nao tem a variavel, ela
e enviada por ``stdin`` para um arquivo temporario ``0600`` que o script remoto
apaga ao terminar.

Uso:
    python tools/deploy_prod.py --dry-run
    python tools/deploy_prod.py
    python tools/deploy_prod.py --pi            # atualiza tambem o Raspberry
"""

from __future__ import annotations

import argparse
import os
import shlex
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

DEFAULT_TARGET = "lbarosi@192.168.10.1"
DEFAULT_REMOTE_DIR = "/share/arduino-sensors-stream/ArduinoSensorsRemote"
DEFAULT_BIN = "/opt/miniforge3/envs/arduino-sensors-stream/bin/arduino-sensors-stream"

#: Tudo o que e codigo/configuracao. ``data``, ``out`` e ``build`` ficam de fora
#: de proposito: sao de producao e nao devem ser apagados por ``--delete``.
SYNC_DIRS = ["ArduinoSensorsStream", "tools", "tests", "docs", "monitoring", "deploy"]
SYNC_FILES = [
    "pyproject.toml",
    "README.md",
    "settings.toml",
    "docker-compose.monitoring.yml",
]

RSYNC_EXCLUDES = [
    "__pycache__",
    "*.pyc",
    "*.egg-info",
    "build",
    ".pytest_cache",
    ".ipynb_checkpoints",
    "data",
    "out",
    "*.log",
]

#: Tempo de espera pelo encerramento do listener antigo (o servidor TCP pode
#: ficar bloqueado em ``recv`` ate o timeout de inatividade).
STOP_TIMEOUT_S = 90.0

#: Tempo de espera pelo ``:9090`` responder depois do restart.
START_TIMEOUT_S = 30.0

#: Tempo de espera pelo deploy do payload no Raspberry (upload + restart).
PI_TIMEOUT_S = 900.0


def run(
    cmd: list[str], *, dry_run: bool, echo: bool = True
) -> subprocess.CompletedProcess[str]:
    """Executa um comando local, respeitando ``--dry-run``."""
    if echo:
        print("+", " ".join(shlex.quote(part) for part in cmd))
    if dry_run:
        return subprocess.CompletedProcess(cmd, 0, "", "")
    return subprocess.run(cmd, text=True, capture_output=True, check=True)


def rsync_plan(
    source: Path,
    target: str,
    remote_dir: str,
    backup_dir: str,
    keep_settings: bool = False,
) -> list[list[str]]:
    """Monta os comandos ``rsync`` de diretorios e de arquivos soltos.

    ``keep_settings`` preserva o ``settings.toml`` do destino: em producao ele
    costuma ter ajustes locais (caminho da chave SSH, IPs da campanha) que nao
    devem ser sobrescritos por um deploy de codigo.
    """
    common = ["rsync", "-a", "--delete", "--backup", f"--backup-dir={backup_dir}"]
    for pattern in RSYNC_EXCLUDES:
        common += [f"--exclude={pattern}"]

    commands: list[list[str]] = []
    for name in SYNC_DIRS:
        if (source / name).exists():
            commands.append(
                [*common, f"{source / name}/", f"{target}:{remote_dir}/{name}/"]
            )
    files = [name for name in SYNC_FILES if (source / name).exists()]
    if keep_settings:
        files = [name for name in files if name != "settings.toml"]
    if files:
        commands.append(
            [
                *common,
                *[str(source / name) for name in files],
                f"{target}:{remote_dir}/",
            ]
        )
    return commands


def restart_script(
    remote_dir: str, binary: str, settings: str, password_file: str
) -> str:
    """Script bash (executado no host de producao) que reinicia o listener."""
    return f"""set -u
REMOTE_DIR={shlex.quote(remote_dir)}
BIN={shlex.quote(binary)}
SETTINGS={shlex.quote(settings)}
LOG="$REMOTE_DIR/listen.log"
PW_FILE={shlex.quote(password_file)}
PATTERN='arduino-sensors-stream listen'
SYSTEMD_UNIT=arduino-sensors-listener
RUNTIME_DIR="${{XDG_RUNTIME_DIR:-/run/user/$(id -u)}}"

# Servico supervisionado: o systemd e o dono do processo (Restart=always).
# Matar o PID por conta propria so faria o systemd subir outro em paralelo.
if XDG_RUNTIME_DIR="$RUNTIME_DIR" systemctl --user cat "$SYSTEMD_UNIT" >/dev/null 2>&1; then
  echo "Listener gerenciado pelo systemd; reiniciando $SYSTEMD_UNIT ..."
  XDG_RUNTIME_DIR="$RUNTIME_DIR" systemctl --user restart "$SYSTEMD_UNIT"
  exit 0
fi

DB_PW=''
if [ -s "$PW_FILE" ]; then
  DB_PW=$(cat "$PW_FILE")
fi

OLD_PIDS=$(pgrep -f "$PATTERN" || true)
for pid in $OLD_PIDS; do
  if [ -z "$DB_PW" ] && [ -r "/proc/$pid/environ" ]; then
    DB_PW=$(tr '\\0' '\\n' < "/proc/$pid/environ" | sed -n 's/^SENSOR_DB_PASSWORD=//p' | head -n 1)
  fi
done

if [ -n "$OLD_PIDS" ] && [ -z "$DB_PW" ]; then
  echo "ERRO: SENSOR_DB_PASSWORD nao encontrada (processo antigo nem ambiente)." >&2
  exit 3
fi

for pid in $OLD_PIDS; do
  echo "Encerrando listener antigo (pid $pid) ..."
  kill -TERM "$pid" 2>/dev/null || true
done
waited=0
while [ -n "$(pgrep -f "$PATTERN" || true)" ] && [ "$waited" -lt {int(STOP_TIMEOUT_S)} ]; do
  sleep 1
  waited=$((waited + 1))
done
if [ -n "$(pgrep -f "$PATTERN" || true)" ]; then
  echo "ERRO: listener antigo nao encerrou em {int(STOP_TIMEOUT_S)}s." >&2
  exit 4
fi

cd "$REMOTE_DIR" || exit 5
mkdir -p "$(dirname "$LOG")"
if [ -n "$DB_PW" ]; then
  SENSOR_DB_PASSWORD="$DB_PW" nohup "$BIN" listen --config "$SETTINGS" >> "$LOG" 2>&1 &
else
  nohup "$BIN" listen --config "$SETTINGS" >> "$LOG" 2>&1 &
fi
NEW_PID=$!
echo "Listener iniciado (pid $NEW_PID); log: $LOG"
"""


def ssh(
    target: str, script: str, *, dry_run: bool, timeout: float = 300.0
) -> subprocess.CompletedProcess[str]:
    """Roda um script bash no host remoto, enviado por ``stdin``."""
    print(f"+ ssh {target} bash -s   # {len(script.splitlines())} linhas")
    if dry_run:
        return subprocess.CompletedProcess(["ssh", target], 0, "", "")
    return subprocess.run(
        ["ssh", "-o", "BatchMode=yes", target, "bash -s"],
        input=script,
        text=True,
        capture_output=True,
        timeout=timeout,
    )


def pi_deploy_script(
    remote_dir: str, binary: str, settings: str, flags: str, log_path: str
) -> str:
    """Dispara o deploy do payload no Raspberry em segundo plano.

    O ``deploy-raspberry`` abre uma sessao SSH propria para o Pi e pode levar
    minutos (upload do payload, parada e subida do servidor). Rodando dentro do
    canal do deploy, qualquer travamento desse canal derruba o comando inteiro
    --- ja aconteceu de o deploy terminar no Pi e o processo do host ficar preso
    no socket. Por isso o trabalho e destacado com ``setsid`` e o termino e
    sinalizado por um marcador no log.
    """
    inner = (
        f"{shlex.quote(binary)} deploy-raspberry --config {shlex.quote(settings)}{flags}"
        f" >> {shlex.quote(log_path)} 2>&1; "
        f'echo "__DEPLOY_DONE__ rc=$?" >> {shlex.quote(log_path)}'
    )
    return f"""set -u
cd {shlex.quote(remote_dir)} || exit 5
LOG={shlex.quote(log_path)}
: > "$LOG"
setsid bash -c {shlex.quote(inner)} < /dev/null > /dev/null 2>&1 &
echo "deploy do payload iniciado; log: $LOG"
"""


def pi_wait_script(log_path: str, timeout_s: float) -> str:
    """Espera o marcador de termino do deploy e mostra o log."""
    attempts = max(1, int(timeout_s / 2))
    return f"""set -u
LOG={shlex.quote(log_path)}
i=0
while [ "$i" -lt {attempts} ]; do
  if grep -q '__DEPLOY_DONE__' "$LOG" 2>/dev/null; then break; fi
  sleep 2
  i=$((i + 1))
done
grep -v '__DEPLOY_DONE__' "$LOG" 2>/dev/null | tail -n 40
if grep -q '__DEPLOY_DONE__ rc=0' "$LOG" 2>/dev/null; then
  echo "DEPLOY_PI_OK"
elif grep -q '__DEPLOY_DONE__' "$LOG" 2>/dev/null; then
  echo "DEPLOY_PI_FALHOU"
  exit 7
else
  echo "DEPLOY_PI_PENDENTE (ainda rodando; acompanhe: tail -f $LOG)"
fi
"""


def wait_for_metrics(
    host: str, dry_run: bool, timeout: float = START_TIMEOUT_S
) -> bool:
    """Espera ``/metrics`` responder com ``arduino_sensors_up 1``."""
    if dry_run:
        return True
    url = f"http://{host}:9090/metrics"
    deadline = time.monotonic() + timeout
    last_error = ""
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=3) as response:
                body = response.read().decode("utf-8", "replace")
            if "arduino_sensors_up 1.0" in body or "arduino_sensors_up 1" in body:
                return True
            last_error = "arduino_sensors_up != 1"
        except (urllib.error.URLError, OSError) as exc:
            last_error = str(exc)
        time.sleep(1)
    print(f"AVISO: {url} nao confirmou o listener em {timeout:.0f}s ({last_error}).")
    return False


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--source",
        default=str(ROOT),
        help="Repositorio de origem (default: raiz do projeto).",
    )
    parser.add_argument(
        "--target", default=DEFAULT_TARGET, help="Destino SSH (user@host)."
    )
    parser.add_argument(
        "--remote-dir",
        default=DEFAULT_REMOTE_DIR,
        help="Diretorio de producao no destino.",
    )
    parser.add_argument(
        "--bin", default=DEFAULT_BIN, help="Executavel do listener no destino."
    )
    parser.add_argument(
        "--settings",
        default=None,
        help="settings.toml no destino (default: <remote-dir>/settings.toml).",
    )
    parser.add_argument(
        "--no-restart",
        action="store_true",
        help="Apenas sincroniza; nao mexe no listener.",
    )
    parser.add_argument(
        "--keep-settings",
        action="store_true",
        help="Nao sobrescreve o settings.toml do destino (preserva ajustes locais).",
    )
    parser.add_argument(
        "--pi",
        action="store_true",
        help="Reenvia o payload ao Raspberry Pi (sem regravar o sketch).",
    )
    parser.add_argument(
        "--pi-timeout",
        type=float,
        default=PI_TIMEOUT_S,
        help=f"Segundos de espera pelo deploy no Raspberry (default: {PI_TIMEOUT_S:.0f}).",
    )
    parser.add_argument(
        "--with-arduino",
        action="store_true",
        help="Com --pi, tambem regrava o sketch (exige arduino-cli no Pi).",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="Mostra os comandos sem executar."
    )
    args = parser.parse_args(argv)

    source = Path(args.source).resolve()
    if not (source / "ArduinoSensorsStream" / "__init__.py").is_file():
        print(f"ERRO: {source} nao parece ser a raiz do projeto.", file=sys.stderr)
        return 2

    remote_dir = args.remote_dir.rstrip("/")
    settings = args.settings or f"{remote_dir}/settings.toml"
    backup_dir = f"{remote_dir}/_deploy_backup/{time.strftime('%Y%m%d-%H%M%S')}"
    host = args.target.split("@")[-1]

    print(f"Origem : {source}")
    print(f"Destino: {args.target}:{remote_dir}")
    print(f"Backup : {backup_dir}")

    for command in rsync_plan(
        source, args.target, remote_dir, backup_dir, args.keep_settings
    ):
        try:
            run(command, dry_run=args.dry_run)
        except subprocess.CalledProcessError as exc:
            print(f"ERRO no rsync: {exc.stderr or exc.stdout}", file=sys.stderr)
            print(
                "Dica: o diretorio de producao precisa ser gravavel pelo usuario do deploy "
                "(sudo chown -R $USER /share/arduino-sensors-stream).",
                file=sys.stderr,
            )
            return 5

    if args.no_restart:
        print("Sincronizacao concluida (listener nao reiniciado).")
        return 0

    password_file = f"/tmp/.arduino-db-pw-{os.getpid()}"
    local_password = os.environ.get("SENSOR_DB_PASSWORD", "")
    script = restart_script(remote_dir, args.bin, settings, password_file)
    if local_password:
        print(
            "+ ssh ... 'umask 077; cat > %s'   # senha enviada por stdin"
            % password_file
        )
        script = (
            "umask 077\n"
            f"cat > {shlex.quote(password_file)}\n"
            + script
            + f"\nrm -f {shlex.quote(password_file)}\n"
        )

    result = ssh(args.target, script, dry_run=args.dry_run)
    if result.stdout:
        print(result.stdout.rstrip())
    if result.returncode != 0:
        print(
            result.stderr.rstrip() or f"ERRO: restart retornou {result.returncode}.",
            file=sys.stderr,
        )
        return result.returncode

    if not wait_for_metrics(host, args.dry_run):
        return 6

    if args.pi:
        flags = "" if args.with_arduino else " --skip-arduino"
        pi_log = f"{remote_dir}/pi-deploy.log"
        print(f"+ deploy do payload no Raspberry (limite {args.pi_timeout:.0f}s) ...")
        start = ssh(
            args.target,
            pi_deploy_script(remote_dir, args.bin, settings, flags, pi_log),
            dry_run=args.dry_run,
        )
        if start.returncode != 0:
            print(start.stderr.rstrip() or "ERRO ao iniciar o deploy do Raspberry.", file=sys.stderr)
            return start.returncode

        deploy = ssh(
            args.target,
            pi_wait_script(pi_log, args.pi_timeout),
            dry_run=args.dry_run,
            timeout=args.pi_timeout + 30.0,
        )
        if deploy.stdout:
            print(deploy.stdout.rstrip())
        if deploy.returncode != 0:
            print(
                deploy.stderr.rstrip() or "ERRO no deploy do Raspberry.",
                file=sys.stderr,
            )
            return deploy.returncode

    print("\nDeploy concluido. Verificacao:")
    print(f"  curl -s http://{host}:9090/metrics | grep arduino_sensors")
    print(
        "  curl -s --get http://127.0.0.1:9091/api/v1/query "
        "--data-urlencode 'query=arduino_sensors_readings_total'"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
