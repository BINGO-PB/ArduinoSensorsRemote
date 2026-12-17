"""Testes do utilitario de deploy para o host de producao.

O script de restart roda em outra maquina, com um processo pesado (listener TCP
mais PostgreSQL) e uma senha no ambiente; por isso vale checar o que ele faz
**antes** de executar em producao:

* a sintaxe do bash gerado;
* que a senha do banco e resolvida **antes** de encerrar o listener antigo
  (senao encerrar sem conseguir subir de novo deixa a coleta parada);
* que o ``rsync`` preserva ``data/``, ``out/`` e ``build/`` de producao.
"""

from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))

import deploy_prod

BASH = shutil.which("bash")
needs_bash = pytest.mark.skipif(BASH is None, reason="bash nao disponivel neste host")


def generated_script() -> str:
    return deploy_prod.restart_script(
        "/srv/app",
        "/opt/env/bin/arduino-sensors-stream",
        "/srv/app/settings.toml",
        "/tmp/pw",
    )


@needs_bash
def test_restart_script_has_valid_syntax(tmp_path: Path) -> None:
    target = tmp_path / "restart.sh"
    target.write_text(generated_script(), encoding="utf-8", newline="\n")

    result = subprocess.run(
        [BASH, "-n", str(target)], capture_output=True, text=True, timeout=60
    )

    assert result.returncode == 0, result.stderr


def test_password_is_resolved_before_stopping_the_old_listener() -> None:
    script = generated_script()

    assert script.index("SENSOR_DB_PASSWORD") < script.index("kill -TERM")
    assert "exit 3" in script


def test_listener_is_started_with_the_settings_file() -> None:
    script = generated_script()

    assert "--config" in script
    assert "nohup" in script
    assert 'SENSOR_DB_PASSWORD="$DB_PW"' in script


def test_restart_script_prefers_the_systemd_unit() -> None:
    script = generated_script()

    assert "SYSTEMD_UNIT=arduino-sensors-listener" in script
    assert 'systemctl --user cat "$SYSTEMD_UNIT"' in script
    assert 'systemctl --user restart "$SYSTEMD_UNIT"' in script


def test_rsync_keeps_production_data_directories() -> None:
    source = ROOT
    commands = deploy_prod.rsync_plan(
        source, "user@host", "/srv/app", "/srv/app/_deploy_backup/x"
    )
    flattened = " ".join(" ".join(command) for command in commands)

    assert "--exclude=data" in flattened
    assert "--exclude=out" in flattened
    assert "--backup" in flattened
    assert "ArduinoSensorsStream/" in flattened


def test_rsync_plan_skips_missing_paths(tmp_path: Path) -> None:
    (tmp_path / "ArduinoSensorsStream").mkdir()

    commands = deploy_prod.rsync_plan(tmp_path, "user@host", "/srv/app", "/srv/app/bk")

    assert len(commands) == 1
    assert commands[0][-1] == "user@host:/srv/app/ArduinoSensorsStream/"


def test_keep_settings_does_not_overwrite_production_configuration(
    tmp_path: Path,
) -> None:
    """Producao pode ter chave SSH e IPs locais que o deploy nao deve perder."""
    (tmp_path / "ArduinoSensorsStream").mkdir()
    (tmp_path / "settings.toml").write_text("[metrics]\n", encoding="utf-8")

    commands = deploy_prod.rsync_plan(
        tmp_path, "user@host", "/srv/app", "/srv/app/bk", keep_settings=True
    )

    assert len(commands) == 1  # so o diretorio de codigo; nenhum arquivo solto
    assert not any("settings.toml" in part for command in commands for part in command)


class TestRaspberryDeploySteps:
    """O deploy do Pi ja terminou com o processo do host preso no canal SSH."""

    def script(self) -> str:
        return deploy_prod.pi_deploy_script(
            "/srv/app",
            "/opt/env/bin/arduino-sensors-stream",
            "/srv/app/settings.toml",
            " --skip-arduino",
            "/srv/app/pi.log",
        )

    def test_payload_deploy_is_detached_with_setsid(self) -> None:
        script = self.script()

        assert "setsid" in script
        assert "< /dev/null" in script  # nao herda o stdin do canal
        assert "--skip-arduino" in script

    def test_completion_is_recorded_in_the_log(self) -> None:
        """O marcador sobrevive a queda do canal e permite reconsultar depois."""
        assert "__DEPLOY_DONE__ rc=$?" in self.script()

    def test_wait_reports_failure_and_pending_states(self) -> None:
        wait = deploy_prod.pi_wait_script("/srv/app/pi.log", 60.0)

        assert "DEPLOY_PI_OK" in wait
        assert "DEPLOY_PI_FALHOU" in wait
        assert "DEPLOY_PI_PENDENTE" in wait
        assert "sleep 2" in wait

    @needs_bash
    def test_scripts_have_valid_syntax(self, tmp_path: Path) -> None:
        for name, script in (
            ("start.sh", self.script()),
            ("wait.sh", deploy_prod.pi_wait_script("/srv/app/pi.log", 60.0)),
        ):
            target = tmp_path / name
            target.write_text(script, encoding="utf-8", newline="\n")
            result = subprocess.run(
                [BASH, "-n", str(target)], capture_output=True, text=True, timeout=60
            )
            assert result.returncode == 0, f"{name}: {result.stderr}"
