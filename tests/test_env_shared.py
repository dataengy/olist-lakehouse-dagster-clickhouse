"""`just env-shared`: .env gets the shared-infra values and loses nothing else."""

import runpy
import stat
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
main = runpy.run_path(str(ROOT / "scripts" / "env-shared.py"))["main"]

CONFIG = "# ports\nSHARED_NETWORK=net\nSHARED_PG_PORT=1111\nSHARED_CH_HTTP_PORT=2222\n"
SECRETS = r"""SHARED_PG_HOST=pg
SHARED_PG_DB=proj
SHARED_PG_USER=proj
SHARED_PG_PASSWORD=pg\1=secret
SHARED_PG_URL=postgresql://proj:x@pg:5432/proj
SHARED_CH_DB=proj
SHARED_CH_USER=proj
SHARED_CH_PASSWORD=ch-secret
SHARED_CH_HTTP_URL=http://ch:8123
"""


def values(path: Path) -> dict[str, str]:
    lines = path.read_text(encoding="utf-8").splitlines()
    return dict(line.split("=", 1) for line in lines if line and not line.startswith("#"))


def test_template_becomes_the_shared_variant(tmp_path, capsys):
    (tmp_path / "secrets").mkdir()
    (tmp_path / "config.env").write_text(CONFIG)
    (tmp_path / "secrets" / "proj.env").write_text(SECRETS)
    env = tmp_path / ".env"
    template = (ROOT / ".env.template").read_text(encoding="utf-8")
    env.write_text(template, encoding="utf-8")

    main(str(env), str(tmp_path), "proj")
    first = env.read_text(encoding="utf-8")
    result = values(env)
    assert result["COMPOSE_PROFILES"] == "cdc,bi"
    assert (result["CLICKHOUSE_INTERNAL_HOST"], result["CLICKHOUSE_INTERNAL_HTTP_PORT"]) == ("ch", "8123")
    assert result["POSTGRES_PASSWORD"] == r"pg\1=secret"
    assert (result["POSTGRES_PORT"], result["POSTGRES_INTERNAL_PORT"]) == ("1111", "5432")
    assert {result[k] for k in ("OLIST_RAW_SCHEMA", "OLIST_CDC_SCHEMA", "CLICKHOUSE_DATABASE")} == {"proj"}
    # only SHARED_NETWORK is new; comments, order and the other keys stay
    assert [line.split("=")[0] for line in first.splitlines()] == [
        *(line.split("=")[0] for line in template.splitlines()), "SHARED_NETWORK"
    ]  # fmt: skip
    assert result["REDPANDA_IMAGE"] in template

    main(str(env), str(tmp_path), "proj")
    assert env.read_text(encoding="utf-8") == first  # a second run changes nothing
    backup = tmp_path / ".env.before-shared"
    assert backup.read_text(encoding="utf-8") == template  # and keeps the first copy
    assert {stat.S_IMODE(p.stat().st_mode) for p in (env, backup)} == {0o600}
    assert "secret" not in capsys.readouterr().out
