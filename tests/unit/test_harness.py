import json

import pytest

from sweep import last_json, limits, main, parse_stats, plan, run_env, to_mib


def test_limits_keep_resources_and_drop_secrets():
    env = {"TM_CPUS": "4", "TM_MEM": "4g", "FLINK_PARALLELISM": "2", "TASK_SLOTS": "2", "TM_REPLICAS": "2"}
    secrets = {"CLICKHOUSE_PASSWORD": "x", "CARD_HASH_KEY": "y", "GRAFANA_ADMIN_PASSWORD": "z"}
    assert limits(env | secrets) == env


@pytest.mark.parametrize(
    ("size", "mib"), [("512MiB", 512.0), ("1.5GiB", 1536.0), ("2048KiB", 2.0), ("0B", 0.0)]
)
def test_to_mib(size, mib):
    assert to_mib(size) == mib


def test_parse_docker_stats_line():
    line = json.dumps(
        {
            "Name": "fraud-taskmanager-1",
            "CPUPerc": "153.20%",
            "MemUsage": "1.2GiB / 4GiB",
            "MemPerc": "30.00%",
        }
    )
    assert parse_stats(line) == {
        "container": "fraud-taskmanager-1",
        "cpu_pct": 153.2,
        "mem_mib": 1228.8,
        "mem_pct": 30.0,
    }


def test_last_json_skips_noise_and_takes_the_last_match():
    out = 'Container fraud-kafka-1 Running\n{"sent": 5}\nnot json\n{"done": true, "sent": 9}\n{"x": 1}\n'
    assert last_json(out, "done") == {"done": True, "sent": 9}
    assert last_json("nothing here", "done") == {}


@pytest.mark.parametrize("path", ["/etc/hosts", "data/raw/does-not-exist.csv"])
def test_data_file_must_exist_under_data(path):
    # Rejected before any docker call: the generator only sees files under ./data.
    with pytest.raises(SystemExit):
        main(["--data-file", path])


def test_plan_continues_offsets_and_flags_short_steps():
    steps = plan([1000, 10000], 60, data_rows=500_000)
    assert steps[0] == {"rate": 1000, "skip": 0, "rows": 60_000, "short_s": 0}
    assert steps[1] == {"rate": 10000, "skip": 60_000, "rows": 440_000, "short_s": 16}


def test_dry_run_prints_plan_without_docker(capsys):
    assert (
        main(
            [
                "--dry-run",
                "--rates",
                "100,200",
                "--step-seconds",
                "2",
                "--data-file",
                "data/sample/sparkov_sample.csv",
            ]
        )
        == 0
    )
    out = capsys.readouterr().out
    assert "1,000 rows" in out and "skip       200" in out


def test_run_env_shell_overrides_resource_settings_only(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text("FLINK_PARALLELISM=1\nTM_MEM=2500m\nKAFKA_BOOTSTRAP=from-file\n")
    monkeypatch.setenv("FLINK_PARALLELISM", "3")
    monkeypatch.setenv("TM_REPLICAS", "3")
    monkeypatch.setenv("KAFKA_BOOTSTRAP", "from-shell")
    env = run_env(env_file)
    assert env["FLINK_PARALLELISM"] == "3" and env["TM_REPLICAS"] == "3" and env["TM_MEM"] == "2500m"
    assert env["KAFKA_BOOTSTRAP"] == "from-file"
