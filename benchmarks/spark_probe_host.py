"""Run the finite Spark probe without depending on a host benchmarks bind mount."""
import json
import subprocess
import time
from pathlib import Path

from benchmarks.ingestion_common import write_json


def compose_command(compose_file, project, env_file=None):
    if not project:
        raise ValueError("An explicit isolated Compose project is required")
    command = ["docker", "compose", "--file", str(Path(compose_file).resolve()),
               "--project-name", project]
    if env_file is not None:
        command += ["--env-file", str(Path(env_file).resolve())]
    return command


def compose_run(compose, *args, timeout=60, check=True):
    return subprocess.run([*compose, *args], text=True, capture_output=True,
                          timeout=timeout, check=check)


class SparkProbe:
    def __init__(self, compose, manifest, output, *, workers=2):
        self.compose, self.manifest, self.output = compose, manifest, Path(output)
        self.remote = "/tmp/clickflow-probe-" + manifest["run_id"]
        self.workers = workers
        self.process = None
        self.log = None
        self.result = None
        self.lifetime_seconds = manifest["timeout"] + 180

    def start(self):
        from benchmarks.spark_ingestion_probe import validate_manifest
        from benchmarks.remote_lifetime import remote_lifetime_command

        validate_manifest(self.manifest)
        self.output.mkdir(parents=True, exist_ok=True)
        manifest_path = self.output / "manifest.json"
        write_json(manifest_path, self.manifest)
        compose_run(self.compose, "exec", "-T", "spark-master", "python3", "-c",
            f"from pathlib import Path;Path('{self.remote}/benchmarks').mkdir(parents=True)")
        for name in ("__init__.py", "ingestion_common.py", "spark_ingestion_probe.py"):
            compose_run(self.compose, "cp", str(Path(__file__).parent / name),
                        f"spark-master:{self.remote}/benchmarks/{name}")
        compose_run(self.compose, "cp", str(manifest_path), f"spark-master:{self.remote}/manifest.json")
        submit = ["/opt/spark/bin/spark-submit", "--master", "spark://spark-master:7077",
            "--conf", f"spark.cores.max={self.workers * 2}",
            "--conf", "spark.sql.streaming.stopTimeout=30000",
            "--conf", f"spark.sql.shuffle.partitions={self.manifest.get('partitions', 6)}",
            f"{self.remote}/benchmarks/spark_ingestion_probe.py",
            "--manifest", f"{self.remote}/manifest.json", "--result", f"{self.remote}/result.json",
            "--ready", f"{self.remote}/ready", "--cancel", f"{self.remote}/cancel"]
        command = [*self.compose, "exec", "-T", "-e", f"PYTHONPATH={self.remote}:/opt/app",
                   "spark-master", *remote_lifetime_command(self.remote, self.lifetime_seconds, submit)]
        write_json(self.output / "spark-command.json", command)
        self.log = (self.output / "spark-driver.log").open("w", encoding="utf-8")
        self.process = subprocess.Popen(command, stdout=self.log, stderr=subprocess.STDOUT)
        return self

    def wait_ready(self, timeout=180):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError("Spark driver exited before query readiness; inspect spark-driver.log")
            ready = compose_run(self.compose, "exec", "-T", "spark-master", "python3", "-c",
                f"from pathlib import Path;raise SystemExit(0 if Path('{self.remote}/ready').exists() else 1)",
                timeout=15, check=False)
            if ready.returncode == 0:
                return
            time.sleep(1)
        raise TimeoutError("Spark query did not become ready")

    def finish(self, timeout=None):
        code = self.process.wait(timeout=timeout or self.lifetime_seconds + 30)
        self.log.close()
        result_path = self.output / "bronze.json"
        compose_run(self.compose, "cp", f"spark-master:{self.remote}/result.json", str(result_path))
        self.result = json.loads(result_path.read_text(encoding="utf-8"))
        if code != 0 or self.result["status"] != "passed":
            raise RuntimeError(f"Spark probe failed: {self.result}")
        return self.result

    def close(self):
        if self.process is not None and self.process.poll() is None:
            try:
                compose_run(self.compose, "exec", "-T", "spark-master", "python3", "-c",
                    f"from pathlib import Path;Path('{self.remote}/cancel').touch()", timeout=15)
                self.process.wait(timeout=15)
            except (subprocess.TimeoutExpired, subprocess.CalledProcessError):
                from benchmarks.remote_lifetime import signal_guard

                signal_guard(self.compose, self.remote)
                try:
                    self.process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    signal_guard(self.compose, self.remote, force=True)
                    self.process.wait(timeout=15)
        if self.log is not None:
            self.log.close()
