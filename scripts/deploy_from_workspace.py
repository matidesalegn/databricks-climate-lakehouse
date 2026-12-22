# Databricks notebook source
# MAGIC %md
# MAGIC # Deploy this bundle from inside the workspace
# MAGIC
# MAGIC For Databricks Free Edition users without a local CLI: import the repository folder into
# MAGIC your workspace, open this notebook on serverless compute and run it. It downloads the
# MAGIC official Databricks CLI, authenticates as you through this notebook's own session (nothing
# MAGIC to paste, nothing stored) and runs `databricks bundle <command>` on a copy of the folder.
# MAGIC
# MAGIC On a laptop, use `databricks auth login` and `databricks bundle deploy` instead.

# COMMAND ----------

dbutils.widgets.dropdown("command", "validate", ["validate", "deploy", "run", "summary"])  # noqa: F821
dbutils.widgets.text("target", "dev")  # noqa: F821
dbutils.widgets.text("run_key", "ghcn_refresh")  # noqa: F821
dbutils.widgets.text("cli_version", "1.32.0")  # noqa: F821

# COMMAND ----------

import os
import platform
import shutil
import subprocess
import tempfile
import urllib.request
import zipfile
from pathlib import Path

from databricks.sdk import WorkspaceClient

command = dbutils.widgets.get("command")  # noqa: F821
target = dbutils.widgets.get("target")  # noqa: F821
version = dbutils.widgets.get("cli_version")  # noqa: F821

arch = "arm64" if platform.machine().lower() in ("aarch64", "arm64") else "amd64"
TMP = Path(tempfile.gettempdir())
cli_dir = TMP / f"databricks-cli-{version}-{arch}"
cli = cli_dir / "databricks"
if not cli.exists():
    url = f"https://github.com/databricks/cli/releases/download/v{version}/databricks_cli_{version}_linux_{arch}.zip"
    archive = TMP / "databricks-cli.zip"
    urllib.request.urlretrieve(url, archive)  # noqa: S310 (official release URL)
    with zipfile.ZipFile(archive) as z:
        z.extractall(cli_dir)
    cli.chmod(0o755)

# Bundle root = two levels above this notebook (<repo>/scripts/deploy_from_workspace).
nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()  # noqa: F821
bundle_src = Path("/Workspace" + nb_path).parent.parent
work = TMP / "bundle" / bundle_src.name
shutil.rmtree(work, ignore_errors=True)
shutil.copytree(bundle_src, work, ignore=shutil.ignore_patterns(".databricks", "__pycache__", ".pytest_cache"))
print("bundle:", bundle_src, "| cli:", version, arch)

# Authenticate the CLI as the notebook user via the SDK's own credentials (never printed).
w = WorkspaceClient()
header = w.config.authenticate()["Authorization"]
env = {**os.environ, "DATABRICKS_HOST": w.config.host, "DATABRICKS_TOKEN": header.split(" ", 1)[1],
       "DATABRICKS_CLI_DISABLE_TELEMETRY": "1"}
for k in ("DATABRICKS_CONFIG_PROFILE", "DATABRICKS_AUTH_TYPE"):
    env.pop(k, None)

args = {
    "validate": ["bundle", "validate", "-t", target],
    "deploy": ["bundle", "deploy", "-t", target, "--auto-approve"],
    "run": ["bundle", "run", dbutils.widgets.get("run_key"), "-t", target, "--no-wait"],  # noqa: F821
    "summary": ["bundle", "summary", "-t", target],
}[command]
proc = subprocess.run([str(cli), *args], cwd=work, env=env, capture_output=True, text=True)  # noqa: S603
print(proc.stdout[-20000:])
print(proc.stderr[-20000:])
assert proc.returncode == 0, f"databricks {' '.join(args)} failed with exit code {proc.returncode}"
