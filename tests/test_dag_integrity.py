"""Static checks on the Airflow DAG (dags/finance_pipeline_dag.py).

The DAG file is parsed, not imported, so these tests run in CI where Airflow is
not installed. They guard the design decisions that earlier failures taught us:
the task order, the serverless job format, the retry policy and the absence of
hard-coded credentials.
"""

import ast
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DAG_FILE = ROOT / "dags" / "finance_pipeline_dag.py"
DASHBOARD_FILE = ROOT / "dashboard" / "app.py"

EXPECTED_CHAIN = [
    "fetch_and_upload_raw_data",
    "validate_raw_landing",
    "bronze_load",
    "bronze_to_silver",
    "silver_to_gold",
    "freshness_gate",
    "notify_success",
]
DATABRICKS_TASKS = ["bronze_load", "bronze_to_silver", "silver_to_gold"]
CLUSTER_KEYS = {"new_cluster", "existing_cluster_id", "job_cluster_key"}


@pytest.fixture(scope="module")
def source():
    return DAG_FILE.read_text(encoding="utf-8")


@pytest.fixture(scope="module")
def tree(source):
    return ast.parse(source)


# ---------------------------------------------------------------------------
# Helpers for reading the syntax tree
# ---------------------------------------------------------------------------

def keyword(call, name):
    for item in call.keywords:
        if item.arg == name:
            return item.value
    return None


def literal(node):
    return None if node is None else ast.literal_eval(node)


def task_calls(tree):
    """Maps each task_id to the operator call that defines it."""
    found = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            task_id = keyword(node, "task_id")
            if isinstance(task_id, ast.Constant):
                found[task_id.value] = node
    return found


def variable_task_ids(tree):
    """Maps variable names (bronze_task) to their task_id ('bronze_load')."""
    names = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call):
            task_id = keyword(node.value, "task_id")
            target = node.targets[0]
            if isinstance(task_id, ast.Constant) and isinstance(target, ast.Name):
                names[target.id] = task_id.value
    return names


def flatten_chain(node):
    """Turns `a >> b >> c` into ['a', 'b', 'c']."""
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.RShift):
        return flatten_chain(node.left) + flatten_chain(node.right)
    return [node.id] if isinstance(node, ast.Name) else []


def dependency_chains(tree):
    return [
        flatten_chain(node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Expr)
        and isinstance(node.value, ast.BinOp)
        and isinstance(node.value.op, ast.RShift)
    ]


# ---------------------------------------------------------------------------
# Structure
# ---------------------------------------------------------------------------

def test_dag_defines_exactly_the_documented_tasks(tree):
    assert set(task_calls(tree)) == set(EXPECTED_CHAIN)


def test_tasks_run_in_the_documented_order(tree):
    chains = dependency_chains(tree)
    assert len(chains) == 1, "expected a single dependency chain"
    ids = variable_task_ids(tree)
    assert [ids[name] for name in chains[0]] == EXPECTED_CHAIN


def test_dag_runs_daily_without_catchup(tree):
    dag_call = next(
        node for node in ast.walk(tree)
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "DAG"
    )
    assert literal(keyword(dag_call, "dag_id")) == "finance_pipeline_dag"
    assert literal(keyword(dag_call, "schedule_interval")) == "@daily"
    assert literal(keyword(dag_call, "catchup")) is False


def test_retry_policy_matches_the_design(tree):
    calls = task_calls(tree)
    fetch = calls["fetch_and_upload_raw_data"]
    assert literal(keyword(fetch, "retries")) == 3
    assert literal(keyword(fetch, "retry_exponential_backoff")) is True
    for task_id in DATABRICKS_TASKS:
        assert literal(keyword(calls[task_id], "retries")) == 2
    assert literal(keyword(calls["freshness_gate"], "retries")) == 0


# ---------------------------------------------------------------------------
# Databricks job submission (Free Edition is serverless-only)
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("task_id", DATABRICKS_TASKS)
def test_databricks_tasks_use_the_tasks_array_with_no_cluster(tree, task_id):
    call = task_calls(tree)[task_id]
    assert keyword(call, "notebook_task") is None, "the legacy format needs a cluster"
    for name in CLUSTER_KEYS:
        assert keyword(call, name) is None

    tasks = keyword(call, "tasks")
    assert isinstance(tasks, ast.List) and len(tasks.elts) == 1
    entry = tasks.elts[0]
    assert isinstance(entry, ast.Dict)
    pairs = {
        key.value: value
        for key, value in zip(entry.keys, entry.values)
        if isinstance(key, ast.Constant)
    }
    assert literal(pairs["task_key"]) == task_id
    assert "notebook_task" in pairs
    assert not CLUSTER_KEYS & set(pairs)


def test_bronze_gets_its_batch_id_from_the_fetch_task(source):
    assert re.search(r"xcom_push\(\s*key=['\"]batch_id['\"]", source)
    assert re.search(
        r"xcom_pull\(\s*task_ids=['\"]fetch_and_upload_raw_data['\"],\s*key=['\"]batch_id['\"]",
        source,
    )


# ---------------------------------------------------------------------------
# Secrets and shared settings
# ---------------------------------------------------------------------------

def test_no_credentials_in_the_dag_file(source):
    assert not re.search(r"dapi[0-9a-f]{16,}", source)
    assert "hooks.slack.com" not in source
    assert "SLACK_WEBHOOK_URL" in source  # only the variable name, read from the environment


def staleness_limit(path):
    match = re.search(r"MAX_STALENESS_DAYS\s*=\s*(\d+)", path.read_text(encoding="utf-8"))
    assert match, f"MAX_STALENESS_DAYS not found in {path.name}"
    return int(match.group(1))


def test_dashboard_and_freshness_gate_share_the_same_limit():
    assert staleness_limit(DAG_FILE) == staleness_limit(DASHBOARD_FILE)


def test_staleness_limit_matches_the_documentation():
    # The README and data dictionary both say 5 days. Update them if this changes.
    assert staleness_limit(DAG_FILE) == 5