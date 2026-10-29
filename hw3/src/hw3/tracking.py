"""MLflow: один parent run на исполнение, child run на кандидата.

Повтор стадии возобновляет те же run ID (поиск по тегам) и заменяет артефакты.
"""
from __future__ import annotations

import os
import time

from hw3.common import CONTRACT_VERSION, RunContext

EXPERIMENT = "hw3"


class Tracker:
    def __init__(self, ctx: RunContext):
        from mlflow import MlflowClient

        self.client = MlflowClient(tracking_uri=os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
        self.ctx = ctx
        existing = self.client.get_experiment_by_name(EXPERIMENT)
        self.experiment_id = existing.experiment_id if existing else self.client.create_experiment(EXPERIMENT)

    def base_tags(self) -> dict:
        request = self.ctx.request
        return {
            "contract_version": CONTRACT_VERSION,
            "execution_id": request["execution_id"],
            "submission_sha": request["submission_sha"],
            "dataset_version": request["dataset_version"],
            "input_sha256": request["input_sha256"],
            "seed": "2026",
        }

    def _find_or_create(self, filter_string: str, tags: dict, name: str) -> str:
        runs = self.client.search_runs([self.experiment_id], filter_string, max_results=10)
        if len(runs) > 1:
            raise RuntimeError(f"в MLflow несколько run по условию: {filter_string}")
        if runs:
            run_id = runs[0].info.run_id
            # Логировать можно только в активный run: возобновляем.
            self.client.update_run(run_id, status="RUNNING")
            self.client.log_batch(run_id, tags=self._tags(tags))
            return run_id
        run = self.client.create_run(self.experiment_id, tags={**tags, "mlflow.runName": name})
        return run.info.run_id

    @staticmethod
    def _tags(tags: dict):
        from mlflow.entities import RunTag

        return [RunTag(k, str(v)) for k, v in tags.items()]

    def parent(self) -> str:
        tags = {**self.base_tags(), "role": "parent"}
        condition = " and ".join(
            f"tags.{k} = '{tags[k]}'" for k in ("contract_version", "execution_id", "submission_sha", "role")
        )
        return self._find_or_create(condition, tags, f"hw3-{self.ctx.execution_id}")

    def child(self, parent_id: str, experiment_id: str, family: str) -> str:
        tags = {**self.base_tags(), "role": "child", "parent_run_id": parent_id,
                "mlflow.parentRunId": parent_id, "experiment_id": experiment_id, "family": family}
        condition = (f"tags.role = 'child' and tags.parent_run_id = '{parent_id}' "
                     f"and tags.experiment_id = '{experiment_id}'")
        return self._find_or_create(condition, tags, experiment_id)

    def log(self, run_id: str, params: dict | None = None, metrics: dict | None = None) -> None:
        from mlflow.entities import Metric, Param

        now = int(time.time() * 1000)
        metric_list = [Metric(k, float(v), now, 0) for k, v in (metrics or {}).items()]
        param_list = [Param(str(k), str(v)) for k, v in (params or {}).items()]
        # MLflow принимает не более 100 параметров за один log_batch: отправляем порциями.
        chunks = [param_list[i:i + 80] for i in range(0, len(param_list), 80)] or [[]]
        for index, chunk in enumerate(chunks):
            self.client.log_batch(run_id, metrics=metric_list if index == 0 else [], params=chunk)

    def artifact(self, run_id: str, path, artifact_path: str | None = None) -> None:
        self.client.log_artifact(run_id, str(path), artifact_path)

    def artifacts(self, run_id: str, directory, artifact_path: str) -> None:
        self.client.log_artifacts(run_id, str(directory), artifact_path)

    def finish(self, run_id: str) -> None:
        self.client.set_terminated(run_id, "FINISHED")
