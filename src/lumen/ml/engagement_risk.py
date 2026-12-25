"""Engagement risk model: predicts whether an engagement will overrun budgeted hours by > 15%.

Features come from Gold (point-in-time correct). Tracked in MLflow and registered in Unity Catalog with
champion/challenger aliases.
"""
from __future__ import annotations

import mlflow
import pandas as pd
from mlflow.models import infer_signature
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.model_selection import train_test_split

FEATURES = ["total_hours", "entries", "budget_fee", "risk_rating", "regulated", "fee_per_hour", "is_mega_client"]


def build_features(spark, cfg) -> pd.DataFrame:
    return spark.sql(f"""
      SELECT s.engagement_id, s.total_hours, s.entries, s.budget_fee, c.risk_rating,
             CAST(c.regulated_issuer_flag = 'Y' AS INT) AS regulated,
             s.budget_fee / nullif(s.total_hours, 0) AS fee_per_hour,
             CAST(s.entries > 500 AS INT) AS is_mega_client,
             CAST(s.total_std_cost > 1.15 * s.fee_amount AS INT) AS label
      FROM {cfg.fq('gold', 'fact_engagement_snapshot')} s
      JOIN {cfg.fq('silver', 'dim_client')} c ON c.client_id = s.client_id AND c.is_current
      WHERE s.total_hours IS NOT NULL""").toPandas()


def train(pdf: pd.DataFrame, model_name: str, experiment: str) -> dict:
    mlflow.set_registry_uri("databricks-uc")
    mlflow.set_experiment(experiment)
    X, y = pdf[FEATURES].fillna(0), pdf["label"]
    Xtr, Xte, ytr, yte = train_test_split(X, y, test_size=0.2, random_state=7, stratify=y)
    with mlflow.start_run(run_name="engagement_risk_hgb") as run:
        params = {"max_depth": 6, "learning_rate": 0.08, "max_iter": 300}
        model = HistGradientBoostingClassifier(**params).fit(Xtr, ytr)
        p = model.predict_proba(Xte)[:, 1]
        metrics = {"roc_auc": roc_auc_score(yte, p), "pr_auc": average_precision_score(yte, p), "positive_rate": float(y.mean())}
        mlflow.log_params(params)
        mlflow.log_metrics(metrics)
        mlflow.sklearn.log_model(model, name="model", signature=infer_signature(Xte, p),
                                 input_example=Xte.head(5), registered_model_name=model_name)
    client = mlflow.MlflowClient()
    latest = max(int(v.version) for v in client.search_model_versions(f"name='{model_name}'"))
    client.set_registered_model_alias(model_name, "challenger", latest)
    return {"run_id": run.info.run_id, "version": latest, **metrics}


def promote_if_better(model_name: str, metric: str = "pr_auc") -> str:
    """Champion/challenger gate: promote only if the challenger beats the champion on the holdout metric."""
    c = mlflow.MlflowClient()
    ch = c.get_model_version_by_alias(model_name, "challenger")
    try:
        champ = c.get_model_version_by_alias(model_name, "champion")
    except Exception:  # noqa: BLE001
        c.set_registered_model_alias(model_name, "champion", ch.version)
        return "promoted (no champion)"
    m = lambda v: c.get_run(v.run_id).data.metrics[metric]  # noqa: E731
    if m(ch) > m(champ):
        c.set_registered_model_alias(model_name, "champion", ch.version)
        return f"promoted v{ch.version}"
    return f"kept champion v{champ.version}"
