"""Применение комплекта в ОТДЕЛЬНОМ процессе.

Самодостаточный скрипт: только joblib, pandas и pyarrow. Без пакета hw3, S3, MLflow и CSV:
комплект должен работать как артефакт, а не как приложение к коду решения.
"""
import argparse
import json


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bundle", required=True)
    parser.add_argument("--features", required=True, help="Parquet с тремя float64-признаками")
    parser.add_argument("--output", required=True)
    args = parser.parse_args()

    import joblib
    import pandas as pd

    with open(f"{args.bundle}/schema.json", encoding="utf-8") as stream:
        schema = json.load(stream)
    names = [feature["name"] for feature in schema["features"]]  # порядок признаков задаёт схема
    frame = pd.read_parquet(args.features)[names].astype("float64")
    if frame.empty:
        probabilities = []
    else:
        model = joblib.load(f"{args.bundle}/pipeline.joblib")
        column = list(model.classes_).index(schema["positive_class"])
        probabilities = [float(v) for v in model.predict_proba(frame)[:, column]]
    with open(args.output, "w", encoding="utf-8") as stream:
        json.dump({"probabilities": probabilities}, stream, allow_nan=False)


if __name__ == "__main__":
    main()
