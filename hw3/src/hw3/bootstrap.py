"""Разовая подготовка среды: бакет `hw3` (запускается из airflow-init, идемпотентно)."""
from hw3.common import BUCKET, ensure_bucket, s3_client


def main() -> None:
    ensure_bucket(s3_client())
    print(f"bucket {BUCKET} готов")


if __name__ == "__main__":
    main()
