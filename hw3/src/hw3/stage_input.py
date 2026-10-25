"""Стадия stage_input: проверка хеша входа и точная копия в S3."""
from __future__ import annotations

from hw3.common import (
    BUCKET, RunContext, StageError, delete_prefix, resolve_input, s3_client, sha256_file,
)


def run(ctx: RunContext) -> None:
    client = s3_client()
    source = resolve_input(ctx.request)
    actual = sha256_file(source)
    if actual != ctx.request["input_sha256"]:
        raise StageError(
            "INPUT_HASH_MISMATCH",
            f"SHA-256 входа {actual[:12]}… не совпадает с запросом {ctx.request['input_sha256'][:12]}…",
        )
    # Повтор стадии заменяет результат: сначала убираем прежнее содержимое input/
    # и следы прошлых отказов этого исполнения, затем пишем заново.
    delete_prefix(client, ctx.prefix + "errors/")
    client.delete_object(Bucket=BUCKET, Key=ctx.prefix + "result.json")  # повтор делает прежний ready недействительным
    delete_prefix(client, ctx.prefix + "input/")
    data_key = ctx.prefix + "input/input.csv.gz"
    client.upload_file(str(source), BUCKET, data_key)
    # Запрос сохраняется теми же байтами, что получены от курса.
    client.put_object(
        Bucket=BUCKET, Key=ctx.prefix + "input/request.json", Body=ctx.request_bytes,
        ContentType="application/json",
    )
    head = client.head_object(Bucket=BUCKET, Key=data_key)
    if head["ContentLength"] != source.stat().st_size:
        raise RuntimeError("размер копии входа в S3 не совпадает с исходным")
    print(f"s3://{BUCKET}/{data_key}: {head['ContentLength']} байт, sha256 {actual}")
