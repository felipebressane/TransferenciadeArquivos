"""
MinioStorageClient — Implementação de IStorageClient para MinIO / Amazon S3.

Usa boto3 por baixo dos panos. Troca de MinIO (DEV local) para S3 real
(PRD) exige apenas mudar as variáveis de ambiente — o código não muda.

Variáveis de ambiente lidas via OoklaPipelineConfig:
    OOKLA_S3_BUCKET       — nome do bucket
    OOKLA_S3_ACCESS_KEY   — chave de acesso
    OOKLA_S3_SECRET_KEY   — chave secreta
    OOKLA_S3_ENDPOINT     — endpoint (vazio = AWS real; preenchido = MinIO)
    OOKLA_S3_REGION       — região
"""
from __future__ import annotations

from typing import List

try:
    import boto3
    from botocore.exceptions import ClientError
    BOTO3_AVAILABLE = True
except ImportError:
    BOTO3_AVAILABLE = False

from ookla.config.sub_configs import S3Config
from ookla.interfaces.i_storage_client import IStorageClient


class MinioStorageClient(IStorageClient):
    """
    Implementação concreta de IStorageClient para MinIO / Amazon S3.

    Pode ser usada tanto em ambiente local (MinIO via Docker Compose)
    quanto em produção (S3 real) — apenas as variáveis de ambiente mudam.
    """

    def __init__(self, config: S3Config) -> None:
        if not BOTO3_AVAILABLE:
            raise ImportError(
                "boto3 não está instalado. "
                "Execute: pip install boto3"
            )
        self._config = config
        self._client = self._build_client()
        self._bucket = config.bucket_name

    def _build_client(self):
        """Constrói o cliente boto3 com as configurações do S3Config."""
        kwargs = {
            "aws_access_key_id": self._config.access_key,
            "aws_secret_access_key": self._config.secret_key,
            "region_name": self._config.region,
        }
        if self._config.endpoint_url:
            kwargs["endpoint_url"] = self._config.endpoint_url
        return boto3.client("s3", **kwargs)

    def list_files(self, prefix: str) -> List[str]:
        """Lista objetos no bucket com o prefixo dado."""
        paginator = self._client.get_paginator("list_objects_v2")
        pages = paginator.paginate(Bucket=self._bucket, Prefix=prefix)
        paths = []
        for page in pages:
            for obj in page.get("Contents", []):
                paths.append(obj["Key"])
        return paths

    def file_exists(self, path: str) -> bool:
        """Verifica se um objeto existe."""
        try:
            self._client.head_object(Bucket=self._bucket, Key=path)
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] == "404":
                return False
            raise

    def delete_file(self, path: str) -> None:
        """Remove um objeto."""
        self._client.delete_object(Bucket=self._bucket, Key=path)

    def delete_prefix(self, prefix: str) -> int:
        """Remove todos os objetos com o prefixo dado. Retorna o total removido."""
        keys = self.list_files(prefix)
        if not keys:
            return 0
        # boto3 aceita até 1000 objetos por chamada delete_objects
        removed = 0
        batch_size = 1000
        for i in range(0, len(keys), batch_size):
            batch = [{"Key": k} for k in keys[i:i + batch_size]]
            self._client.delete_objects(
                Bucket=self._bucket,
                Delete={"Objects": batch},
            )
            removed += len(batch)
        return removed

    def upload_file(self, local_path: str, remote_path: str) -> None:
        """Faz upload de um arquivo local para o bucket."""
        self._client.upload_file(local_path, self._bucket, remote_path)
