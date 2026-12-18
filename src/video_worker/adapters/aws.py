"""Criação dos clientes boto3. Credenciais vêm da cadeia padrão (Pod Identity no EKS)."""

from typing import TYPE_CHECKING

import boto3
from botocore.config import Config

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient


def cliente_sqs(regiao: str, espera_long_polling_s: int) -> SQSClient:
    config = Config(
        region_name=regiao,
        connect_timeout=5,
        # Maior que o WaitTimeSeconds, senão o long polling estoura o timeout de leitura.
        read_timeout=espera_long_polling_s + 10,
        retries={"mode": "standard", "max_attempts": 3},
    )
    return boto3.client("sqs", config=config)


def cliente_s3(regiao: str) -> S3Client:
    config = Config(
        region_name=regiao,
        connect_timeout=5,
        read_timeout=60,
        retries={"mode": "standard", "max_attempts": 3},
    )
    return boto3.client("s3", config=config)
