"""
IStorageClient — Interface de acesso ao armazenamento de objetos (S3 / MinIO).

Abstrai completamente o provedor de storage por trás de uma API simples e
genérica. A lógica de negócio nunca depende de boto3, s3fs ou qualquer
biblioteca concreta — apenas desta interface.

Implementações previstas:
    MinioStorageClient  — para ambiente local Docker (MinIO)
    (mesmo código funciona com S3 real mudando apenas as variáveis de ambiente)
"""
from abc import ABC, abstractmethod
from typing import List


class IStorageClient(ABC):
    """Contrato de acesso ao armazenamento de objetos."""

    @abstractmethod
    def list_files(self, prefix: str) -> List[str]:
        """
        Lista os caminhos de todos os objetos com o prefixo dado.

        Args:
            prefix: prefixo S3/MinIO (ex: "raw/dataset_a/")

        Returns:
            Lista de caminhos completos dos objetos encontrados.
        """

    @abstractmethod
    def file_exists(self, path: str) -> bool:
        """
        Verifica se um objeto existe no storage.

        Args:
            path: caminho completo do objeto (sem o nome do bucket)

        Returns:
            True se o objeto existe, False caso contrário.
        """

    @abstractmethod
    def delete_file(self, path: str) -> None:
        """
        Remove um objeto do storage.

        Args:
            path: caminho completo do objeto a ser removido.
        """

    @abstractmethod
    def delete_prefix(self, prefix: str) -> int:
        """
        Remove todos os objetos que começam com o prefixo dado.

        Args:
            prefix: prefixo dos objetos a serem removidos.

        Returns:
            Número de objetos removidos.
        """

    @abstractmethod
    def upload_file(self, local_path: str, remote_path: str) -> None:
        """
        Faz upload de um arquivo local para o storage.

        Args:
            local_path:  caminho do arquivo na máquina local.
            remote_path: caminho de destino no storage.
        """
