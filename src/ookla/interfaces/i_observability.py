"""
Contratos de borda do Ookla Pipeline.

ICompletionSignal — Port do sinal de conclusão do NiFi.
IMetricsEmitter   — Port de métricas e observabilidade (SMART OSS).

Estes são "Ports" na nomenclatura Hexagonal: interfaces que modelam
eventos externos ao domínio (sinal vindo do NiFi, métricas indo para
o SMART OSS) sem acoplar o domínio aos detalhes de como esses
sistemas funcionam.

Implementações previstas (Sprint 3):
    S3CompletionSignal  — verifica arquivo sentinela no S3
    SmartOssEmitter     — emite métricas/alertas para o SMART OSS
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional


# ─── Value Objects ────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class ExecutionEvent:
    """
    Registro de um evento de execução do pipeline.

    Usado pelo IMetricsEmitter para rastrear cada etapa — desde a
    leitura dos arquivos até a disponibilização no bucket — e emitir
    alertas quando necessário (ex: mudança de layout/schema).
    """
    pipeline_name: str
    task_name: str
    dataset: str
    status: str                       # SUCCESS, FAILURE, WARNING
    started_at: datetime
    finished_at: Optional[datetime] = None
    rows_processed: int = 0
    files_processed: int = 0
    message: str = ""
    metadata: Dict[str, Any] = field(default_factory=dict)

    @property
    def duration_seconds(self) -> Optional[float]:
        if self.finished_at:
            return (self.finished_at - self.started_at).total_seconds()
        return None

    @property
    def is_success(self) -> bool:
        return self.status == "SUCCESS"

    @property
    def is_failure(self) -> bool:
        return self.status == "FAILURE"


# ─── ICompletionSignal ────────────────────────────────────────────────────────

class ICompletionSignal(ABC):
    """
    Port do sinal de conclusão do NiFi.

    O NiFi deposita um arquivo sentinela no S3 após concluir a ingestão
    diária. Este Port abstrai como esse sinal é detectado — hoje é um
    arquivo S3, amanhã pode ser uma mensagem em fila ou outro mecanismo.

    Usado pela task nifi_completion_sensor na dag_ingestao_diaria.
    """

    @abstractmethod
    def is_ready(self, dataset: str, year: int, month: int) -> bool:
        """
        Verifica se o NiFi concluiu a ingestão para o dataset/período.

        Args:
            dataset: nome do dataset (ex: 'mobile_network_performance')
            year:    ano de referência (INT)
            month:   mês de referência (INT)

        Returns:
            True se o sinal de conclusão estiver presente.
        """

    @abstractmethod
    def wait_for_signal(
        self,
        dataset: str,
        year: int,
        month: int,
        timeout_seconds: int = 3600,
        poll_interval_seconds: int = 60,
    ) -> bool:
        """
        Aguarda o sinal de conclusão até o timeout.

        Returns:
            True se o sinal foi recebido dentro do timeout, False se expirou.
        """

    @abstractmethod
    def acknowledge(self, dataset: str, year: int, month: int) -> None:
        """
        Marca o sinal como processado (ex: move ou deleta o sentinela).
        Garante idempotência — execuções repetidas não reprocessam o mesmo sinal.
        """


# ─── IMetricsEmitter ──────────────────────────────────────────────────────────

class IMetricsEmitter(ABC):
    """
    Port de métricas e observabilidade para o SMART OSS.

    Registra cada etapa do pipeline — leitura, validação, transformação,
    escrita no bucket, atualização do Hive — e emite alertas quando
    eventos críticos ocorrem, como mudança de layout/schema nos arquivos.

    Exemplo de alerta configurado pelo usuário:
        "em caso de alteração de layout nos arquivos, informar"
        → emit_alert() com tipo SCHEMA_CHANGE
    """

    @abstractmethod
    def emit_event(self, event: ExecutionEvent) -> None:
        """
        Emite um evento de execução para o sistema de observabilidade.

        Registra o que aconteceu em cada etapa do pipeline — início, fim,
        volume processado e status — para rastreabilidade e auditoria.
        """

    @abstractmethod
    def emit_alert(
        self,
        alert_type: str,
        dataset: str,
        message: str,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        """
        Emite um alerta para o SMART OSS.

        Args:
            alert_type: tipo do alerta — ex: SCHEMA_CHANGE, DUPLICATE_DETECTED,
                        FILE_SIZE_EXCEEDED, INGESTION_FAILURE, PURGE_EXECUTED.
            dataset:    dataset afetado.
            message:    descrição legível do alerta.
            metadata:   dados adicionais (colunas adicionadas/removidas, contagens, etc.)
        """

    @abstractmethod
    def emit_schema_change(
        self,
        dataset: str,
        columns_added: List[str],
        columns_removed: List[str],
        columns_type_changed: List[str],
    ) -> None:
        """
        Alerta específico para mudança de layout/schema nos arquivos.

        Disparado pela ISchemaComparator quando detecta divergências
        entre o schema do arquivo recebido e o schema da tabela Hive.
        Conforme solicitado: "em caso de alteração de layout nos arquivos,
        o usuário deverá ser informado."
        """

    @abstractmethod
    def emit_pipeline_summary(
        self,
        pipeline_run_id: str,
        events: List[ExecutionEvent],
    ) -> None:
        """
        Emite um resumo consolidado ao final de uma execução completa do pipeline.
        Útil para dashboards e relatórios operacionais no SMART OSS.
        """
