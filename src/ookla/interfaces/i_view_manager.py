"""
IViewManager — Interface de gerenciamento de views Trino.

Opção A adotada: o processo grava todos os campos no bucket (processed/);
a camada de views é o ponto único de máscara/filtro LGPD e de tipagem
(CAST VARCHAR → numérico/data) antes da exposição ao Denodo/BI.

Naming padrão das views: hive.default.<base>_view
(derivado do único caso real existente em PROD: android_modern_chipsets_view)

Posição no pipeline:
    IDataWriter.write_partitioned() → bucket processed/
    → IViewManager.create_or_replace_view() → hive.default.<base>_view
    → Trino / Denodo / BI (consumidores)

Implementações previstas:
    TrinoViewManager — Sprint 3
"""
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Dict, List, Optional


@dataclass(frozen=True)
class ViewDefinition:
    """
    Definição de uma view Trino — imutável.

    Attributes:
        base_name:        nome da base (ex: 'android_modern_chipsets')
        view_name:        nome completo da view (ex: 'hive.default.android_modern_chipsets_view')
        source_table:     tabela física de origem (ex: 'hive.default.android_modern_chipsets_raw')
        cast_columns:     mapeamento de colunas que precisam de CAST (col → tipo destino)
        masked_columns:   colunas LGPD a mascarar ou excluir (col → expressão de máscara)
        excluded_columns: colunas PII a excluir completamente da view
        lgpd_required:    True se a view é obrigatória por LGPD (ex: unified_signal_scan)
    """
    base_name: str
    view_name: str
    source_table: str
    cast_columns: Dict[str, str] = field(default_factory=dict)
    masked_columns: Dict[str, str] = field(default_factory=dict)
    excluded_columns: tuple = field(default_factory=tuple)
    lgpd_required: bool = False

    @property
    def excluded_column_list(self) -> List[str]:
        return list(self.excluded_columns)

    @classmethod
    def build_name(cls, base_name: str) -> str:
        """Gera o nome padrão da view: hive.default.<base_name>_view"""
        return f"hive.default.{base_name}_view"


class IViewManager(ABC):
    """
    Contrato de gerenciamento de views Trino por base.

    Cada base tem no máximo uma view associada. A view é o único ponto
    de máscara LGPD e de tipagem (CAST) antes da exposição ao consumidor.
    """

    @abstractmethod
    def view_exists(self, view_name: str) -> bool:
        """Verifica se a view já existe no catálogo Trino."""

    @abstractmethod
    def create_or_replace_view(self, definition: ViewDefinition) -> None:
        """
        Cria ou substitui a view conforme a definição.

        Usa CREATE OR REPLACE VIEW para idempotência — seguro para
        re-execução sem necessidade de drop explícito.

        Args:
            definition: definição completa da view (casts, máscaras, exclusões).
        """

    @abstractmethod
    def drop_view(self, view_name: str) -> None:
        """Remove a view se existir (DROP VIEW IF EXISTS)."""

    @abstractmethod
    def get_view_definition(self, view_name: str) -> Optional[str]:
        """
        Retorna o SQL de definição atual da view, ou None se não existir.
        Útil para comparar e detectar se a view precisa ser recriada.
        """

    @abstractmethod
    def list_views(self, schema: str = "default") -> List[str]:
        """Lista todas as views do schema no catálogo Trino."""
