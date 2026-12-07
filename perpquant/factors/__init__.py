"""Leak-free quantitative factor library and institutional IC evaluator (Polars)."""

from .evaluate import (
    DISCOVERY_END_ISO,
    DISCOVERY_START_ISO,
    HOLDOUT_START_ISO,
    AuditConfig,
    add_forward_targets,
    compute_factor_correlation_matrix,
    compute_top_bottom_economics,
    newey_west_tstat,
    plain_tstat,
    run_factor_audit,
)
from .library import FACTOR_SPEC_MAP, FACTOR_SPECS, FactorSpec, compute_factors
from .regimes import add_btc_regime
from .transforms import add_rolling_btc_beta_and_vol, cs_rank_expr, cs_zscore_expr, ts_zscore_expr
from .universe import UniverseConfig, apply_universe_mask

__all__ = [
    "DISCOVERY_END_ISO",
    "DISCOVERY_START_ISO",
    "HOLDOUT_START_ISO",
    "AuditConfig",
    "FactorSpec",
    "FACTOR_SPECS",
    "FACTOR_SPEC_MAP",
    "UniverseConfig",
    "add_btc_regime",
    "add_forward_targets",
    "add_rolling_btc_beta_and_vol",
    "apply_universe_mask",
    "compute_factor_correlation_matrix",
    "compute_factors",
    "compute_top_bottom_economics",
    "cs_rank_expr",
    "cs_zscore_expr",
    "newey_west_tstat",
    "plain_tstat",
    "run_factor_audit",
    "ts_zscore_expr",
]
