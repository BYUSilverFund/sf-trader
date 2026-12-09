from dataclasses import dataclass

import cvxpy as cp
import dataframely as dy
import numpy as np
import polars as pl
import sf_quant.optimizer as sfo

from sf_trader.config import Constraints
from sf_trader.data import FactorModel
from sf_trader.models import Portfolio

# Solver weights below this are numerical noise, not positions.
SOLVER_ZERO = 1e-6


class OptimizationError(Exception):
    """Raised when the optimizer cannot produce weights"""


@dataclass(frozen=True)
class MaxWeight:
    """Caps each name's total weight. The optimizer passes active weights, so add the benchmark back."""

    limit: float

    def __call__(
        self, weights: cp.Variable, benchmark_weights: np.ndarray | None = None, **kwargs
    ) -> cp.Constraint:
        total = weights if benchmark_weights is None else weights + benchmark_weights
        return total <= self.limit


@dataclass(frozen=True)
class OptimizationResult:
    portfolio: dy.DataFrame[Portfolio]
    predicted_active_risk: float
    implied_risk_aversion: float
    dropped_names: int
    dropped_weight: float


def build_constraints(constraints: Constraints) -> list[sfo.Constraint]:
    flags = {
        "long_only": sfo.LongOnly,
        "full_investment": sfo.FullInvestment,
        "no_buying_on_margin": sfo.NoBuyingOnMargin,
        "unit_beta": sfo.UnitBeta,
    }
    built = [
        constraint() for name, constraint in flags.items() if getattr(constraints, name)
    ]
    if constraints.max_weight is not None:
        built.append(MaxWeight(constraints.max_weight))
    return built


def benchmark_weights(alphas: pl.DataFrame) -> np.ndarray:
    """Cap weights over the tradeable names, so the benchmark is fully investable."""
    caps = alphas["market_cap"].fill_null(0.0).clip(lower_bound=0.0)
    total = caps.sum()
    if total <= 0:
        raise OptimizationError("No market caps for the tradeable names")
    return (caps / total).to_numpy()


def clean_weights(weights: pl.DataFrame, constraints: Constraints) -> pl.DataFrame:
    """Drop dust and round. The solver only meets the budget approximately, so restore it first."""
    decimals = constraints.weight_decimals
    kept = weights.filter(pl.col("weight").abs().ge(10**-decimals))
    if constraints.full_investment:
        kept = kept.with_columns(pl.col("weight").truediv(pl.col("weight").sum()))
    return kept.with_columns(pl.col("weight").round(decimals))


def optimize_portfolio(
    alphas: pl.DataFrame,
    factor_model: FactorModel,
    constraints: Constraints,
    capital: float,
) -> OptimizationResult:
    """Maximize alpha on active weights vs the cap-weighted universe, within the tracking-error target.

    alphas must be sorted by barrid to match factor_model.
    """
    benchmark = benchmark_weights(alphas)
    try:
        solved = sfo.dynamic_mve_optimizer(
            ids=alphas["barrid"].to_list(),
            alphas=alphas["combined_alpha"].to_numpy(),
            factor_exposures=factor_model.exposures,
            factor_covariance=factor_model.covariance,
            specific_risk=factor_model.specific_variance,
            constraints=build_constraints(constraints),
            target_active_risk=constraints.target_active_risk,
            betas=alphas["predicted_beta"].to_numpy(),
            benchmark_weights=benchmark,
            active_weights=False,
        )
    except (cp.error.SolverError, ValueError, TypeError) as e:
        raise OptimizationError(f"Optimizer failed: {e}") from e

    weights = solved.select("barrid", "weight")
    if weights["weight"].is_null().any() or weights["weight"].is_nan().any():
        raise OptimizationError("Optimizer returned no solution; check the constraints")

    cleaned = clean_weights(weights, constraints)
    dropped = weights.filter(
        pl.col("weight").abs().ge(SOLVER_ZERO),
        pl.col("barrid").is_in(cleaned["barrid"].implode()).not_(),
    )

    portfolio = (
        cleaned.join(alphas, on="barrid", how="left")
        .with_columns(
            pl.col("weight").mul(capital).truediv(pl.col("price")).round(4).alias("target_shares")
        )
        .select("ticker", "barrid", "weight", "combined_alpha", "price", "target_shares")
        .sort("ticker")
    )

    return OptimizationResult(
        portfolio=Portfolio.validate(portfolio),
        predicted_active_risk=float(solved["active_risk"][0]),
        implied_risk_aversion=float(solved["gamma"][0]),
        dropped_names=dropped.height,
        dropped_weight=float(dropped["weight"].abs().sum()),
    )
