# Pipeline Reference

How `python -m sf_trader --config config.yaml` works, what it reads and writes, and how to fix common problems. For setup and the trading steps, see the [README](../README.md). For limit pricing, refreshes and the basket file format, see [limit_orders.md](limit_orders.md).

## Pipeline steps

| Step | What happens | Module |
|---|---|---|
| 1 | Load and validate the config | `config.py` |
| 2 | Pick the alpha date and load alphas | `data.py` |
| 3 | Re-apply the universe filter | `universe.py` |
| 4 | Combine the signals | `combine.py` |
| 5 | Remove `do_not_trade` names | `universe.py` |
| 6 | Stop if TWS has working orders, then read positions and capital | `ibkr.py` |
| 7 | Optimize active weights against the Russell 3000 | `optimize.py` |
| 8 | Fetch quotes, fix target shares, write `portfolio.csv`, diff against holdings, set limit prices and write `orders.csv` | `ibkr.py`, `orders.py` |
| 9 | Compute metrics and write the charts | `metrics.py`, `charts.py` |

TWS is contacted before the optimizer runs, so a connection problem fails quickly.

`--refresh` skips steps 2 to 7. It loads the saved `portfolio.csv`, repeats the working-order check, and writes only `orders_refresh.csv`.

### Alpha date
Alphas dated D are traded on the next session, which matches the one-day weight lag in the backtests. The run uses the latest alpha date before `trade_date`. So `trade_date: 2026-11-02` (a Monday) uses alphas from Friday 2026-10-30.

The run stops if that date is more than 4 calendar days before `trade_date`, or if any configured signal has no rows on it.

### Universe filter
The pipeline should already restrict alphas to the tradeable universe. sf-trader checks again so the portfolio can only hold tradeable names. A name is dropped if it fails any of these on the alpha date:

- It isn't in the Russell 3000 (`in_universe` is false, null or missing).
- Its close isn't above `universe.min_price`.
- It has no ticker.
- It has no specific risk, predicted beta or factor exposures.

Drop counts are printed as a warning.

### Do-not-trade names
These names are excluded from the optimizer and never get an order, and held positions stay as they are. When `orders.capital` is `net_liq`, their market value is subtracted from capital. A holding with no price is valued at 0 with a warning.

### Orders
- Target shares are `weight × capital / mid`, fixed at that run's quotes and saved in `portfolio.csv`, then compared against current holdings.
- Quantities have up to 4 decimals. Contracts report a 0.0001 size increment.
- Holdings outside the portfolio are sold in full.
- Trades below `orders.min_trade_value` are skipped.

### Limit prices
See [limit_orders.md](limit_orders.md).

### Transfer coefficient
`order_metrics.png` shows the correlation between optimal active weights and two sets of holdings, each plain and risk-adjusted:

- **Current holdings:** how close the account is to the target before trading.
- **After orders:** holdings if every order fills. This shows the effect of skipped orders, and it doesn't measure execution quality.

Values use alpha-date closes, and the benchmark is the cap-weighted Russell 3000.

## Configuration
All inputs come from `config.yaml`. Unknown keys and invalid values stop the run at startup.

```yaml
trade_date: 2026-11-02
signals:
  - barra_momentum
  - barra_reversal
  - ivol
  - beta
combination_strategy: equal_weight
do_not_trade:
  - MONDQ
  - MOND
  - VELO
  - BGXXQ
  - PSTX.CVR
universe:
  min_price: 5.0
constraints:
  long_only: true
  full_investment: true
  no_buying_on_margin: true
  unit_beta: true
  target_active_risk: 0.05
  weight_decimals: 4
orders:
  limit_aggressiveness: 0.25
  min_trade_value: 50
  capital: net_liq
  quote_fallback: skip
ibkr:
  host: 127.0.0.1
  port: 7497
  client_id: 8675309
```

| Key | Required | Meaning |
|---|---|---|
| `trade_date` | Yes | The day you are trading. `--trade-date` overrides it |
| `signals` | Yes | Values from the `signal_name` column of the alpha files |
| `combination_strategy` | Yes | `equal_weight`. A signal missing for a name counts as 0 |
| `do_not_trade` | No | Tickers that are never traded |
| `universe.min_price` | Yes | Names must close above this |
| `constraints.target_active_risk` | Yes | Annualized tracking error vs the Russell 3000, between 0 and 1. The optimizer maximizes alpha up to this risk |
| `constraints.long_only` | No | No short positions |
| `constraints.full_investment` | No | Weights sum to 1. Final weights are rescaled because the solver meets this only approximately |
| `constraints.no_buying_on_margin` | No | Weights sum to at most 1 |
| `constraints.unit_beta` | No | Portfolio beta of 1 |
| `constraints.max_weight` | No | Largest total weight per name, above 0 and up to 1. It can force an underweight in a name whose benchmark weight is above it |
| `constraints.weight_decimals` | No | Weights are rounded to this many decimals, and smaller weights are dropped. Default 4 |
| `orders.limit_aggressiveness` | Yes | `α` in the limit price formula, from 0 to 1 |
| `orders.min_trade_value` | Yes | Smallest trade in dollars |
| `orders.capital` | Yes | `net_liq` or a fixed dollar amount |
| `orders.quote_fallback` | No | `skip` (default) or `last` |
| `orders.refresh_aggressiveness` | No | `α` for `--refresh`, from 0 to 1. Default 0.75. `--aggressiveness` overrides it |
| `ibkr.host`, `ibkr.port`, `ibkr.client_id` | Yes | TWS connection |

### The optimizer
`optimize.py` calls `sf_quant.optimizer.dynamic_mve_optimizer` (sf-quant 0.2.10 or later). It solves for active weights `h` against `b`, the cap weights of the tradeable names, renormalized to sum to 1:

- maximize `α'h` subject to `h'Vh ≤ target_active_risk²`
- every constraint flag applies to the total weights `h + b`, so `long_only` means `h ≥ −b`
- `V` is the Barra factor model, `B F B' + diag(D)`, in decimal space

The run prints the predicted active risk and the risk aversion that the target implies. Alphas are in decimal space, the same as the risk model.

Only `long_only`, `full_investment`, `no_buying_on_margin`, `unit_beta` and `max_weight` are supported. The old `risk_aversion`, `zero_beta` and `zero_investment` keys stop the run with an explanation.

### Tuning the active-risk target
With long-only and full investment, overweights have to be paid for by underweights, and a name can't go below 0. Most Russell 3000 names have benchmark weights of a basis point or two, so the cheapest way to pay for overweights is to sell small names to zero. The tracking-error target therefore sets the position count. At a given level of active risk the result is about what the old total-risk optimizer gave, because both are bound by the long-only constraint.

On the 2026-12-03 alphas (2,614 tradeable names, $1M capital, `weight_decimals: 4`):

| `target_active_risk` | Positions | Implied risk aversion | Names dropped below 1bp |
|---|---|---|---|
| 0.5% | 643 | 80 | 1,671 |
| 0.75% | 482 | 36 | 50 |
| 1% | 372 | 21 | 26 |
| 1.5% | 270 | 11 | 9 |
| 2% | 202 | 7 | 9 |
| 3% | 133 | 4 | 2 |
| 4% | 107 | 2 | 0 |
| 5% | 91 | 1.6 | 1 |
| 6% | 75 | 1 | 1 |

Below about 0.5%, unit beta becomes infeasible, because the tradeable universe has a beta of about 0.98. At low targets many names fall under the `weight_decimals` floor. Lowering it to 5 keeps them, though each such position is worth only about $10 at $1M of capital, which is below `orders.min_trade_value`.

## Data
Tables live under `$ROOT/groups/grp_quant/database/$DATABASE/`, and sf-trader only reads them.

### Alpha files
`alphas/alphas_{year}.parquet`, with one file per year:

| Years | Columns |
|---|---|
| 2025 onward | `date`, `barrid`, `signal_name`, `alpha` |
| 2023 and 2024 | `date`, `barrid`, `ticker`, `signal_name`, `alpha_value` |

Because the schemas differ, scanning all years at once fails. sf-trader reads one year at a time. Tickers come from joining the `assets` table on `barrid`.

Available signals are `barra_momentum`, `barra_reversal`, `ivol`, `beta`, `momentum` and `reversal`.

### Universe data
Russell 3000 membership comes from monthly FTSE Russell snapshots, which `assets_flow.py` forward-fills by `barrid` into `in_universe`. The FTSE table isn't refreshed by the daily pipeline job. Refreshing it needs a WRDS password and a Duo push, so it's run by hand. See `DEVELOPER.md` in `sf-data-pipelines-quant`.

## Output files

### `portfolio.csv`

| Column | Meaning |
|---|---|
| `ticker`, `barrid` | Identifiers |
| `weight` | Target weight of capital |
| `combined_alpha` | Combined alpha |
| `price` | Close on the alpha date |
| `target_shares` | Target position at the run's mids. `--refresh` uses this, and names without a quote keep an estimate at the close |

### `orders.csv` and `orders_refresh.csv`
See [the basket file format](limit_orders.md#basket-file-format).

## Read-only access
`ibkr.py` only requests account summary, positions, open orders, contract details and market data. Open orders are read with `reqAllOpenOrders`, which doesn't bind them to the client. A test fails if any module in `sf_trader` calls an order or cancel method. Ticking **Read-Only API** in TWS adds a second safeguard.

The client doesn't use some `ibapi.sync_wrapper` helpers:

- `get_next_valid_id` repeats ids, which merges responses from separate requests. `IBKRClient` numbers its own requests.
- The wrapper's waits can miss a reply that arrives before they start, so the client polls `response_data` instead.

Market data requests are grouped into batches of 90 to stay under the default line limit. Quotes are live if the account is subscribed and delayed otherwise.

## Troubleshooting

| Message or symptom | Cause | Fix |
|---|---|---|
| `Latest alphas are from ...` | Local data is stale | Run `scripts/download_by_year.sh`, and check the pipeline job if the alphas are still old |
| `No alphas on <date> for [...]` | A signal is missing or misnamed | Compare `signals` with the `Available` list in the message |
| `Failed to connect to TWS` | TWS is closed, or the API is off or on another port | Open TWS and check its API settings against `ibkr.port` |
| `No response from TWS` | TWS is connected but not answering | Check that TWS is logged in, then run again |
| Client id already in use | Another API session is connected | Close it or change `ibkr.client_id` |
| `Optimizer failed: ... infeasible` or `returned no solution` | Constraints can't all be met within the active-risk target | Raise `target_active_risk`, or relax `max_weight` |
| `skipped N tickers with no usable quote` | Market closed, or no market data for those names | Run during market hours and check the tickers |
| `orders.csv` has only a header | Every ticker was skipped, or holdings already match targets | Read the run's warnings |
| `<signal> covers only N% of the universe` | The signal is missing for many names | Check the pipeline. The run continues and counts missing values as 0 |
| `No module named 'ibapi'` | A plain `uv sync` removed it | Reinstall from `IBJts` and use `uv sync --inexact` from then on |
| BasketTrader rejects the file | Format problem | Compare with a basket exported from TWS using **Save Orders as Basket** |
| `working orders in TWS` | Orders are still open, and new ones would double up | Cancel them in TWS and run again |
| `tagged [...], not SF_...` | `--refresh` date differs from the day's full run | Use the same `trade_date`, or do a full run |
| `has no target_shares column` | `portfolio.csv` was written before refresh existed | Do a full run |

## Known limitations
As of 2026-11-02:

- **Sizes are being rounded.** BasketTrader accepted the file on 2026-11-02, but fractional quantities were changed to round lots, leaving the paper account about 129% invested. The cause isn't confirmed. See [size rounding](limit_orders.md#warning-size-rounding).
- **Some orders are unexplained.** `EGY`, `KWY`, `LAND` and `UTMD` had no position, working order or completed record that day. Check them in TWS.
- **Limit orders with fractional shares.** IBKR notes that the fractional part of an unmarketable limit order may not execute until it becomes marketable.
- **Delayed quotes.** The paper account has no live market data subscription, so limit prices use delayed quotes unless one is added.
- **`barra_momentum` coverage.** A Barra gap on Jun 22–26, 2026 leaves about 2% of the universe with a value. The fix in `sf-data-pipelines-quant` is on branch `fix/universe-filter-before-scores` and hasn't been deployed.
- **Sub-$5 names in z-scores.** Until that fix is deployed, the pipeline scores these names before sf-trader removes them, which distorts the other names' scores.
- **No concentration limit.** `max_weight` is off by default, and related share classes such as `GOOG` and `GOOGL` count separately.
- **Fill order.** Buys and sells are independent orders. Buys that fill before a large sale can briefly use margin.
