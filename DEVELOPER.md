# Developer Guide

How sf-trader is organized and how to change it safely.
For setup and the daily trading steps, see [README.md](README.md).

## Rules the code follows

Keep these true whenever you change something:

1. **Never place, change or cancel orders.** sf-trader only reads from TWS. A test fails if any module directly in `sf_trader/` calls an order or cancel method. (The test doesn't check the legacy `dal/` and `service/` folders.)
2. **Never stack orders.** A run stops if TWS has any open orders, because new orders on top would trade the same shares twice.
3. **Bad data stops the run.** If the weights are old or invalid, sf-trader raises an error instead of repairing them.
4. **A refresh keeps the morning's targets.** `--refresh` reprices what hasn't filled. It never reloads the weights.

## How a run works

`python -m sf_trader --config config.yaml` runs `run()` in `sf_trader/__main__.py`:

| Step | What happens | Where |
|---|---|---|
| 1 | Read and check `config.yaml` | `config.py` |
| 2 | Find the latest weights date before `trade_date`, and stop if it's more than 4 days old | `data.resolve_weights_date` |
| 3 | Load that date's weights, and stop if they don't sum to 1, have a short or have missing values | `data.load_weights` |
| 4 | Look up each holding's ticker and price in the `assets` table, and drop `do_not_trade` names | `__main__.run`, `universe.py` |
| 5 | Connect to TWS, stop if there are open orders, and read positions and account value | `ibkr.py` |
| 6 | Rescale the weights to sum to 1, round them, and size them at the close | `__main__.build_portfolio` |
| 7 | Get quotes, fix target shares at today's mid prices, and write `portfolio.csv` | `orders.compute_targets` |
| 8 | Compare targets with holdings, set limit prices, and write `orders.csv` | `orders.compute_orders`, `orders.write_basket` |
| 9 | Compute risk and transfer coefficient, and draw the charts | `metrics.py`, `charts.py` |

`--refresh` runs `refresh()` instead. It loads `portfolio.csv`, repeats step 5, gets quotes, and runs step 8 with a more aggressive price. It doesn't load weights, change the targets or draw charts. It writes `orders_refresh.csv`.

[docs/pipeline.md](docs/pipeline.md) explains each step in detail.

## Code layout

```text
sf_trader/
├── __main__.py   Command line, run() and refresh()
├── config.py     Reads and checks config.yaml
├── data.py       Loads optimal weights, assets, exposures and covariances
├── universe.py   Removes do-not-trade tickers
├── ibkr.py       Read-only TWS client
├── orders.py     Target shares, limit prices and the BasketTrader file
├── metrics.py    Risk and transfer coefficient
├── charts.py     The two PNG charts
├── models.py     Column checks for each table (dataframely schemas)
├── dal/          Legacy, not used. See below
└── service/      Legacy, not used. See below
tests/
├── test_pipeline.py   Tests for the current code
└── conftest.py, test_order_service.py, test_portfolio_service.py   Legacy
config.yaml            Settings for a run
scripts/download_by_year.sh   Copies a year of data from the supercomputer
```

Each table passed between steps has a schema in `models.py`, such as `Portfolio`, `Orders` and `Quotes`. Calling `.validate()` on a schema checks the columns and types, so a mistake fails loudly instead of producing bad orders.

### Legacy code

`sf_trader/dal/`, `sf_trader/service/`, `tests/conftest.py`, `tests/test_order_service.py` and `tests/test_portfolio_service.py` are from the old version of sf-trader, which placed orders directly. `sf_trader/dal/broker/IB_gateway_client.py` still calls `placeOrder`. Nothing in the current pipeline uses any of it. The legacy tests still pass, but `sf_trader/dal/broker/` can't be imported, because it refers to deleted files.

Don't build on this code. It can be deleted in a later change.

## Common changes

After any change, run the tests and update the docs. See [Before pushing changes](#before-pushing-changes).

### Never trade a ticker

Add it to `do_not_trade` in `config.yaml`:

```yaml
do_not_trade:
  - MONDQ
  - NEWTICKER
```

It's removed from the portfolio and never gets an order. If you already hold it, the position stays as it is.

### Change how aggressive limit prices are

In `config.yaml`, `orders.limit_aggressiveness` sets the first run. `orders.refresh_aggressiveness` sets `--refresh`, and defaults to 0.75. Both go from 0 (the midpoint) to 1 (the far side of the quote). See [docs/limit_orders.md](docs/limit_orders.md).

### Change the smallest trade

Change `orders.min_trade_value` in `config.yaml`. It's in dollars, and smaller trades are skipped.

### Change how old the weights can be

Change `MAX_WEIGHTS_AGE_DAYS` at the top of `sf_trader/data.py`. It's 4 calendar days, so Friday's weights still work on Monday or after a Monday holiday.

### Change the weight cutoff or rounding

Change `WEIGHT_DECIMALS` at the top of `sf_trader/data.py`. Weights below `10**-WEIGHT_DECIMALS` are dropped, and the rest are rounded to that many decimals. It's 4, which matches the old optimizer.

### Add a setting to `config.yaml`

1. Add a field to the right dataclass in `sf_trader/config.py`, such as `OrderSettings`.
2. Read and check it in `_parse_orders` or `_parse_ibkr`, or in `parse_config` for a top-level key, and add its name to that function's set of allowed keys. Unknown keys stop the run.
3. Add it to `config.yaml`.
4. Add a test to `TestConfig` in `tests/test_pipeline.py`.
5. Add it to the configuration table in [docs/pipeline.md](docs/pipeline.md#configuration).

### Read something new from TWS

Add a method to `IBKRClient` in `sf_trader/ibkr.py`. Only use requests that read data. Never call `placeOrder`, `cancelOrder` or `reqGlobalCancel`; the test `test_ibkr_module_makes_no_write_calls` checks for these. Cancelling a data request you made, like `cancelMktData`, is fine.

Number requests with `self._req_id()` and wait for replies with `self._wait_for(...)`. Don't use the `ibapi` wrapper's own id or wait helpers. [docs/pipeline.md](docs/pipeline.md#read-only-access) explains why.

### Change where the weights come from

Weights are loaded in `sf_trader/data.py` by `resolve_weights_date` and `load_weights`. The rest of the code expects `load_weights` to return two columns, `barrid` and `weight`, with weights that add up to 1.

## Tests

Run all tests from the repository root:

```bash
python -m pytest
```

Run one group or one test:

```bash
python -m pytest tests/test_pipeline.py::TestOrders
python -m pytest -k limit_price
```

The tests use small made-up tables. They don't need TWS, the internet or the data folder, so they run in a few seconds.

| Test group in `test_pipeline.py` | What it checks |
|---|---|
| `TestConfig` | Valid and invalid `config.yaml` settings |
| `TestOptimalWeights` | Loading, checking, cutting off and rounding weights |
| `TestOrders` | Target shares, order sizes, skipped trades and missing quotes |
| `TestRefresh`, `TestLoadSavedPortfolio` | Repricing against the saved targets |
| `TestLimitPrice` | The limit price formula and tick rounding |
| `TestBasket`, `TestSymbols` | The BasketTrader file and IBKR ticker symbols |
| `TestTransferCoefficient` | Holdings after orders and transfer coefficient |
| `test_charts_save` | Both charts are written |
| `test_ibkr_module_makes_no_write_calls` | No code can place or cancel orders |
| `test_working_orders_block_new_files` | Open orders stop the run |

To test a change to how sf-trader talks to TWS, run it against the paper account. The tests can't check that.

## Dependencies

`pyproject.toml` lists the dependencies. Two things are broken right now:

- **`uv.lock` can't be read.** `uv sync` fails with `Failed to parse uv.lock`.
- **The `ibapi` path is wrong.** `[tool.uv.sources]` points to `../../ibkr/IBJts/source/pythonclient`, but setup puts `IBJts` in the repository root.

Until they're fixed, install with the `uv pip install` command in the [README](README.md#4-install-dependencies). It pins `polars<2` and `dataframely<3` to match the versions the code has been tested with.

To fix both:

1. Change the `ibapi` path in `pyproject.toml` to `IBJts/source/pythonclient`.
2. Delete `uv.lock` and run `uv lock`.
3. Run `uv sync` in a fresh clone, then `python -m pytest`.
4. Update the install step in the README to use `uv sync`.

## Before pushing changes

Run:

```bash
python -m pytest
git diff --check
```

Then:

1. If you changed anything that talks to TWS or builds orders, do a full run against the paper account during market hours, and check `orders.csv`.
2. Update the README, this guide and the files in `docs/` to match the code.
3. Don't commit `.env`, your edits to `scripts/download_by_year.sh`, or output files. Git already ignores `.env` and the output files.
4. Open a pull request into `main`.
