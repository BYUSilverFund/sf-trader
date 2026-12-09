# sf-trader

Turns Silver Fund's nightly optimal weights into a file of limit orders for Interactive Brokers (IBKR).

**sf-trader never places orders.** It only reads from Trader Workstation (TWS): account value, positions, open orders, contract details and quotes. It writes `orders.csv`. A person reviews that file, uploads it to IBKR's BasketTrader and submits the orders.

It works with both a paper (practice) account and the live account. See [Paper or live account](#paper-or-live-account).

## How it fits together

```text
sf-data-pipelines-quant (supercomputer, every night)
        │  writes the optimal_weights table
        ▼
scripts/download_by_year.sh (your computer, each morning)
        │  copies the tables to your computer
        ▼
python -m sf_trader (your computer, with TWS open)
        │  checks the weights, reads your account, sets limit prices
        ▼
orders.csv ──► you upload it to BasketTrader in TWS and submit
```

sf-trader doesn't choose the portfolio. The nightly pipeline does: it picks the weights with a 5% active risk target, long only, fully invested, with the benchmark's beta. sf-trader turns those weights into share counts and limit prices for your account at today's prices.

## Setup

You only need to do this once.

### 1. Clone the repository

```bash
git clone https://github.com/BYUSilverFund/sf-trader.git
cd sf-trader
```

Run the remaining commands from this directory.

### 2. Install TWS

Download [IBKR Trader Workstation (TWS)](https://www.interactivebrokers.com/en/trading/download-tws.php?p=latest). Use the "latest" version.

### 3. Get the IBKR API

Download the [TWS API](https://interactivebrokers.github.io/#), also the "latest" version. Unzip it and move the `IBJts` folder into the repository root, so you have `sf-trader/IBJts/`. Git ignores this folder.

### 4. Install dependencies

If `uv` isn't installed:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

`uv.lock` is currently broken, so `uv sync` fails with `Failed to parse uv.lock`. Until it's fixed, install the dependencies directly:

```bash
uv venv --python 3.13
source .venv/bin/activate
uv pip install click "dataframely<3" matplotlib numpy "polars<2" pyyaml "sf-quant>=0.2.1,<0.2.2" tqdm pytest ./IBJts/source/pythonclient
```

The last item installs `ibapi`, IBKR's Python library, from the folder in step 3. `DEVELOPER.md` explains [how to fix the lock file](DEVELOPER.md#dependencies).

Activate the environment again whenever you open a new terminal:

```bash
source .venv/bin/activate
```

### 5. Create `.env`

Create a file named `.env` in the repository root:

```bash
ROOT="/Users/your-name/path/to/data"
DATABASE="production"
```

sf-trader reads its data from `$ROOT/groups/grp_quant/database/$DATABASE/`. `ROOT` is the folder that contains `groups/`. Use `production` for trading.

Don't commit `.env`. Git already ignores it.

### 6. Set up the download script

Open `scripts/download_by_year.sh` and edit the two lines at the top:

```bash
USERNAME="your_research_computing_username"
LOCAL_DIR="/Users/your-name/path/to/data/groups/grp_quant/database/production"
```

`LOCAL_DIR` must be `$ROOT/groups/grp_quant/database/production`, using the same `ROOT` as `.env`. Your supercomputer account needs access to `grp_quant`.

Don't commit your edits to the script. Each person's username and folder are different.

### 7. Turn on the API in TWS

In TWS, open **Global Configuration**, then **API > Settings**:

1. Tick **Enable ActiveX and Socket Clients**.
2. Tick **Read-Only API**. This is a second safeguard so nothing can place orders through the API.
3. Check that **Socket port** matches `ibkr.port` in `config.yaml`. See the next section.

### 8. Check that it works

```bash
python -m pytest
```

All tests should pass. They use made-up data and don't need TWS or the data folder.

## Paper or live account

sf-trader works the same way with either account. Which one it reads from depends only on which account TWS is logged in to and which port it uses.

| You're running | Default port |
|---|---|
| TWS, paper account | 7497 |
| TWS, live account | 7496 |
| IB Gateway, paper account | 4002 |
| IB Gateway, live account | 4001 |

Set `ibkr.port` in `config.yaml` to match:

```yaml
ibkr:
  host: 127.0.0.1
  port: 7497        # paper TWS; use 7496 for live TWS
  client_id: 8675309
```

Before you transmit anything, check which account TWS is logged in to. In the live account, transmitting the basket sends real orders to the market.

Quotes come from the logged-in account. Without a market data subscription, IBKR sends delayed quotes, and limit prices are based on that older market.

## Daily trading

Run these steps from the repository root with the environment active.

### 1. Download the data

The nightly job in `sf-data-pipelines-quant` is submitted at 2:10 a.m. and writes the previous trading day's weights. After it finishes, copy this year's files to your computer:

```bash
scripts/download_by_year.sh 2026
```

This needs your supercomputer login. In the first days of January, also download the previous year (in January 2027, run `scripts/download_by_year.sh 2026`), because the latest weights may be from December.

### 2. Open TWS

Log in to the account you are trading. Trade during market hours, because limit prices need live bid and ask prices.

### 3. Set the trade date

Set `trade_date` in `config.yaml` to today:

```yaml
trade_date: 2026-12-09
```

The run uses the latest weights dated before `trade_date`. Friday's weights are traded on Monday.

### 4. Run sf-trader

```bash
python -m sf_trader --config config.yaml
```

The run:

1. Loads the weights and checks them. It stops if they're more than 4 days old, don't add up to 1, have a short or have missing values.
2. Stops if TWS has any open orders, so orders never stack.
3. Reads your account value and positions.
4. Compares what you hold with the target, and sets a limit price for each order.

It writes four files to the repository root:

| File | What's in it |
|---|---|
| `orders.csv` | The orders to upload to BasketTrader |
| `portfolio.csv` | Target weights and target shares |
| `portfolio_metrics.png` | Risk, exposure and the largest weights |
| `order_metrics.png` | Order totals, skipped orders, transfer coefficient and the largest orders |

### 5. Check the results

- **Read every `WARNING` line** the run printed.
- **Active risk** in `portfolio_metrics.png` should be about 5%. It won't be exactly 5%, because the chart uses a slightly different benchmark than the nightly optimizer.
- **Skipped, no quote** in `order_metrics.png` should be 0. Skipped tickers won't be traded.
- **`orders.csv`** should have one row per order. A file with only a header means no orders were made, usually because the market is closed.

### 6. Upload to BasketTrader

1. In TWS, open BasketTrader. In Classic TWS it's under **Trading Tools**. The menu can differ between TWS versions.
2. Click **Browse**, select `orders.csv` and click **Open**.
3. Check that the number of orders, sides, quantities and limit prices match the run's output.
4. **Compare each row's size with `Quantity` in the file.** TWS has changed fractional quantities to round lots before. See [size rounding](docs/limit_orders.md#warning-size-rounding).
5. Transmit the basket.

Uploading only loads the orders into BasketTrader. Nothing is sent until you transmit. This follows IBKR's guide, [Upload a File to BasketTrader](https://ibkrguides.com/traderworkstation/upload-a-file-to-baskettrader.htm).

### 7. Reprice stalled orders

If orders stop filling, reprice what's left. sf-trader can't cancel orders, so do that part in TWS.

1. Cancel the open orders in TWS, and wait until none are left.
2. Run:

```bash
python -m sf_trader --config config.yaml --refresh
```

3. Upload `orders_refresh.csv` the same way as step 6.

A refresh keeps the morning's targets from `portfolio.csv` and only orders what hasn't filled yet. It prices more aggressively than the first run. To set how aggressive, add `--aggressiveness 0.9`; see [limit_orders.md](docs/limit_orders.md#refreshing-stalled-orders).

## Common problems

- **`Latest optimal weights are from ...`:** your data is old, or the nightly job failed. Run the download script again. If the weights are still old, check the nightly job in `sf-data-pipelines-quant`.
- **`Optimal weights for <date> are invalid`:** the nightly job wrote bad weights. Don't trade that day. Ask whoever maintains `sf-data-pipelines-quant`.
- **`Failed to connect to TWS`:** TWS isn't open, the API isn't turned on, or the port doesn't match `ibkr.port`.
- **`working orders in TWS`:** cancel the open orders in TWS, then run again.
- **`Failed to parse uv.lock`:** use the install commands in [step 4](#4-install-dependencies).
- **`No module named 'ibapi'`:** run `uv pip install ./IBJts/source/pythonclient` with the environment active.

[docs/pipeline.md](docs/pipeline.md#troubleshooting) has the full list.

## Documentation

- [DEVELOPER.md](DEVELOPER.md): how the code is organized, how to make common changes, tests, and what to check before pushing.
- [docs/pipeline.md](docs/pipeline.md): every step of a run, the config file, data, output files and troubleshooting.
- [docs/limit_orders.md](docs/limit_orders.md): how limit prices are set, repricing stalled orders and the BasketTrader file format.
