# 🤖 Billionaire Strategy Multi-Brain Neural Trading Engine — Version 25

> **A Python day-trading robot for Alpaca, with a frozen-foundation neural timing brain, a fleet of specialist brains that must agree before capital moves, a real-time operations dashboard, and an NYSE Trading Floor where XGBoost, TensorFlow and scikit-learn brains debate every buy on a C++23 analysis engine.**

Every buy order has to survive a committee. A timing brain scores it, a day-trade brain checks the chart, a risk sentinel checks the book, a correlation guard checks the sector, a manager brain casts the deciding vote — and a pre-trade backtest replays the robot's own entry and exit rules on that symbol's recent history before a dollar is committed.

Beside it runs a second desk, the **NYSE Trading Floor**: once a minute a Momentum Brain, an Order Book Brain and three machine-learning brains (XGBoost, TensorFlow, scikit-learn) argue out loud about the next stock buy on the dashboard, a Risk Manager can veto it, and an Exit Desk sells it for profit.

> ⚠️ **Trade at your own risk, or use paper trading only without real money.** The developer is not liable for any loss of investment. See the [Risk Disclaimer](#-risk-disclaimer).

![Dashboard overview](docs/images/00-dashboard-overview.png)

<sub>*Screenshots throughout this README are captured from the real `alpaca_dashboard_v25.html` running against a simulated market feed. The layout, indicators, and computed values are genuine; the account balances, symbols, and P&L are sample data, not a trading record.*</sub>

<sub>[See the entire dashboard in one tall image →](docs/images/01-dashboard-full.png)</sub>

---

## 📑 Contents

- [What it does](#-what-it-does)
- [Requirements](#-requirements)
- [Install](#-install)
- [Run it](#-run-it)
- [The dashboard, tile by tile](#-the-dashboard-tile-by-tile)
  - [Primary Deployment One Hour Buy Window](#primary-deployment-one-hour-buy-window)
  - [Override-day BRK.B deployment sleeve](#override-day-brkb-deployment-sleeve)
  - [The override is hidden by default](#the-override-is-hidden-by-default)
- [NYSE Trading Floor Dialogue](#nyse-trading-floor)
- [Position sizing: Kelly, ATR and the $5 cash reserve](#position-sizing)
- [The features that actually move the needle](#-the-features-that-actually-move-the-needle)
- [Configuration reference](#-configuration-reference)
- [Troubleshooting](#-troubleshooting)
- [Risk disclaimer](#-risk-disclaimer)

---

## 🎯 What it does

| | |
|---|---|
| **Broker** | Alpaca (paper or live) — market orders only, no resting limit orders |
| **Universe** | 83 names (NASDAQ + NYSE), mid cap and up: 82 technology, computer and consumer-electronics brands, plus **BRK.B** as the override-day sleeve name — scanned and ranked every cycle, **top 25** eligible to buy |
| **Buy window** | **10:30–11:30 AM Eastern only**, and only when the latched regime is bullish or sideways |
| **Entries** | Up to **25 positions in a single pass**, cash split equally. Bull days use the **same setup as sideways** (20-day dip, 2% stop, 3% target) |
| **Entry signal** | `dip_20d` — price ≥1% off its 3-hour high and turning up on the current bar, in a name with positive 20-day momentum |
| **Regimes that trade** | Bull and sideways only, using the **identical** rule. Bear and panic buy nothing |
| **Exit signal** | Playbook 2% stop / 3% target, plus the chandelier ATR trail, profit-monitor giveback, round-trip rescue, hard stop and the 3:45pm sweep — none of them gated by the buy window |
| **Sizing** | One-third Kelly from each stock's own trade record (dashboard switch, on by default), ATR risk sizing otherwise; **every buy is capped to available cash / buying power minus a $5 reserve** |
| **NYSE Trading Floor** | Second desk: Momentum, Order Book, XGBoost, TensorFlow and scikit-learn brains vote each minute; dollar-box or Kelly sizing; buys 10:00 AM – 3:15 PM Eastern (switch); exits at the MACD green-bar climax or a 1% stop. **Buying starts OFF** |
| **Hold time** | Minutes, not days — most winners are 5-minute moves; a runner is allowed up to an hour while RSI stays elevated |
| **Overnight** | Anything green by a penny is sold before the bell; losers may carry up to two trading days |
| **Data** | Alpaca IEX daily bars (fast path), yfinance for intraday 1m/5m and fallback |
| **Dashboard** | One HTTPS port, `0.0.0.0:8765` (all interfaces): page + live data + commands, 1 Hz, 28 live tiles |

---

## 🧰 Requirements

| | |
|---|---|
| OS | Ubuntu Linux 26.04 (any modern Linux works) |
| Python | Anaconda Python 3 (`base` environment), Python 3.14.6 |
| RAM | 16 GB recommended (TensorFlow pretraining is the peak) |
| Disk | 20 GB free for models, caches, and the SQLite trade database |
| C++ compiler | GCC 13+ for C++23 (`build-essential` on Ubuntu 26.04 ships a new enough GCC). Optional: without it the NYSE floor uses identical numpy math |
| GPU | Optional — NVIDIA CUDA is auto-detected and the TensorFlow variant is swapped to match |
| Account | Alpaca API key + secret (start with paper) |

---

## 📦 Install

### 1. System packages and TA-Lib

TA-Lib is the one dependency pip cannot install on its own — it needs the C library first.

```bash
sudo apt update
sudo apt install -y build-essential wget git
```

```bash
# Build the TA-Lib C library
cd /tmp
wget https://github.com/ta-lib/ta-lib/releases/download/v0.6.4/ta-lib-0.6.4-src.tar.gz
tar -xzf ta-lib-0.6.4-src.tar.gz
cd ta-lib-0.6.4
./configure --prefix=/usr
make
sudo make install
sudo ldconfig
```

### 2. Clone the repo

```bash
git clone https://github.com/CodeProSpecialist/Billionaire-Strategy-Multi-Brain-Neural-Trading-Engine.git
cd Billionaire-Strategy-Multi-Brain-Neural-Trading-Engine
```

### 3. Anaconda

The robot runs in the **Anaconda `base` environment** — no virtual environment needed. If you do not already have Anaconda, download the Linux installer from [anaconda.com/download](https://www.anaconda.com/download) and run it:

```bash
bash ~/Downloads/Anaconda3-*-Linux-x86_64.sh
```

> ✅ **At the end of the installer it asks whether to automatically initialize conda / update your shell profile so the `base` environment activates every time you open a terminal. Answer `yes`.** That is what makes `base` active by default, so the robot and its packages are always on the same Python. If you answer `no`, you have to run `conda activate base` by hand in every new terminal before starting the robot, and a `cron` job or desktop launcher will silently use the system Python instead and fail to find the packages.

If you already installed Anaconda and answered `no`, you can turn it on afterwards:

```bash
conda init bash
conda config --set auto_activate_base true
```

Close and reopen the terminal — the prompt should now start with `(base)`.

### 4. Python packages

Install into `base`:

```bash
conda activate base
pip install --upgrade pip
pip install alpaca-trade-api alpaca-py pytz numpy TA-Lib yfinance SQLAlchemy \
            ratelimit pandas-market-calendars pandas schedule websockets requests \
            tensorflow xgboost scikit-learn backtrader
```

The robot also carries a **dependency bootstrap** at the top of the file: on startup it runs `pip list --format=freeze`, compares against its required set, and silently installs anything missing. The manual install above just saves you the first-run wait.

The NYSE Trading Floor's C++23 engine compiles itself on startup (`build_cpp.sh`, a few seconds, rebuilt only when the source or compiler changes). To build it by hand: `./build_cpp.sh`.

### 5. API keys

```bash
export APCA_API_KEY_ID="your_key_here"
export APCA_API_SECRET_KEY="your_secret_here"
export APCA_API_BASE_URL="https://paper-api.alpaca.markets"   # paper trading
```

Put these in `~/.bashrc` so they survive a reboot. **Start on paper.** Switch the base URL to `https://api.alpaca.markets` only after you have watched it trade for a while.

### 6. Optional environment variables

| Variable | Default | Purpose |
|---|---|---|
| `BOT_DASHBOARD_HOST` | `0.0.0.0` | Dashboard bind address (set `127.0.0.1` for localhost only) |
| `BOT_DASHBOARD_USER` / `BOT_DASHBOARD_PASS` | *(asked at startup)* | Dashboard website login; if unset, the bot asks once at first start and saves it as a salted scrypt hash in `dashboard_login.json` (run with `--reset-dashboard-login` to change) |
| `BOT_DASHBOARD_PORT` | `8765` | Dashboard HTTPS port (page, live data and commands) |
| `BOT_DASHBOARD_CERT` / `BOT_DASHBOARD_KEY` | *(auto)* | Use a specific certificate file and key instead of the automatic ones |
| `BOT_DASHBOARD_LETSENCRYPT` | `1` | Set to `0` to turn off the automatic Let's Encrypt setup at startup |
| `BOT_DASHBOARD_PUBLIC_ADDRESS` | *(detected public IP)* | Domain or IP to put on the Let's Encrypt certificate |
| `BOT_DASHBOARD_REGENERATE_CERT` | *(unset)* | Set to `1` to make a fresh private-CA certificate at startup |
| `NYSE_FLOOR_DISABLED` | *(unset)* | Set to `1` to keep the NYSE Trading Floor from starting |
| `NYSE_FLOOR_NO_NATIVE` | *(unset)* | Set to `1` to skip the C++23 engine and use the numpy math |
| `_NO_COLOR` | *(unset)* | Set to `1` to strip ANSI color from terminal output |

---

## ▶️ Run it

```bash
conda activate base
python3 billionaire_strategy_buy_lowest_price_stock_market_robot_v25.py
```

Then open the dashboard in a browser. The startup output prints the exact address, including your LAN IP:

```
https://localhost:8765/         # on the same computer
https://SERVER_IP:8765/         # from a phone or another computer on your network
```

**First run takes a while.** The brains pretrain before the first trade: Brain B (risk) and Brain D (portfolio) on 20,000 synthetic snapshots each, then the timing brain's head on real historical sequences, then Brain F (bullish picker). On CPU this is tens of minutes. It happens once — the models are cached on disk and reloaded after that. The NYSE Trading Floor also trains its XGBoost, TensorFlow and scikit-learn brains on the first start (about 30 days of 1-minute bars); until they finish, only its Momentum and Order Book brains vote.

### How the dashboard connection works (port 8765)

Everything goes through **one encrypted HTTPS port, 8765** — the same setup as the Kalshi ZEC robot's dashboard:

| Address | What it does |
|---|---|
| `https://SERVER_IP:8765/` | The dashboard page |
| `GET /api/state` | Live dashboard data; the page asks for it once a second |
| `POST /api/cmd` | Dashboard buttons and commands (pause, resume, sell all, settings, trading floor) |

- **Login:** every address above needs your dashboard username and password, and they only travel over the encrypted connection.
- **Certificate:** chosen automatically at startup, in this order:
  1. `BOT_DASHBOARD_CERT` / `BOT_DASHBOARD_KEY`, if set.
  2. **Let's Encrypt** (`~/.billionaire_robot_cert.pem`) — trusted by every browser with no device setup. Set up automatically on first run; see [Trusted HTTPS for the dashboard](#trusted-https-for-the-dashboard).
  3. **Private CA** fallback (`dashboard_cert.pem`, signed by `dashboard_ca.pem`) — install the CA once per device from `https://SERVER_IP:8765/setup` and browsers show the padlock.

  The website login is required in every case. Only `/setup` and `/ca.crt` open without it.
- **Firewall:** port 8765 for the dashboard. Port 80 must also be forwarded from the internet while Let's Encrypt issues or renews the certificate.

```
Browser ──HTTPS──▶ :8765 (TLS)   page · /api/state · /api/cmd
```

> ⚠️ Port in use? Change it with `BOT_DASHBOARD_PORT` (default 8765).

---

## 🖥️ The dashboard, tile by tile

27 tiles, all driven by one 1 Hz `/api/state` snapshot. Every number you see below is computed server-side in the bot and pushed to the browser — nothing is calculated in the page except the drawing.

### Top bar

**Desktop view / Mobile view** switch the layout, and each browser remembers its choice. Until one is pressed, phones get the mobile view (one column, larger controls, wide tables scroll sideways) and computers the desktop view. **Log out** is at the top right.

### Owned Positions Summary

Equity, exposure, open count, unrealized P&L, and a best/worst line, with the lead position's full chart beside a sortable entry/live/stop/P&L table. This is the tile to glance at if you only have five seconds.

![Owned positions summary](docs/images/02-owned-positions-summary.png)

### Position Charts — 1m candles, Chandelier Exit, MACD, RSI

The heart of the UI, and the tile that mirrors a TradingView layout. Each owned position gets live 1-minute candlesticks with the Chandelier Exit (22,3) step line drawn in its active direction, **Buy** and **Sell** flags printed at every CE flip, an **RSI(14) graph** under the candles (0–100, with 30 / 50 / 70 guide lines), and the MACD(12,26,9) histogram with both lines below that. Symbols the robot is watching but does not own are rendered too, tagged `WATCHING TO BUY`.

![Position charts](docs/images/09-position-charts.png)

### Primary Deployment One Hour Buy Window

The one tile that answers "why isn't it buying?" at a glance. Orders are placed **only** between **10:30 and 11:30 AM Eastern**, and only when the day's latched regime is bullish or sideways — a bearish, panicked, or unmeasurable regime buys nothing at all unless the operator explicitly unblocks it for that day (see below). **If the robot doesn't buy during that one hour, it does not buy at all that day** — there is no later window and no catch-up.

![Primary deployment buy window](docs/images/primary_deployment_window.png)

The lamp has four states on purpose:

| Lamp | Meaning |
|---|---|
| 🟢 **BUY WINDOW OPEN** | Inside the hour *and* the regime permits — an order can be placed right now |
| 🟠 **WINDOW OPEN — REGIME BLOCKED** | The hour is running, but the regime vetoed the day |
| 🔵 **BUY WINDOW OPEN — REGIME OVERRIDDEN** | The hour is running and the regime vetoed it, but the operator waived the veto for today |
| ⚪ **WAITING / CLOSED / MEASURING** | Outside the hour, or sampling the regime ahead of it |

The amber state matters: without it, a bearish day and a hung robot look identical from across the room. The blue state matters for the same reason in reverse — an overridden bear day must never be mistaken for a regime the robot actually liked.

#### Unblocking the regime for one day

When the regime blocks the day, the tile offers a way out. The button reads **Unblock Regime Today**, and the tile turns amber to show the hour is running with nothing allowed to fire:

![Primary deployment window, regime blocked](docs/images/primary_deployment_window_blocked.png)

The button is hidden until a Settings switch reveals it — see [The override is hidden by default](#the-override-is-hidden-by-default). Once visible, pressing it (behind a red stop-sign warning that names the day's regime) waives the regime veto and lets the robot buy the top-ranked names during the deployment hour. The lamp turns blue, the tag reads `OVERRIDE`, and the button flips to **Re-block Regime**:

![Primary deployment window, regime overridden](docs/images/primary_deployment_window_override.png)

The override is deliberately narrow:

- It waives **only** the regime test. The 10:30–11:30 ET window still governs completely — arming it at 09:45 or at noon buys nothing.
- It is keyed by **Eastern date** and expires on its own at the date roll. There is no way to leave it armed overnight by forgetting about it.
- The trade governor, the blacklists, the exposure caps, the per-symbol brains and **every exit path** are untouched.
- Each press is logged at `WARNING` and posted to the Brain Trading Floor as a `USER` instruction, so the days you overrode are on the record.
- The control is **hidden by default**, and both revealing it and pressing it require clearing a red stop-sign warning.

Button state is driven by the server snapshot on every tick rather than by local browser state, so a page reload or a second browser tab always shows the real latch. When the regime already permits buying, the button greys out — there is nothing to unblock.

> **This removes a safety gate.** A bearish or panicked regime is precisely the condition the window was built to sit out. Treat the override as an occasional deliberate act, not a routine one.

**Regime is measured, not glanced at.** From **10:00 to 10:30 ET** the robot samples the SPY + VIX regime repeatedly and, at 10:30, latches the **majority verdict** for the rest of the session. A split decision breaks toward the more conservative regime. The latch is frozen — the robot cannot talk itself into buying at 11:15 because SPY twitched across its 20-day SMA.

> **Backtest caveat:** the playbook's published +0.11%/trade figure was measured on the **Nasdaq-100**. The live universe is now the 83-name tech+electronics list (plus BRK.B), which that backtest does not cover — treat the figure as historical context for a different universe, not as a forecast for this one. Set `PLAYBOOK_NDX_UNIVERSE_SOURCE = 'ndx100'` to return to the backtested configuration.

**Wide scan, narrow buy list.** The whole universe is measured and scored every cycle — nothing is skipped — but only the **top 25** are eligible to be bought. Ranking uses the operator composite (relative dollar volume, 20-day momentum, market-cap proxy), z-scored across the candidates so no one factor's raw units dominate, and is applied *after* the liquidity and momentum filters so the 25 slots go to names that already qualify. A name ranked 26th is not bought even with a perfect setup, and the leaders will tend to recur day to day — that is what ranking does. On an operator override day the shortlist shares the hour with the BRK.B sleeve and is capped at half the account — see [Override-day BRK.B deployment sleeve](#override-day-brkb-deployment-sleeve).

**The rules, in order.** Every buy must clear all of these, in this sequence:

| # | Gate | Rule |
|---|---|---|
| 1 | **Clock** | 10:30–11:30 AM Eastern. Outside it, no order is placed — checked at the top of the cycle *and* again immediately before `submit_order` |
| 2 | **Regime** | Latched at 10:30 from samples taken 10:00–10:30. Bull or sideways trades; bear, panic and unmeasured do not |
| 3 | **Universe** | 83 names (NASDAQ + NYSE), mid cap and up: 82 technology, computer and consumer-electronics names plus BRK.B |
| 4 | **Liquidity** | ≥ $20M average daily dollar volume |
| 5 | **Momentum** | Positive 20-day momentum |
| 6 | **Shortlist** | Ranked by dollar volume + 20-day momentum + market-cap proxy; only the **top 25** remain eligible |
| 7 | **Setup** | `dip_20d` must fire: ≥1% off the 3-hour high and turning up on the current bar |
| 8 | **Daily cap** | At most 25 positions for the day, cash split equally |

**Per regime:**

| Regime | Setup | Stop | Target | Max/day |
|---|---|---|---|---|
| **Bull** | `dip_20d` | 2% | 3% | 25 |
| **Sideways** | `dip_20d` | 2% | 3% | 25 |
| **Bear** | `gap_reversal` | 2% | 3% | 5 — *configured but dormant; the window gate ends the cycle before the playbook is consulted* |
| **Panic / unknown** | — | — | — | 0 |

Bull and sideways are deliberately identical: a bull day buys exactly the way a sideways day does. The regime decides only **whether** the day trades, not **how**.

> **A consequence worth knowing:** `dip_20d` needs a pullback of at least 1% off the 3-hour high. On a strong bull morning names often grind upward without pulling back that far — which is exactly when the setup will *not* fire. Bull days may therefore produce *fewer* fills than sideways days, not more.

The window is an **entry** gate only. Stops, the profit monitor, the chandelier trail, scale-outs, and the close sweeps are never gated by it — an open position can always leave, at any hour, in any regime. The check is enforced twice: once at the top of the buy cycle, and again immediately before `submit_order`, because a scan can run for minutes and the window can close underneath it.

### Override-day BRK.B deployment sleeve

Unblocking the regime says *trade a day the robot would have sat out*. On such a day, spreading the account thinly across 25 speculative tech names is arguably the wrong shape of risk — so the deployment hour splits into two sleeves instead, with one of them in Berkshire Hathaway Class B.

This behaviour exists **only** while the override is armed **and** the clock is inside 10:30–11:30 ET. On an ordinary bull or sideways day nothing here applies, and BRK.B is simply another universe member competing for a top-25 slot on merit.

| BRK.B today | BRK.B leg | Top-25 leg |
|---|---|---|
| **Bullish**, with upward momentum | **50% of buying power**, in one market order | **50% of account value** |
| **Bearish** (or unmeasurable) | not bought at all | **50% of account value** — the other half stays in cash |

Note the second row: a bearish BRK.B does **not** hand its half to the shortlist. An unblocked bear or panic day is exactly the day not to be fully invested in 25 names, so the unused sleeve is left in cash deliberately.

**What "bullish with upward momentum" means.** Read off the daily tape, two conditions are **required** and both must hold:

- price **above yesterday's close** — up on the day
- **MACD(12, 26, 9) line above its signal** — momentum pointing up

…plus at least **4 of these 6** secondary confirmations:

| Confirmation | |
|---|---|
| Close above SMA20 | Close above its 20-day average |
| SMA20 above SMA50 | Short average above the long one |
| RSI(14) above 50 | Not in the lower half of its range |
| MACD histogram positive | The spread is on the right side of zero |
| 5-day return positive | Up over the week |
| 20-day return positive | Up over the month |

A tape that cannot be read at all counts as **not bullish**. An unmeasurable name does not get half the buying power on a day you have already overruled the regime by hand.

**The sleeve tile.** On an override day the Primary Deployment tile grows a sleeve block showing the verdict and dollars spent against each leg's budget, so you can see at a glance which half went where:

| Readout | Shows |
|---|---|
| Tag | `BRK.B BULLISH` (green), `BRK.B BEARISH — SKIPPED` (red), or `BRK.B UNMEASURED — SKIPPED` |
| **BRK.B leg** | Spent vs budget, or "not buying BRK.B today" |
| **Top 25 leg** | Spent vs budget, greyed once the leg is exhausted |

**Honest note on what the sleeve bypasses.** The BRK.B leg is an **operator directive, not a brain decision**. When the override is armed and BRK.B reads bullish, BRK.B is bought even if the ML score, the backtest brain and the `dip_20d` setup never asked for it — the bullishness test above is the gate standing in for them. If you would rather BRK.B also had to earn its way through the scoring chain, set `BRKB_OVERRIDE_MODE = 'rank_only'` and it will only be bought when it surfaces as a candidate on its own merits, still at the 50% size.

Everything else still applies to the BRK.B order: the blacklist, the trade governor, the day-trade check, and the submit-time re-check of the deployment window. The sleeve touches **no exit path** — a BRK.B position leaves through the same hard stop, chandelier trail, profit monitor and close sweep as anything else. And the sleeve order is submitted **first**, before the shortlist, because both legs draw on the same buying power.

Budgets track **real fills**, not estimates: every fill is booked against its sleeve, and each shortlist order re-reads its remaining headroom immediately before submit, so earlier orders in the same pass cannot overspend the half.

> **Buying power is not equity.** The BRK.B leg is 50% of `buying_power`, which on a margin account is larger than account value — while the top-25 leg is 50% of equity. That asymmetry is intentional, but it means the two legs are struck from different numbers. Change `BRKB_OVERRIDE_BP_FRACTION`'s source in `brkb_override_plan` if you would rather both halves came off equity.

#### The override is hidden by default

The button is a safety gate with a switch on it, so it is not on screen until you deliberately put it there. Out of the box the tile shows only a note:

> 🛑 The regime override control is hidden. Enable *Show "Unblock Regime Today" button* in Settings to reveal it.

Settings → **🛑 Operator Override** carries the sliding switch that reveals it:

![Settings — Operator Override](docs/images/29-settings-operator-override.png)

Flipping it on is what puts the button on the tile. There are then **two** confirmations between a fresh browser and an unblocked bear day, and they are the same dialog both times — a 3.5-inch red stop sign over:

> **Stop to think because Bear Market means No Profit is going to be made in the market today in general. Do you still want to proceed?**

…with **Yes, proceed** and **No, cancel**.

| Action | Warning? | Effect of "Yes" |
|---|---|---|
| Flipping the Settings switch **on** | 🛑 yes | The button appears. **Nothing is unblocked** — the robot's behaviour is unchanged |
| Pressing **Unblock Regime Today** | 🛑 yes | The regime veto is waived for today's ET date |
| Pressing **Re-block Regime** | no | Re-arming a safety gate is always allowed straight through |
| Flipping the Settings switch **off** | no | The button disappears. An override already armed **stays armed** — hiding the button is not the same as re-blocking |

Details worth knowing:

- Cancelling leaves the switch visibly **off**. The switch reverts the instant you click it and only moves once the warning is answered, so it can never show "on" over a hidden button.
- **Escape** is the same as *No, cancel*.
- The visibility choice is stored in **that browser only** (`localStorage`). It is never sent to the server, is not a robot setting, and does not appear in the Settings save batch — so revealing the button on your laptop does not reveal it on the machine running the robot, and a browser with storage disabled simply stays hidden.
- The stop sign is drawn as inline **SVG**, not the 🛑 emoji, because emoji width varies by platform font and could not be pinned to a real size. It is `min(3.5in, 70vw)` — 3.5 inches as CSS defines the inch (96px), shrinking on a phone rather than overflowing.

> Hiding the button does **not** disarm an override that is already running. If you armed it this morning and then hid the control, the robot is still unblocked until the ET date roll. Re-block first, then hide.

### Account · Market Regime · Trade Governor · Brains Health

The header row. Account carries equity, buying power, cash, exposure, effective BP, and margin health. Market Regime shows the live bull/bear/sideways/panic call with VIX, the weak-bull downgrade flag, and the playbook that regime selects. Trade Governor shows whether new entries are permitted at all, the consecutive-loss count, cooldown, and daily profit lock. Brains Health is the one-line status of all seven specialist brains plus the 24-hour retrain scheduler.

| | |
|---|---|
| ![Account](docs/images/03-account.png) | ![Market regime](docs/images/04-market-regime.png) |
| ![Trade governor](docs/images/05-trade-governor.png) | ![Brains health](docs/images/06-brains-health.png) |

### Nasdaq Bull-Day Odds

The probability that today closes green for the Nasdaq, built from trailing 12-month QQQ closes, broken out by weekday, with the live intraday percentage and an explicit reliability warning. The weekday edge is small and the tile says so — it is a tie-breaker, not a signal.

![Nasdaq bull-day odds](docs/images/07-nasdaq-bull-day-odds.png)

### Nasdaq Trading Days — Last 12 Months

Twelve months of trading days as a heat calendar. Brightness is the size of the move, green is up, red is down, the best two weekdays by two-year average return are highlighted, and today is ringed. It makes seasonal and weekday patterns visible at a glance instead of buried in a backtest log.

![Nasdaq trading days calendar](docs/images/08-nasdaq-trading-days-calendar.png)

### Live Positions · Profit Monitor · Order History

Per-position entry, live price, gain, and chandelier stop. The Profit Monitor tracks peak price and whether the trailing logic has **armed**, **touched** profit (sub-arm but printed a gain — a round-trip rescue candidate), or is still watching.

| | |
|---|---|
| ![Live positions](docs/images/10-live-positions.png) | ![Profit monitor](docs/images/11-profit-monitor.png) |

**Order History** (`order_ledger.py`) replaces the old Recent Trades tile. Every order the robot sends to Alpaca passes through it, whichever brain sent it: the NYSE Trading Floor, the main strategy, the Brain Room, trailing stops, scale-outs, sweeps and SELL ALL. Each row shows who ordered it, why, the real filled shares and price from Alpaca, the profit, and WIN or LOSS. Orders Alpaca refused are listed too.

- **Win / loss count:** today, all recorded trades, and separately for each buyer. A trade counts once, when its last shares are sold, with its partial sales added in. NYSE floor and Brain Room trades now also count in each stock's own win / loss record, which Kelly sizing and the losing-stock mute use. They do not trip the trade governor's loss-streak pause or the 72-hour blacklist.
- **Older trades:** the first start imports up to 500 past orders from Alpaca, and each later start adds orders that filled while the robot was off. A sale whose buy is older than that shows no profit and is not counted.
- **Files:** `order_history.sqlite3` keeps everything. `trade-orders.log` has one line per order event and `nyse-trading-floor.log` has the floor's whole dialogue; both start a new file daily and keep 7 days.

### 72h Auto Blacklist · Permanent Blacklist · Muted

Three layers of "do not touch this symbol." A losing close auto-blacklists for 72 hours. The permanent list is yours to curate. Mute is statistical: once a symbol has 5+ trades with negative P&L and a win rate under 30%, it goes quiet for 24 hours. All three are editable from the dashboard.

| | | |
|---|---|---|
| ![72h auto blacklist](docs/images/13-auto-blacklist-72h.png) | ![Permanent blacklist](docs/images/14-permanent-blacklist.png) | ![Muted symbols](docs/images/15-muted-symbols.png) |

### Daytrade Brain — Symbol Scans

Every scanned symbol with price, RSI, MACD histogram, momentum, trend direction, the chandelier level, and the day-trade brain's win probability with how many samples back it.

![Daytrade brain symbol scans](docs/images/16-daytrade-brain-scans.png)

### Monitored Symbols

The scanner's live watchlist with the full indicator set, cached so the 1 Hz broadcast stays cheap.

![Monitored symbols](docs/images/17-monitored-symbols.png)

### Profit Monitor Daytrade Tile

Per-position cards: quantity, entry, current, peak, dollar and percent P&L, and sector. Green border for a winner, red for a loser, so a losing book is obvious from across the room.

![Profit monitor daytrade tile](docs/images/18-profit-monitor-daytrade.png)

### Brain Suite

The seven specialist brains as cards — volatility regime, capital allocator, profit growth, risk sentinel, correlation guard, day-trade brain, chandelier brain — each with its trained/cold state, its current recommendation, and its update count.

![Brain suite](docs/images/19-brain-suite.png)

### Timing Brain — Frozen Foundation

The neural timing brain's status: foundation layer frozen with a SHA so you can verify it has not drifted, trainable head parameter count, head version, stored sample count, buy threshold, and the last retrain report — accepted or rejected, with win rate, Sharpe, validation loss, max drawdown, and weight drift.

![Timing brain](docs/images/20-timing-brain.png)

### Trade Decision Transcript

The desks arguing, in order, in plain English. Every call, observation, approval, and veto for every candidate, timestamped and attributed to the brain that said it.

![Trade decision transcript](docs/images/21-trade-decision-transcript.png)

### Brain Room — Trading Floor

The robot's memory, and your command line into it. Losing closes post lessons, winning closes post observations, retrains post training notes. You type commands back: `status`, `pause`, `resume`, `sell_all`, `blacklist SOUN 8h`, `unblacklist`, `clear`, `help`.

![Brain room trading floor](docs/images/22-brain-room-trading-floor.png)

### Composite Grade — Ranking, and Buy Orders Placed

Every symbol scored this scan, with the grade broken into its components: brain probability, momentum across 24h/10d/20d/90d, weekday favorability, and prior trade history on that symbol. The second tile freezes the grade as it stood at the moment each buy actually filled — which is what lets you check later whether the grade meant anything.

![Composite grade ranking](docs/images/23-composite-grade-ranking.png)

![Composite grade fills](docs/images/24-composite-grade-fills.png)

### Decision Log

One row per candidate, with the full reason stack from every gate that touched it. When the robot does not buy, this tile tells you exactly which gate stopped it.

![Decision log](docs/images/25-decision-log.png)

### Trade Intelligence

Logged, completed, and open trades; rolling 30-day win rate and average return; model calibration; and the best and worst symbols with their position-size multipliers.

![Trade intelligence](docs/images/26-trade-intelligence.png)

### Settings

Roughly thirty live knobs — manager strictness, chandelier mode and ATR multiple, backtest brain thresholds, Brain B/D/F modes, cooldowns, profit lock, mute thresholds, screener options, playbook toggles. Changes batch and apply on **Save All** with no restart.

![Settings](docs/images/27-settings.png)

### Robot Control

Pause new entries, resume, sell everything at market, or emergency stop (pause plus liquidate). Both destructive buttons confirm first.

![Robot control](docs/images/28-robot-control.png)

---

<a id="nyse-trading-floor"></a>
## 🏛️ NYSE Trading Floor Dialogue (XGBoost · TensorFlow · scikit-learn · C++23)

![NYSE Trading Floor Dialogue](docs/images/30-nyse-trading-floor.png)

<sub>*Rendered from the real tile with sample dialogue.*</sub>

A second buying desk that runs beside the main strategy. Every minute during the regular session a room of brains discusses the next stock buy, out loud, on the dashboard's **NYSE Trading Floor Dialogue** tile. It scans the robot's buy list 12 names at a time, rotating each round.

**Stock data:** 1-minute bars come from **Alpaca** (IEX feed) first. Any stock Alpaca has no current bars for is filled in from **yfinance**. Live bid/ask and trade prints come from Alpaca only, because yfinance has no order book, so a stock without a live Alpaca quote is never bought. The dialogue names the feed in use, and when no stock can be scored it lists the reason for each one. No Kalshi data is used.

| Brain | What it looks at |
|---|---|
| **Momentum Brain** | RSI above 65, Chandelier Exit on BUY, and the MACD histogram in a red trough turning green (below zero, rising two bars) |
| **Order Book Brain** | share of size on the bid in the live IEX quote (≥ 60%) and share of buying in the last 3 minutes of prints by the tick rule (≥ 55%) |
| **XGBoost Brain** | gradient-boosted trees trained on 1-minute history |
| **TensorFlow Brain** | neural network trained on the same history |
| **scikit-learn Brain** | histogram gradient boosting trained on the same history |
| **Floor/Ceiling Brain** | support / resistance from the last 20 one-minute bars. Adds one BUY vote when the price dips to its floor, and skips a buy when the ask is in the top 10% of the range, right under the ceiling |
| **Rock Bottom Brain** | with **Buy only at rock bottom** ON, banks each BUY vote (up to 4 hours) and buys it in the middle of the next MACD red trough |
| **Risk Manager** | **buying hours 10:00 AM – 3:15 PM Eastern** (switch); no buys the first 5 or last 20 minutes of the session; pattern-day-trader guard (accounts under $25,000 with 3 day trades); max 3 floor positions; $50 daily loss limit; thin markets (spread > 0.30% or < 20 prints in 3 minutes); blacklist; already-held stocks; and the cash cap below |
| **Floor Chair** | buys only when the Order Book Brain agrees, a voting model brain agrees (or Momentum when no model can vote), and a majority of voting brains agree |
| **Execution Desk** | fractional market buy |
| **Exit Desk** | with a MACD climax switch ON (the default): sells only at that green-bar climax or the 1% stop loss. With both climax switches OFF: +0.6% take profit, −0.6% stop, momentum fade (peaked ≥ +0.25% then gave back 0.20%), or a 15-minute time cut. Keeps managing open floor positions even with buying OFF |

### Controls on the tile

| Control | What it does |
|---|---|
| **BUYING ON / OFF** | Lets the floor place orders. **Starts OFF.** |
| **Buy order $ per order** + **Save** | Dollar amount of each floor buy. **$1 default**, $1–$10,000 |
| **KELLY ON / OFF** | ON: each buy is one-third Kelly of equity from that stock's own closed-trade record, capped at 5% per position. Stocks with fewer than 10 closed trades, or no edge on record, use the dollar box. **Starts OFF** |

### Strategy switches

The same stock strategy and rules as the Kalshi metals robot. All are saved in `nyse_floor_state.json`.

| Switch | Starts | What it does |
|---|---|---|
| **Buying hours 10:00 AM – 3:15 PM Eastern** | ON | The floor buys only in these hours, on NYSE market days (`pandas_market_calendars`: holidays skipped, stops early on half days). OFF: from 5 minutes after the open until 20 minutes before the close. Never limits selling |
| **1st MACD climax** | ON | Sell at the top of the first MACD green-bar wave after the buy, with **$0.01 or more** of profit on the position. Under $0.01, wait for the next climax |
| **2nd MACD climax** | OFF | Sell at the second wave instead, same $0.01 minimum. Only one climax switch can be ON |
| **1% stop loss** | ON | Sell 1% under the entry price. Works only while a climax switch is ON |
| **Sell during current green wave** | ON | Bought mid green wave: that wave counts as the first one. OFF: skip that wave |
| **Buy only at rock bottom** | OFF | Bank BUY votes and buy in the middle of the next MACD red trough |

The climax is read on 1-minute bars; while the histogram is green the Exit Desk also checks 5-second candles every 5 seconds. With a climax switch ON there is no time cut, so a floor position can be held for hours, and with the stop loss OFF a losing one has no floor exit at all. The main strategy's own profit monitor and stops leave floor positions to the Exit Desk, but the 3:45 PM closing sweep, the stale-position exit and **SELL ALL** still apply. If the Exit Desk stops checking for 90 seconds, the main strategy's exits take over.

These hours apply to the NYSE Trading Floor. The main strategy keeps its own 10:30–11:30 AM [deployment window](#primary-deployment-one-hour-buy-window).

Every order size, from the box or from Kelly, is trimmed to available cash / buying power minus the $5 reserve, and the dialogue shows the arithmetic. These three controls are saved in `nyse_floor_state.json` and survive restarts. The header badge shows open floor positions and today's floor P/L.

### How the models learn

The models train on the same features they score live: 22 candle features on 1-minute bars plus the same 22 on rolling 5-minute bars. Each minute is labelled 1 when price reaches +0.6% within 15 minutes before touching −0.6%. Training uses the oldest 80% of time and tests on the newest 20%, which the model never saw. A model that does not beat the base rate there is shown as *advisory only* and does not vote. Training runs on the first start and every weekday at 4:20 PM ET; `python3 train_stock_models.py` (options `--days`, `--symbols`) runs it by hand. Models are saved in `nyse_models/`.

The feature and order-flow math runs in a **C++23** engine (`cpp/stock_engine.cpp`), compiled automatically by `build_cpp.sh`. The numpy reference in `stock_ml.py` gives identical numbers (tested to 1e-9) and takes over when there is no compiler.

### Floor settings (environment variables)

| Variable | Default | What it does |
|---|---|---|
| `NYSE_FLOOR_DOLLARS` | `1` | Starting buy amount until the dashboard box is saved |
| `NYSE_FLOOR_MAX_OPEN` | `3` | Floor positions open at once |
| `NYSE_FLOOR_MAX_DAILY_LOSS` | `50` | Floor stops buying for the day after this loss ($) |
| `NYSE_FLOOR_CASH_RESERVE` | `5` | Cash kept back from every floor buy ($) |
| `NYSE_FLOOR_TAKE_PROFIT_PCT` | `0.6` | Take profit (%), both climax switches OFF |
| `NYSE_FLOOR_STOP_LOSS_PCT` | `0.6` | Stop loss (%), both climax switches OFF |
| `NYSE_FLOOR_FADE_ARM_PCT` / `NYSE_FLOOR_FADE_GIVEBACK_PCT` | `0.25` / `0.20` | Momentum-fade exit (%), both climax switches OFF |
| `NYSE_FLOOR_TIME_CUT_MIN` | `15` | Time cut (minutes), both climax switches OFF |
| `NYSE_FLOOR_SCAN` | `12` | Symbols scored per round |

Files: `nyse_floor.py` (floor, brains, Alpaca adapter), `macd_climax.py` (climax and rock bottom), `floor_ceiling.py` (support / resistance), `stock_ml.py` (features, labels, model loading), `train_stock_models.py`, `cpp/stock_engine.cpp`, `build_cpp.sh`, tests in `test_nyse_floor.py` (`python3 -m pytest -q test_nyse_floor.py`, no Alpaca account needed).

---

<a id="position-sizing"></a>
## 📐 Position sizing: Kelly, ATR and the $5 cash reserve

**Main strategy.** With **Kelly position sizing** ON (Settings tile, on by default, saved across restarts), a stock with 10+ closed trades — at least one win and one loss — is sized at one-third of classic Kelly × equity, capped at 5% of equity. Stocks without that history, or with a non-positive Kelly, use ATR risk sizing. Turn the switch OFF to use ATR sizing for everything.

**NYSE Trading Floor.** Its own **KELLY** switch on the floor tile (off by default) uses the same Kelly math; otherwise the **Buy order $ per order** box.

**The cash cap applies to all of them.** After the size is worked out, every buy — Kelly, ATR, the floor, and orders placed from the Brain Room — is trimmed to the smaller of available cash and buying power, minus a **$5 reserve** (`CASH_BUFFER`). The order is shrunk to fit rather than skipped; it is skipped only when less than $1 is left above the reserve. Using the smaller of cash and buying power means no buy reaches into margin, even with `ACCOUNT_MODE = 'margin'`.

---

## 💡 The features that actually move the needle

A lot of this robot is instrumentation. These are the parts that change outcomes.

### 1. The round-trip rescue — the single highest-value fix

The profit monitor used to do nothing until a position crossed +0.5%. A trade that ran to +0.35% and reversed was left to the hard stop, and a small winner became a real loser. Now state is seeded on the **first tick**: peak price is tracked from the start, a `touched_profit` flag latches at +0.2%, and if a position that touched profit falls back to breakeven it exits immediately.

**Why it matters:** giving back a gain is the most common way a day-trading bot bleeds. This turns a category of losses into scratches. Watch it on the Profit Monitor tile — the yellow `TOUCHED` state is this rule arming.

### 2. First-reversing-bar MACD entry, not a confirmed cross

Waiting for a confirmed MACD cross means entering after the move has already extended. This robot triggers on the first bar where the histogram turns up out of the red trough, paired with the Chandelier Exit direction flip. Noisier, earlier, and the entry is nearer the bottom of the dip.

**Why it matters:** for a 5-minute pop, three bars of confirmation is the whole trade.

### 3. Pre-trade backtest on the symbol in front of you

Before any buy, the robot replays its own entry and exit rules on that symbol's recent history — 120 days and 5 days — and vetoes if the regime-weighted win rate falls below 50%. It abstains rather than guessing when there are fewer than 20 samples.

**Why it matters:** it is the difference between "this setup looks good" and "this setup has actually worked on this symbol."

### 4. The early-morning gate

No new entries before 10:05 ET unless the candidate is both below yesterday's close and down at least 2%. The first 35 minutes are thin, volatile, and full of fakeouts; this restricts early buying to genuine overnight dislocations.

**Why it matters:** it removes a whole class of trades that look like momentum at 9:40 and are reversion by 9:55.

### 5. Chandelier ATR trail + bad-news stop tightening

The chandelier stop sits between the deep hard stop and the profit monitor, ratcheting up only, never down. When rolling negative news sentiment on an owned position crosses the threshold, the stop immediately tightens to 0.3% under current price.

**Why it matters:** it defends capital against the single-headline drop that technicals cannot see coming.

### 6. Three layers of "stop trading this"

The 72-hour auto blacklist after a losing close, the statistical mute at 5+ trades with sub-30% win rate, and the Trade Governor's consecutive-loss cooldown and daily profit lock.

**Why it matters:** most bad days are one bad symbol traded repeatedly, or a losing streak the operator did not stop. These stop it without you watching.

### 7. Market orders, always

No resting limit orders. During peak intensity an unfilled limit is a missed trade, and a missed exit is worse than a few cents of slippage.

**Why it matters:** fill certainty beats fill price on a 5-minute hold.

### 8. The frozen foundation

The timing brain's foundation layer is hand-weighted, frozen, and SHA-verified. Only the head retrains. Retrains are evaluated and **rejected** if validation loss, win rate, or drawdown degrade.

**Why it matters:** a model that silently drifts is worse than no model, because you keep trusting it. The Timing Brain tile shows you the SHA and the accept/reject verdict every time.

### 9. The Decision Log

Every candidate, every gate, every reason. When the robot has a quiet day, this is where you find out whether it was correctly cautious or incorrectly throttled.

**Why it matters:** you cannot tune what you cannot see. This is the tile that turns "it barely traded today" into a specific, fixable cause.

---

## ⚙️ Configuration reference

The constants live near the top of the `.py` file; the dashboard-editable ones are in the Settings tile and apply without a restart.

| Setting | Default | What it does |
|---|---|---|
| `CHANDELIER_MODE` | `armed` | `armed` / `shadow` / `off` for the ATR trailing stop |
| `CHANDELIER_ATR_MULT` | `3.0` | ATR multiple below the peak (LeBeau default) |
| `CHANDELIER_MIN_HOLD_SECS` | `300` | Grace period so entry noise cannot stop you out |
| `PROFIT_TOUCHED_PCT` | `0.002` | Gain that latches the round-trip rescue |
| `ROUND_TRIP_EXIT_GAIN` | `0.0` | Exit level once rescue is latched (breakeven) |
| `BACKTEST_BRAIN_MODE` | `armed` | Pre-trade backtest veto |
| `BACKTEST_MIN_WIN_RATE` | `0.50` | Regime-weighted win-rate floor |
| `BACKTEST_MIN_SAMPLES` | `20` | Below this the backtest abstains |
| `PRIMARY_DEPLOYMENT_START_ET` | `10:30` | Opens the one-hour buy window |
| `PRIMARY_DEPLOYMENT_END_ET` | `11:30` | Closes it — no order is placed after this |
| `PRIMARY_DEPLOYMENT_REGIMES` | `('bull','sideways')` | Regimes allowed to buy; everything else buys nothing |
| `REGIME_SAMPLE_START_ET` | `10:00` | Regime sampling begins |
| `REGIME_ASSESS_ET` | `10:30` | Majority verdict is latched for the session |
| `PLAYBOOK_NDX_UNIVERSE_SOURCE` | `tech` | `tech` = 83 names (82 tech+electronics, plus BRK.B), `ndx100` = full Nasdaq-100 |
| `DAILY_MAX_POSITIONS` | `25` | Positions per day on a tradable (bull or sideways) day |
| `PLAYBOOK_RULES['bull']` | `dip_20d, 2%, 3%, 25` | Bull-day rule — an exact copy of the sideways rule |
| `PLAYBOOK_RULES['sideways']` | `dip_20d, 2%, 3%, 25` | Sideways-day rule |
| `MAX_NEW_POSITIONS_PER_CYCLE` | `25` | Positions opened in one pass |
| `MAX_CASH_FRACTION_PER_ORDER` | `1/25` | Cash split equally across the 25 slots |
| `BULL_BUY_WINDOW_START/END` | `10:30` / `11:30` | Legacy bull-v8 window, aligned to the deployment hour |
| `NDX_TOP_N_MODE` | `armed` | `armed` = only the top-ranked names may be bought, `off` = whole universe |
| `NDX_TOP_N` | `25` | How many ranked names are eligible to buy |
| `BRKB_OVERRIDE_MODE` | `armed` | `armed` = buy BRK.B on a bullish override day, `rank_only` = only when it earns a candidate slot itself, `off` = disable the sleeve |
| `BRKB_SYMBOL` | `BRK-B` | The sleeve name, in internal yfinance form (sent to the broker as `BRK.B`) |
| `BRKB_OVERRIDE_BP_FRACTION` | `0.50` | Share of **buying power** into the BRK.B leg |
| `BRKB_TOP25_EQUITY_FRACTION` | `0.50` | Share of **account value** left for the top-25 leg |
| `BRKB_MIN_BULL_CONDITIONS` | `4` | Secondary confirmations required (of 6) on top of the two mandatory ones |
| `BRKB_BULL_CACHE_TTL_SEC` | `300` | How often the BRK.B daily tape is re-read |
| `EARLY_MORNING_CUTOFF_ET` | `10:30` | When the early gate opens fully |
| `EARLY_MORNING_MIN_DROP_PCT` | `0.02` | Required dislocation before the cutoff |
| `BRAIN_B_MODE` / `BRAIN_B_MIN_SAFE` | `armed` / `0.40` | Risk brain veto and its threshold |
| `BRAIN_D_MODE` | `shadow` | Portfolio manager — nudges size, never vetoes |
| `BRAIN_F_MODE` | `armed` | Bullish picker score bump |
| `BAD_NEWS_STOP_THRESHOLD` | `0.20` | Negative sentiment that tightens the stop |
| `CONSEC_LOSS_COOLDOWN` | `5` | Losses in a row before a 30-minute cooldown |
| `DAILY_PROFIT_LOCK_PCT` | `0.03` | Lock the day after +3% on session-start equity |
| `PERSYMBOL_MUTE_WINRATE` | `0.30` | Mute threshold once a symbol has 5+ trades |
| `USE_KELLY_SIZING` | `True` | Kelly position sizing (dashboard: Settings → **Kelly position sizing**) |
| `KELLY_SCALE` | `1/3` | Fraction of classic Kelly used |
| `KELLY_MIN_TRADES` | `10` | Closed trades in a stock before Kelly sizes it |
| `KELLY_MAX_FRACTION` | `0.05` | Kelly cap per position (share of equity) |
| `CASH_BUFFER` | `5.00` | Reserve kept back from every buy; sizes are capped to cash / buying power minus this |
| `ORDER_MIN_DOLLARS` | `1.00` | Per-order minimum (Settings tile) |

---

## 🔧 Troubleshooting

**Dashboard shows "disconnected"** — the bot is not running, or the dashboard did not start. Check the terminal for the `[dashboard] open https://…:8765/` line and open that exact address. If you are signed out, the page opens the sign-in page by itself.

**`ImportError: libta_lib.so.0`** — the C library is not installed or `ldconfig` was not run. Redo step 1.

**All brain tiles read "cold" or show dashes** — pretraining has not finished. Watch the terminal; it logs each brain as it completes. The models persist after the first run.

**TensorFlow reinstalls itself on startup** — expected. The bot detects whether an NVIDIA GPU is present and swaps between `tensorflow` and `tensorflow-cpu` before the first import, then restarts itself once with a guard against loops.

**It barely trades** — read the Decision Log tile. Usually it is the early-morning gate, the backtest veto, or the Trade Governor cooldown, and the log names which one.

**NYSE Trading Floor tile says "Unavailable"** — the floor did not start. The terminal logs `[nyse floor] could not start:` with the reason; `NYSE_FLOOR_DISABLED=1` also turns it off.

**A floor model brain says "advisory only"** — it did not beat the base rate on the newest 20% of history, so it does not vote. That is the safeguard working; it retrains every weekday after the close.

**`C++23 build failed; using numpy`** — no compiler, or one older than GCC 13. The floor still works with identical numpy math. Install `build-essential` and restart to use the native engine.

**"None of the 12 stocks could be scored this round"** — the same line gives the reason per stock: blacklist, no bars from Alpaca or yfinance, no live Alpaca bid/ask, or a thin market.

**The floor votes BUY but nothing happens** — check the tile's BUYING switch, then the Risk Manager's line just above: it names the cash, day-trade, position or loss limit that stopped it.

**Port already in use** — something else on the host is on 8765. Set `BOT_DASHBOARD_PORT` to a free port and pass the matching `?wsPort=` to the dashboard page.

---

## ⚠️ Risk Disclaimer

> ### 🛑 Trade at your own risk — or paper trade only
>
> - **Trade at your own risk.** Every trade this robot places is your decision and your responsibility.
> - **If you are not in a position to risk real money, use paper trading only** (`APCA_API_BASE_URL="https://paper-api.alpaca.markets"`). Paper trading uses no real money.
> - **The developer is not liable for any loss of investment**, lost profits, or any other financial loss or damage from using this software.
> - **No guarantee of profit.** You can lose some or all of the money you trade with.
> - **Not financial advice.** Nothing in this software or README is investment advice.
>
> **By running this robot with real money you accept all of these risks yourself. If you do not accept them, use paper trading only, without real money.**

This software is not affiliated with or endorsed by Alpaca Securities, LLC.

Automated trading involves substantial financial risk. Past performance, backtest results, machine-learning predictions, technical indicators, or historical expectancy **do not guarantee future results**.

This README describes the architecture and behavior implemented in the source code. It does **not** establish that the strategy is profitable, that it will outperform the market, or that the "Billionaire Strategy" will actually make anyone a billionaire. The screenshots show the dashboard rendered against a simulated feed and are **not** a record of trading results.

Backtests are approximations and cannot reproduce every aspect of live execution, including market impact, liquidity changes, slippage, latency, order rejection, gaps, and intraday price sequencing.

> **Use paper trading and thorough testing before risking real capital. Never risk money you cannot afford to lose.**

This software is provided on an "as-is" and "use-at-your-own-risk" basis without guarantees of profitability or uninterrupted operation. The developer is not responsible for financial losses or damages resulting from use of the software, to the fullest extent permitted by law.

**Trade at your own risk, or use paper-only trading without real money.**

---

## 📜 Third-Party Libraries and Attributions

Powered by the open-source giants: **alpaca-trade-api**, **alpaca-py**, **NumPy**, **pandas**, **pandas-market-calendars**, **pytz**, **ratelimit**, **schedule**, **SQLAlchemy**, **TA-Lib**, **yfinance**, **TensorFlow / Keras**, **Backtrader**, **importlib_metadata**, **SQLite**, and **CPython**. The Chandelier Exit indicator is Chuck LeBeau's, popularized in Pine Script by **everget**. Each library is the property of its respective copyright holders and is used under the terms of its own upstream license. All trademarks are property of their respective owners.

---

### *Your capital. Your robot.*
### **Let it hunt.**

## Trusted HTTPS for the dashboard

The robot sets up a free **Let's Encrypt** certificate by itself at startup —
only on the first run, or when the certificate is within 2 days of expiring.
Browsers trust it with no setup on your phone or computer.

- **Needs:** port 80 forwarded from the internet to the robot's machine, and
  your sudo password the first time if the robot is started in a terminal.
- **Address:** the robot detects its public IP. To use a domain instead, set
  `BOT_DASHBOARD_PUBLIC_ADDRESS=your.domain`.
- **Renewal:** automatic; the robot loads a renewed certificate within an hour
  without a restart.
- **Manual run** (same thing the robot does): `sudo bash setup_https_letsencrypt.sh <public-ip-or-domain>`
- **Turn off:** `BOT_DASHBOARD_LETSENCRYPT=0`.

Open `https://<that-address>:8765/`. The website login is still required.

### Fallback: the robot's own certificate authority

If Let's Encrypt can't be set up yet (for example port 80 isn't forwarded, or
sudo isn't available), the robot uses a certificate signed by its own private
certificate authority and retries Let's Encrypt once a day.

- The certificate authority (`dashboard_ca.pem`) is made once and is valid
  10 years. Install it one time on each phone or computer and Safari, Chrome
  and Firefox show the padlock.
- The dashboard certificate it signs (`dashboard_cert.pem`) names `localhost`,
  the computer's name, `127.0.0.1` and your LAN IP. It lasts 397 days and
  renews itself a week before it expires or when your LAN IP changes, and it
  stays trusted on devices that already installed the certificate authority.
- Keep `dashboard_ca_key.pem` private. It is in `.gitignore`.

To trust it on a device:

1. Start the robot, then open `https://<robot-ip>:8765/setup` (no login needed).
2. Check that the CA fingerprint on that page matches the one printed in the
   robot's terminal.
3. Download `/ca.crt` and follow the steps for your device on that page:
   - **iPhone / iPad:** open the page in Safari, download, then Settings →
     Profile Downloaded → Install, then Settings → General → About →
     Certificate Trust Settings → turn it ON.
   - **Mac:** double-click the file → Keychain Access → Trust → Always Trust.
   - **Windows:** double-click → Install Certificate → Local Machine →
     Trusted Root Certification Authorities.
   - **Linux Chrome / desktop Firefox:** certificate settings → Authorities →
     Import → tick "identify websites".
   - **Android:** Settings → Security → Encryption & credentials → Install a
     certificate → CA certificate.

To use a certificate file of your own instead of either option, set
`BOT_DASHBOARD_CERT` and `BOT_DASHBOARD_KEY`. The website login is required
with every option.

## Web server security (web_guard.py)

The dashboard web server is hardened against password guessing and denial-of-service attacks by `web_guard.py` (standard library only):

- **HTTPS:** TLS 1.3 only (AES-256-GCM / ChaCha20-Poly1305, forward secret), the strongest version Safari, Firefox and Chrome all support. If an old device cannot connect, run with `WEB_GUARD_ALLOW_TLS12=1` to also allow TLS 1.2 (ECDHE + AEAD ciphers only). Every server can share the same certificate on the same IP.
- **Password lockout:** 5 wrong passwords lock an IP for 15 minutes; each repeat lockout doubles, up to 24 hours. 10 wrong passwords for an account from any mix of IPs lock that account too, except for IPs that have signed in before, so an attacker cannot lock you out. Passwords are stored only as PBKDF2-SHA256 hashes with 600,000 rounds and a random salt. Only a few slow password hashes run at once, so a flood of sign-in attempts cannot max out the CPU.
- **Denial of service:** at most 128 open connections and 24 per IP, a per-IP request rate limit (429 responses, and a 10-minute ban for IPs that keep flooding), the TLS handshake in a worker thread with a 10 s timeout (one silent client cannot freeze the server), socket timeouts against slowloris, and oversized or negative request bodies refused with 413.
- **Headers:** HSTS, X-Frame-Options DENY, nosniff, Referrer-Policy, Permissions-Policy, and a CSP that blocks framing and plugins.
- **Sessions:** a good login stays signed in for 168 hours (7 days), also across robot restarts, or until **Log out** (top right) is pressed. Log out signs out that device only and does not stop the robot. Changing the username or password signs out every device. `dashboard_sessions.json` holds only hashes of the session cookies. HTTP Basic sign-in (`curl -u`) is no longer accepted.
