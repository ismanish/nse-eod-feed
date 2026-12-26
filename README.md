# End-of-day price feed (India, cash equities)

A small daily job reads the stock exchanges' public end-of-day files and keeps them here in a compact form,
so that a research script can load a year of daily prices in a few seconds from anywhere.

It holds prices and exchange notices only. No account data, no orders, no keys.

## What is here

| File | What it holds |
|---|---|
| `days/YYYY-MM-DD.csv.gz` | One file per trading session: `s,x,o,h,l,c,p,v,t` (symbol, exchange N/B or I for an index, open, high, low, close, previous close, volume, turnover in Rs crore) |
| `base.csv.gz` | The last 290 sessions of the liquid shares, already adjusted for splits and bonuses |
| `adjust.csv` | Price adjustments (splits, bonuses) that were applied |
| `actions.csv` | Exchange notices of splits, bonuses and similar |
| `events.csv` | Board meetings called to consider financial results |
| `flags.csv` | Shares on an exchange surveillance list |
| `renames.csv` | Ticker changes |
| `symbols.csv` | Symbol, exchange, ISIN, name, industry |
| `meta.json` | Newest session, list of sessions, days the exchange was closed, file sizes of the newest days |

## How it is built

`build_feed.py` (Python standard library only) runs on a schedule (`.github/workflows/feed.yml`).
It commits only when something changed. If a session cannot be read completely, the run fails and nothing is
committed, so a reader sees an older date rather than wrong numbers.

Sources: the NSE and BSE daily "bhavcopy" files, NSE index closes, the NSE daily report archive and the NSE
surveillance list.

## Notes

The data belongs to the exchanges and is kept here for personal research. It is end-of-day data, published after
the market closes. Nothing here is investment advice.
