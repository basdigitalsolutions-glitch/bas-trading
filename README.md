# BAS Trading (paper)

Six-agent paper-trading bot on live crypto (Coinbase) and global stock/ETF (Yahoo Finance) prices.
Simulated CAD balance. Fees, slippage and USD/CAD FX are included. Daily loss stop: -20% closes
everything and pauses until midnight (Toronto time).

Deploy: push this folder to GitHub, then on Render choose New > Blueprint and pick the repo.
Settings are env vars (see render.yaml / top of bot.py). ADMIN_TOKEN protects pause/reset.

Note: Render's free disk resets on redeploy/restart, which restarts the paper account.
