# BAS Trading (paper)

Six-agent paper-trading bot on live crypto (Coinbase) and global stock/ETF (Yahoo Finance) prices.
Simulated CAD balance. Fees, slippage and USD/CAD FX are included. Daily loss stop: -5% closes
everything and pauses until midnight (Toronto time).

Deploy: push this folder to GitHub, then on Render choose New > Blueprint and pick the repo.
Settings are env vars (see render.yaml / top of bot.py). ADMIN_TOKEN protects pause/reset.

Trading rules: crypto on 1-hour bars, stocks on 15-minute bars (CAD-listed only unless
INCLUDE_USD_STOCKS=1). Entries need a fresh breakout on a finished bar with a volume spike,
a 3R target at least 4x round-trip costs, max 2 crypto positions, a 3h cooldown per symbol
after an exit and at most 6 entries a day. Position size counts fees in the 1% risk.

Note: Render's free disk resets on redeploy/restart. To keep the paper account across restarts,
set REDIS_URL on the web service to the internal URL of the free Key Value store
(bas-trading-state). The free Key Value store keeps data in memory only, so the account still
resets if Render restarts the Key Value store itself.

Auto-deploy: every push to main runs .github/workflows/render-deploy.yml, which calls the
service's Render Deploy Hook (stored as the RENDER_DEPLOY_HOOK repo secret).
