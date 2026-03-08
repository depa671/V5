# ⚡ FX APEX Ultra v5 — Real-Time ICT/SMC Bot

Deploy free on **GitHub Pages** in 2 minutes. No server, no build tools, no cost.

## 🆕 What's New in v5

| Feature | Details |
|---|---|
| 📡 **Live Price Feed** | Twelve Data WebSocket — real-time bid prices for 8+ pairs |
| 📄 **Paper Trading** | Simulated execution vs live prices — full P&L, SL/TP auto-close |
| 🏦 **OANDA Read-Only** | View live balance, equity, open positions (never places orders) |
| 🚨 **Webhook Alerts** | Discord, Slack, Make.com, Zapier, n8n — universal JSON payload |
| 🔴 **LIVE Badge** | Every price and signal clearly marked LIVE vs SIM |

## 📁 Files

```
fxapex-ultra-v5/
├── index.html      ← App shell (8-screen UI)
├── app.js          ← All logic: ICT engine, feed, paper trading, broker, alerts, AI
├── style.css       ← Complete UI styles
├── sw.js           ← Service worker (offline, push)
├── manifest.json   ← PWA manifest
└── README.md
```

## 🚀 Deploy on GitHub Pages (2 minutes)

1. **Create repo** → github.com → New repository → Public → Create
2. **Upload files** → Add file → Upload files → drag all 5 files → Commit
3. **Enable Pages** → Settings → Pages → Source: Deploy from branch → main / root → Save
4. **Go live** → `https://YOUR-USERNAME.github.io/REPO-NAME/`

## 📡 Live Price Feed Setup

1. Go to **📡 Feed** tab in the app
2. Sign up free at [twelvedata.com](https://twelvedata.com) (takes 30 seconds)
3. Copy your API key → paste into the Feed tab → tap **Connect Live Feed**
4. Top 8 pairs stream live via WebSocket — remaining 20 use intelligent simulation

**Free tier:** 800 API credits/day · 8 WebSocket symbols · No credit card needed

## 🏦 OANDA Broker (Read-Only)

1. Log in at [oanda.com](https://www.oanda.com)
2. My Account → Manage API Access → Generate Personal Access Token
3. Copy token + Account ID → paste into **🏦 Broker** tab → Connect
4. View live balance, equity, open positions — FX APEX **never** places orders

> Use **Practice** environment first to test the connection safely.

## 🚨 Webhook Alert Setup

Paste any of these URLs into the **🔔 Alerts** tab:

| Service | How to get URL |
|---|---|
| **Discord** | Server Settings → Integrations → Webhooks → New Webhook → Copy URL |
| **Slack** | api.slack.com/apps → Incoming Webhooks → Add to Slack |
| **Make.com** | Create scenario → Webhook trigger → Copy URL → connect to Gmail/SMS |
| **Custom** | Any endpoint accepting `POST application/json` |

## 📄 Paper Trading

- Enable in **📄 Paper** tab → toggle ON
- Signals with ≥75% confidence auto-open paper positions
- Or tap **📄 Paper** button on any signal card manually
- SL and TP auto-close positions in real time
- Full P&L, win rate, drawdown tracking

## ⚠️ Disclaimer

Educational/demonstration tool only. ICT/SMC signals are generated for learning purposes. **Do not trade real money based on these signals** without independent verification and a licensed financial advisor.

## 🛠️ Local Development

```bash
git clone https://github.com/YOUR-USERNAME/REPO-NAME.git
cd REPO-NAME
python3 -m http.server 8080   # or: npx serve .
# Open http://localhost:8080 in Chrome
```

---
**FX APEX Ultra v5** · Real-Time · ICT/SMC · Paper Trading · OANDA · 28 Pairs · Webhook Alerts
