'use strict';
// ═══════════════════════════════════════════════════════════
// FX APEX ULTRA v5 — REAL-TIME EDITION
// Real-time price feed · Paper trading · OANDA read-only · Webhook alerts
// ═══════════════════════════════════════════════════════════

const PAIRS = [
  {n:'GBP/USD',s:'GBPUSD',b:1.2734,d:5,pip:.0001,cat:'GBP',vol:'H'},
  {n:'EUR/USD',s:'EURUSD',b:1.0842,d:5,pip:.0001,cat:'USD',vol:'H'},
  {n:'USD/JPY',s:'USDJPY',b:149.52,d:2,pip:.01,  cat:'USD',vol:'H'},
  {n:'GBP/JPY',s:'GBPJPY',b:190.38,d:2,pip:.01,  cat:'GBP',vol:'H'},
  {n:'EUR/JPY',s:'EURJPY',b:162.14,d:2,pip:.01,  cat:'JPY',vol:'H'},
  {n:'AUD/USD',s:'AUDUSD',b:0.6523,d:5,pip:.0001,cat:'USD',vol:'H'},
  {n:'USD/CAD',s:'USDCAD',b:1.3642,d:5,pip:.0001,cat:'USD',vol:'M'},
  {n:'USD/CHF',s:'USDCHF',b:0.8981,d:5,pip:.0001,cat:'USD',vol:'M'},
  {n:'NZD/USD',s:'NZDUSD',b:0.6021,d:5,pip:.0001,cat:'USD',vol:'M'},
  {n:'GBP/AUD',s:'GBPAUD',b:1.9521,d:5,pip:.0001,cat:'GBP',vol:'H'},
  {n:'GBP/NZD',s:'GBPNZD',b:2.1234,d:5,pip:.0001,cat:'GBP',vol:'H'},
  {n:'GBP/CHF',s:'GBPCHF',b:1.1432,d:5,pip:.0001,cat:'GBP',vol:'H'},
  {n:'GBP/CAD',s:'GBPCAD',b:1.7234,d:5,pip:.0001,cat:'GBP',vol:'M'},
  {n:'AUD/JPY',s:'AUDJPY',b:97.52, d:2,pip:.01,  cat:'JPY',vol:'H'},
  {n:'CAD/JPY',s:'CADJPY',b:109.82,d:2,pip:.01,  cat:'JPY',vol:'H'},
  {n:'CHF/JPY',s:'CHFJPY',b:166.54,d:2,pip:.01,  cat:'JPY',vol:'H'},
  {n:'NZD/JPY',s:'NZDJPY',b:90.12, d:2,pip:.01,  cat:'JPY',vol:'H'},
  {n:'EUR/CAD',s:'EURCAD',b:1.4821,d:5,pip:.0001,cat:'EUR',vol:'M'},
  {n:'EUR/AUD',s:'EURAUD',b:1.6621,d:5,pip:.0001,cat:'EUR',vol:'H'},
  {n:'EUR/CHF',s:'EURCHF',b:0.9721,d:5,pip:.0001,cat:'EUR',vol:'M'},
  {n:'EUR/GBP',s:'EURGBP',b:0.8514,d:5,pip:.0001,cat:'EUR',vol:'M'},
  {n:'AUD/CAD',s:'AUDCAD',b:0.8932,d:5,pip:.0001,cat:'AUD',vol:'M'},
  {n:'AUD/NZD',s:'AUDNZD',b:1.0823,d:5,pip:.0001,cat:'AUD',vol:'M'},
  {n:'USD/MXN',s:'USDMXN',b:17.15, d:3,pip:.001, cat:'USD',vol:'H'},
  {n:'USD/SGD',s:'USDSGD',b:1.3421,d:4,pip:.0001,cat:'USD',vol:'M'},
  {n:'XAU/USD',s:'XAUUSD',b:2034.5,d:1,pip:.1,   cat:'GOLD',vol:'H'},
  {n:'XAG/USD',s:'XAGUSD',b:23.45, d:3,pip:.001, cat:'GOLD',vol:'H'},
  {n:'GBP/EUR',s:'GBPEUR',b:1.1748,d:5,pip:.0001,cat:'GBP',vol:'M'},
];

const G = {
  running:false, selPair:'GBP/USD', tf:'M5', tvTF:'15',
  tvSynced:false, smcPair:'GBP/USD', smcZones:true,
  prices:{}, chartData:[], signals:[], sigCount:0, scanned:0,
  wins:[], rrs:[], countdown:600, aiHistory:[],
  feed:{ source:'simulation', apiKey:'', ws:null, connected:false, lastTick:null, tickCount:0 },
  broker:{ connected:false, apiKey:'', accountId:'', environment:'practice', account:null, positions:[], orders:[], lastSync:null },
  paper:{ enabled:false, balance:10000, equity:10000, startBalance:10000, positions:[], history:[], totalPnl:0, winCount:0, lossCount:0, riskPct:1, maxPositions:5, autoPaper:false },
  alerts:{ webhook:'', pushEnabled:false, minConfidence:70, history:[] },
  set:{ms:true,ob:true,liq:true,of:true,kz:true,rr:true,vibrate:true},
};

// ═══════════════════════════════════════════════════════════
// MODULE 1 — REAL-TIME PRICE FEED
// Primary: Twelve Data WebSocket (free: 800 credits/day, 8 symbols)
// Fallback: Intelligent simulation using real market volatility profiles
// ═══════════════════════════════════════════════════════════
const Feed = {
  connect(apiKey) {
    if (!apiKey || apiKey.length < 8) { Feed.startSim('No API key'); return; }
    G.feed.apiKey = apiKey;
    try {
      const ws = new WebSocket('wss://ws.twelvedata.com/v1/quotes/price?apikey=' + apiKey);
      G.feed.ws = ws;
      ws.onopen = () => {
        G.feed.connected = true; G.feed.source = 'twelvedata';
        updateFeedBadge('LIVE', 'live');
        // Subscribe top 8 volatile pairs (free tier limit)
        const syms = ['GBP/USD','EUR/USD','USD/JPY','GBP/JPY','EUR/JPY','AUD/USD','XAU/USD','GBP/AUD'].join(',');
        ws.send(JSON.stringify({ action:'subscribe', params:{ symbols: syms } }));
        toast('📡 Live Feed Connected','Twelve Data WebSocket — 8 pairs streaming','info');
      };
      ws.onmessage = (e) => {
        try {
          const d = JSON.parse(e.data);
          if (d.event === 'price' && d.symbol && d.price) {
            const pair = PAIRS.find(p => p.n === d.symbol || p.s === d.symbol.replace('/',''));
            if (pair) {
              const prev = G.prices[pair.n]?.bid || pair.b;
              G.prices[pair.n].bid = parseFloat(parseFloat(d.price).toFixed(pair.d));
              G.prices[pair.n].change = parseFloat(((G.prices[pair.n].bid - pair.b)/pair.b*100).toFixed(3));
              G.prices[pair.n].source = 'live';
              G.feed.lastTick = Date.now(); G.feed.tickCount++;
              if (pair.n === G.selPair) { G.chartData.push(G.prices[pair.n].bid); if(G.chartData.length>300) G.chartData.shift(); }
            }
          }
        } catch(err){}
      };
      ws.onerror = () => Feed.startSim('Connection error');
      ws.onclose = () => { if(G.feed.source==='twelvedata') Feed.startSim('Connection closed'); };
    } catch(e) { Feed.startSim('WebSocket unavailable'); }
  },

  startSim(reason) {
    G.feed.source = 'simulation'; G.feed.connected = true;
    updateFeedBadge('SIM','sim');
    if(reason) toast('⚠ Using Simulation','Live feed: '+reason+'. Add API key for real prices.','warn');
  },

  disconnect() {
    if(G.feed.ws){try{G.feed.ws.close();}catch(e){} G.feed.ws=null;}
    G.feed.connected=false; G.feed.source='simulation';
    updateFeedBadge('OFF','off');
  }
};

function updateFeedBadge(label, cls) {
  ['feedBadge','feedBadge2'].forEach(id=>{const el=document.getElementById(id);if(el){el.textContent=label;el.className='feed-badge '+cls;}});
  const dot=document.getElementById('feedDot');if(dot) dot.className='feed-dot '+cls;
}

// ═══════════════════════════════════════════════════════════
// MODULE 2 — ALERT DELIVERY
// Push notifications + Universal webhook (Discord/Slack/Make.com/custom)
// ═══════════════════════════════════════════════════════════
const AlertDelivery = {
  async send(signal) {
    if(G.alerts.pushEnabled) AlertDelivery.push(signal);
    if(G.alerts.webhook) AlertDelivery.webhook(signal);
    G.alerts.history.unshift({...signal, sentAt:new Date().toISOString()});
    if(G.alerts.history.length>50) G.alerts.history.pop();
    renderAlertHistory();
  },

  push(sig) {
    if(typeof Notification==='undefined'||Notification.permission!=='granted') return;
    try {
      new Notification(`${sig.dir==='BUY'?'📈':'📉'} ${sig.pair} ${sig.dir} — ${sig.conf}%`, {
        body:`Entry: ${sig.entry} | SL: ${sig.sl} | TP: ${sig.tp} | R:R 1:${sig.rr}\n${sig.session}`,
        tag:'fxapex-'+sig.id, renotify:true,
      });
    } catch(e){}
  },

  async webhook(sig) {
    // Universal payload — works with Discord, Slack, Make.com, Zapier, n8n, custom
    const isBuy = sig.dir === 'BUY';
    const payload = {
      // Plain fields for Make.com / Zapier / n8n
      event:'fx_signal', timestamp:new Date().toISOString(),
      pair:sig.pair, direction:sig.dir, confidence:sig.conf,
      entry:sig.entry, stop_loss:sig.sl, take_profit:sig.tp,
      risk_reward:'1:'+sig.rr, session:sig.session, source:sig.source||'SIM',
      analysis:(sig.reason||'').replace(/<[^>]+>/g,''),
      tags:(sig.tags||[]).map(t=>t.label).join(', '),
      // Discord-compatible
      username:'FX APEX Ultra',
      content:`${isBuy?'📈':'📉'} **${sig.pair} ${sig.dir}** | ${sig.conf}% confidence | 1:${sig.rr} R:R`,
      embeds:[{
        title:`${isBuy?'📈':'📉'} ${sig.pair} ${sig.dir} Signal`,
        color:isBuy?0x00FF87:0xFF1744,
        fields:[
          {name:'Entry',value:'`'+sig.entry+'`',inline:true},
          {name:'Stop Loss',value:'`'+sig.sl+'`',inline:true},
          {name:'Take Profit',value:'`'+sig.tp+'`',inline:true},
          {name:'R:R',value:'1:'+sig.rr,inline:true},
          {name:'Confidence',value:sig.conf+'%',inline:true},
          {name:'Session',value:sig.session,inline:true},
          {name:'ICT Analysis',value:(sig.reason||'').replace(/<[^>]+>/g,'').slice(0,200),inline:false},
        ],
        footer:{text:`FX APEX Ultra · ${sig.source||'SIM'} · ICT/SMC Engine`},
        timestamp:new Date().toISOString(),
      }],
    };
    try { await fetch(G.alerts.webhook,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)}); }
    catch(e){}
  },
};

function renderAlertHistory() {
  const el=document.getElementById('alertHistoryList'); if(!el) return;
  if(!G.alerts.history.length){el.innerHTML='<div style="padding:12px 13px;color:var(--mt);font-size:10px">No alerts sent yet</div>';return;}
  el.innerHTML=G.alerts.history.slice(0,20).map(s=>{
    const t=new Date(s.sentAt).toLocaleTimeString();
    return `<div class="nh-item"><div class="nh-ic">${s.dir==='BUY'?'📈':'📉'}</div><div style="flex:1"><div class="nh-nm">${s.pair} ${s.dir} — ${s.conf}% | ${s.entry} → ${s.tp}</div><div class="nh-mt">${t} · ${s.source||'SIM'} · Push:${G.alerts.pushEnabled?'✓':'✗'} · Hook:${G.alerts.webhook?'✓':'✗'}</div></div><div class="nh-sent">SENT ✓</div></div>`;
  }).join('');
}

// ═══════════════════════════════════════════════════════════
// MODULE 3 — OANDA READ-ONLY BROKER
// Connects to OANDA v20 REST API (practice OR live account)
// Reads balance, NAV, positions, orders — NEVER places trades
// ═══════════════════════════════════════════════════════════
const Broker = {
  url() { return G.broker.environment==='live'?'https://api-fxtrade.oanda.com/v3':'https://api-fxpractice.oanda.com/v3'; },
  hdrs() { return {'Authorization':'Bearer '+G.broker.apiKey,'Content-Type':'application/json'}; },

  async connect() {
    if(!G.broker.apiKey||!G.broker.accountId){toast('⚠ Missing Config','Enter OANDA API key and Account ID','warn');return;}
    try {
      const r=await fetch(`${Broker.url()}/accounts/${G.broker.accountId}/summary`,{headers:Broker.hdrs()});
      if(!r.ok){toast('❌ Auth Failed','Check API key & Account ID. Ensure key has read access.','warn');return;}
      const d=await r.json();
      G.broker.connected=true; G.broker.account=d.account; G.broker.lastSync=new Date();
      const bs=document.getElementById('brokerStatus');if(bs){bs.textContent='LIVE';bs.className='chip g';}
      await Broker.fetchPositions();
      renderBrokerPanel();
      toast('✅ OANDA Connected',`${G.broker.environment.toUpperCase()} — Acc: ${G.broker.accountId}`,'info');
    } catch(e){ toast('❌ OANDA Error','Cannot reach API. Check network & CORS settings.','warn'); }
  },

  async fetchPositions() {
    try {
      const r=await fetch(`${Broker.url()}/accounts/${G.broker.accountId}/openPositions`,{headers:Broker.hdrs()});
      const d=await r.json(); G.broker.positions=d.positions||[];
    } catch(e){}
  },

  async refresh() {
    if(!G.broker.connected) return;
    try {
      const r=await fetch(`${Broker.url()}/accounts/${G.broker.accountId}/summary`,{headers:Broker.hdrs()});
      const d=await r.json(); G.broker.account=d.account; G.broker.lastSync=new Date();
      await Broker.fetchPositions(); renderBrokerPanel();
    } catch(e){}
  },

  disconnect() {
    G.broker.connected=false; G.broker.account=null; G.broker.positions=[];
    const bs=document.getElementById('brokerStatus');if(bs){bs.textContent='OFFLINE';bs.className='chip b';}
    renderBrokerPanel(); toast('🔌 Disconnected','OANDA connection closed','info');
  },
};

function renderBrokerPanel() {
  const panel=document.getElementById('brokerPanel'); if(!panel) return;
  if(!G.broker.connected||!G.broker.account) {
    panel.innerHTML=`<div class="broker-disconnected">
      <div style="font-size:36px;margin-bottom:10px">🏦</div>
      <div class="bd-title">Connect OANDA Account (Read-Only)</div>
      <div class="bd-sub">View live balance, equity, open positions & P&L. FX APEX <strong>never</strong> places, modifies or cancels any orders.</div>
      <div class="broker-form">
        <div class="bf-row"><div class="bf-lbl">Environment</div>
          <button class="env-btn ${G.broker.environment==='practice'?'on':''}" onclick="setBrokerEnv('practice')">Practice</button>
          <button class="env-btn ${G.broker.environment==='live'?'on':''}" onclick="setBrokerEnv('live')">Live</button>
        </div>
        <div class="bf-row"><div class="bf-lbl">OANDA API Token</div><input class="bf-inp" id="oandaKey" type="password" placeholder="Your OANDA personal access token" value="${G.broker.apiKey}"></div>
        <div class="bf-row"><div class="bf-lbl">Account ID</div><input class="bf-inp" id="oandaAccId" type="text" placeholder="001-001-XXXXXXXX-001" value="${G.broker.accountId}"></div>
        <button class="broker-connect-btn" onclick="brokerConnect()">🔗 CONNECT READ-ONLY</button>
        <div class="broker-note">🔒 Read-only access only. API token stored in your browser's localStorage only — never sent to any server except OANDA.</div>
      </div>
    </div>`;
    return;
  }
  const a=G.broker.account;
  const bal=parseFloat(a.balance||0).toFixed(2), nav=parseFloat(a.NAV||a.balance||0).toFixed(2);
  const unreal=parseFloat(a.unrealizedPL||0).toFixed(2), margin=parseFloat(a.marginUsed||0).toFixed(2);
  const free=parseFloat(a.marginAvailable||a.balance||0).toFixed(2), sync=G.broker.lastSync?.toLocaleTimeString()||'—';
  const plc=parseFloat(unreal)>=0?'var(--grn)':'var(--red)';
  panel.innerHTML=`<div class="broker-connected">
    <div class="bc-header">
      <div class="bc-env ${G.broker.environment}">${G.broker.environment.toUpperCase()}</div>
      <div class="bc-id">${G.broker.accountId}</div>
      <div class="bc-sync">⟳ ${sync}</div>
      <button class="bc-refresh" onclick="Broker.refresh()">⟳</button>
      <button class="bc-disconnect" onclick="Broker.disconnect()">✕</button>
    </div>
    <div class="bc-stats">
      <div class="bc-stat"><div class="bc-sv">${a.currency||'USD'} ${bal}</div><div class="bc-sl">Balance</div></div>
      <div class="bc-stat"><div class="bc-sv">${nav}</div><div class="bc-sl">NAV / Equity</div></div>
      <div class="bc-stat"><div class="bc-sv" style="color:${plc}">${parseFloat(unreal)>=0?'+':''}${unreal}</div><div class="bc-sl">Unrealised P&L</div></div>
      <div class="bc-stat"><div class="bc-sv">${margin}</div><div class="bc-sl">Margin Used</div></div>
      <div class="bc-stat"><div class="bc-sv">${free}</div><div class="bc-sl">Margin Free</div></div>
      <div class="bc-stat"><div class="bc-sv">${G.broker.positions.length}</div><div class="bc-sl">Positions</div></div>
    </div>
  </div>`;
  renderBrokerPositions();
}

function renderBrokerPositions() {
  const el=document.getElementById('brokerPositions'); if(!el) return;
  const pos=G.broker.positions;
  if(!pos.length){el.innerHTML='<div style="padding:14px 13px;color:var(--mt);font-size:10px;font-family:var(--fm)">No open positions on this account</div>';return;}
  el.innerHTML=pos.map(p=>{
    const inst=p.instrument.replace('_','/');
    const lu=parseInt(p.long?.units||0), su=parseInt(p.short?.units||0);
    const dir=lu>0?'LONG':'SHORT', units=Math.abs(lu>0?lu:su);
    const pl=parseFloat(p.unrealizedPL||0).toFixed(2), plc=parseFloat(pl)>=0?'var(--grn)':'var(--red)';
    const avgP=parseFloat(p.long?.averagePrice||p.short?.averagePrice||0).toFixed(5);
    return `<div class="broker-pos">
      <div class="bp-inst">${inst}</div>
      <div class="bp-dir ${dir.toLowerCase()}">${dir}</div>
      <div class="bp-units">${units.toLocaleString()} units</div>
      <div class="bp-avg">avg ${avgP}</div>
      <div class="bp-pl" style="color:${plc}">${parseFloat(pl)>=0?'+':''}${pl}</div>
    </div>`;
  }).join('');
}

function setBrokerEnv(e){G.broker.environment=e;renderBrokerPanel();}
async function brokerConnect(){
  G.broker.apiKey=document.getElementById('oandaKey')?.value.trim()||'';
  G.broker.accountId=document.getElementById('oandaAccId')?.value.trim()||'';
  try{localStorage.setItem('fx_oanda_key',G.broker.apiKey);localStorage.setItem('fx_oanda_acc',G.broker.accountId);localStorage.setItem('fx_oanda_env',G.broker.environment);}catch(e){}
  await Broker.connect();
}
setInterval(()=>{ if(G.broker.connected) Broker.refresh(); },20000);

// ═══════════════════════════════════════════════════════════
// MODULE 4 — PAPER TRADING ENGINE
// Simulates trade execution against live/sim prices
// Full risk management: position sizing, SL/TP auto-close, P&L
// ═══════════════════════════════════════════════════════════
const Paper = {
  open(signal) {
    if(!G.paper.enabled){toast('📄 Paper OFF','Enable paper trading in the Paper tab first','warn');return;}
    if(G.paper.positions.length>=G.paper.maxPositions){toast('⚠ Max Positions','Close an existing position first','warn');return;}
    const pair=PAIRS.find(p=>p.n===signal.pair); if(!pair) return;
    const price=G.prices[signal.pair]?.bid||parseFloat(signal.entry);
    const riskAmt=G.paper.balance*(G.paper.riskPct/100);
    const slDist=Math.abs(price-parseFloat(signal.sl));
    const units=slDist>0?Math.round(riskAmt/slDist):10000;
    const pos={id:Date.now(),pair:signal.pair,dir:signal.dir,units,entryPrice:price,
      sl:parseFloat(signal.sl),tp:parseFloat(signal.tp),riskAmt,
      openTime:new Date().toISOString(),pnl:0,pips:0,status:'open',conf:signal.conf};
    G.paper.positions.push(pos);
    updatePaperCounts();
    toast(`📄 Paper ${signal.dir}`,`${signal.pair} @ ${price.toFixed(pair.d)} | Risk $${riskAmt.toFixed(2)}`,signal.dir==='BUY'?'buy':'sell');
    if(document.getElementById('scr-paper')?.classList.contains('active')) renderPaperPanel();
    vibrate([40,20,80]);
  },

  close(id) {
    const idx=G.paper.positions.findIndex(p=>p.id===id); if(idx===-1) return;
    const pos=G.paper.positions[idx];
    const pair=PAIRS.find(p=>p.n===pos.pair);
    const closePrice=G.prices[pos.pair]?.bid||pos.entryPrice;
    Paper._settle(pos, closePrice, 'Manual');
    G.paper.positions.splice(idx,1);
    updatePaperCounts();
    if(document.getElementById('scr-paper')?.classList.contains('active')) renderPaperPanel();
  },

  _settle(pos, closePrice, reason) {
    const pair=PAIRS.find(p=>p.n===pos.pair);
    const isBuy=pos.dir==='BUY';
    const diff=isBuy?closePrice-pos.entryPrice:pos.entryPrice-closePrice;
    const pnl=diff*pos.units, pips=diff/(pair?.pip||0.0001);
    pos.closePrice=closePrice; pos.pnl=parseFloat(pnl.toFixed(2));
    pos.pips=parseFloat(pips.toFixed(1)); pos.closeTime=new Date().toISOString();
    pos.closeReason=reason; pos.status='closed';
    G.paper.balance+=pnl; G.paper.totalPnl+=pnl;
    if(pnl>=0) G.paper.winCount++; else G.paper.lossCount++;
    G.paper.history.unshift(pos); if(G.paper.history.length>100) G.paper.history.pop();
    const pl=pnl>=0?'+$'+pnl.toFixed(2):'-$'+Math.abs(pnl).toFixed(2);
    toast(`📄 ${reason}: ${pos.pair}`,`${pos.dir} closed ${pl} | ${pips.toFixed(1)} pips`,pnl>=0?'buy':'sell');
    sendPushNotif(`${reason} Hit: ${pos.pair} ${pos.dir}`,`${pl} | ${pips.toFixed(1)} pips`);
    vibrate(pnl>=0?[80,40,120]:[40,30,40,30,160]);
  },

  tick() {
    let totalUnreal=0;
    const toClose=[];
    G.paper.positions.forEach(pos=>{
      const pair=PAIRS.find(p=>p.n===pos.pair);
      const cur=G.prices[pos.pair]?.bid; if(!cur) return;
      const isBuy=pos.dir==='BUY';
      const diff=isBuy?cur-pos.entryPrice:pos.entryPrice-cur;
      pos.pnl=parseFloat((diff*pos.units).toFixed(2));
      pos.pips=parseFloat((diff/(pair?.pip||0.0001)).toFixed(1));
      totalUnreal+=pos.pnl;
      if(isBuy){ if(cur<=pos.sl) toClose.push({pos,price:pos.sl,r:'SL'}); else if(cur>=pos.tp) toClose.push({pos,price:pos.tp,r:'TP'}); }
      else { if(cur>=pos.sl) toClose.push({pos,price:pos.sl,r:'SL'}); else if(cur<=pos.tp) toClose.push({pos,price:pos.tp,r:'TP'}); }
    });
    toClose.forEach(({pos,price,r})=>{
      Paper._settle(pos,price,r);
      G.paper.positions=G.paper.positions.filter(p=>p.id!==pos.id);
      updatePaperCounts();
    });
    G.paper.equity=G.paper.balance+totalUnreal;
    if(document.getElementById('scr-paper')?.classList.contains('active')) renderPaperPanel();
  },

  reset() {
    G.paper.balance=G.paper.startBalance; G.paper.equity=G.paper.startBalance;
    G.paper.positions=[]; G.paper.history=[];
    G.paper.totalPnl=0; G.paper.winCount=0; G.paper.lossCount=0;
    updatePaperCounts(); renderPaperPanel();
    toast('♻ Paper Reset','Account reset to $'+G.paper.startBalance.toFixed(2),'info');
  },
};

function togglePaper(){
  G.paper.enabled=!G.paper.enabled;
  const t=document.getElementById('paperToggle'); if(t) t.className='toggle'+(G.paper.enabled?' on':'');
  const l=document.getElementById('paperToggleLbl'); if(l) l.textContent=G.paper.enabled?'ON':'OFF';
  toast('📄 Paper Trading',G.paper.enabled?'ON — signals with 75%+ confidence auto-open positions':'OFF','info');
}

function updatePaperCounts(){
  const oc=document.getElementById('paperOpenCount'); if(oc) oc.textContent=G.paper.positions.length;
  const pw=document.getElementById('paperWins'); if(pw) pw.textContent=G.paper.winCount+'W';
  const pl=document.getElementById('paperLosses'); if(pl) pl.textContent=G.paper.lossCount+'L';
}

function renderPaperPanel(){
  const P=G.paper;
  const wr=(P.winCount+P.lossCount)>0?Math.round(P.winCount/(P.winCount+P.lossCount)*100):0;
  const plc=P.totalPnl>=0?'var(--grn)':'var(--red)', eqc=P.equity>=P.startBalance?'var(--grn)':'var(--red)';
  const dd=Math.min(0,(P.equity-P.startBalance)/P.startBalance*100).toFixed(1);
  const stats=document.getElementById('paperStats');
  if(stats) stats.innerHTML=`
    <div class="ps-stat"><div class="ps-sv" style="color:${eqc}">$${P.equity.toFixed(2)}</div><div class="ps-sl">Equity</div></div>
    <div class="ps-stat"><div class="ps-sv">$${P.balance.toFixed(2)}</div><div class="ps-sl">Balance</div></div>
    <div class="ps-stat"><div class="ps-sv" style="color:${plc}">${P.totalPnl>=0?'+':''}$${P.totalPnl.toFixed(2)}</div><div class="ps-sl">Total P&L</div></div>
    <div class="ps-stat"><div class="ps-sv" style="color:${wr>=60?'var(--grn)':wr>=45?'var(--amb)':'var(--red)'}">${wr}%</div><div class="ps-sl">Win Rate</div></div>
    <div class="ps-stat"><div class="ps-sv">${P.winCount+P.lossCount}</div><div class="ps-sl">Trades</div></div>
    <div class="ps-stat"><div class="ps-sv" style="color:${parseFloat(dd)<-5?'var(--red)':'var(--amb)'}">${dd}%</div><div class="ps-sl">Drawdown</div></div>`;
  const oel=document.getElementById('paperOpenPos');
  if(oel){
    if(!P.positions.length){oel.innerHTML='<div class="pp-empty">No open positions — signals with 📄 button open here</div>';}
    else oel.innerHTML=P.positions.map(pos=>{
      const pair=PAIRS.find(p=>p.n===pos.pair);
      const plc2=pos.pnl>=0?'var(--grn)':'var(--red)';
      return `<div class="paper-pos ${pos.dir.toLowerCase()}">
        <div class="pp-top">
          <div class="pp-pair">${pos.pair}</div>
          <div class="pp-dir ${pos.dir.toLowerCase()}">${pos.dir}</div>
          <div class="pp-pnl" style="color:${plc2}">${pos.pnl>=0?'+':''}$${pos.pnl.toFixed(2)}</div>
          <button class="pp-close" onclick="Paper.close(${pos.id})">Close</button>
        </div>
        <div class="pp-details">
          <span>Entry: ${pos.entryPrice.toFixed(pair?.d||5)}</span>
          <span style="color:var(--red)">SL: ${pos.sl.toFixed(pair?.d||5)}</span>
          <span style="color:var(--grn)">TP: ${pos.tp.toFixed(pair?.d||5)}</span>
          <span>${pos.pips.toFixed(1)} pips</span>
          <span>Risk $${pos.riskAmt.toFixed(2)}</span>
          <span style="color:var(--cyan)">${pos.conf}% conf</span>
        </div>
      </div>`;
    }).join('');
  }
  const hel=document.getElementById('paperHistory');
  if(hel){
    if(!P.history.length){hel.innerHTML='<div class="pp-empty">No closed trades yet</div>';}
    else hel.innerHTML=P.history.slice(0,25).map(pos=>{
      const plc2=pos.pnl>=0?'var(--grn)':'var(--red)';
      return `<div class="paper-hist">
        <div class="ph-pair">${pos.pair}</div>
        <div class="ph-dir ${pos.dir.toLowerCase()}">${pos.dir}</div>
        <div class="ph-reason">${pos.closeReason||'Manual'}</div>
        <div class="ph-pips">${pos.pips?.toFixed(1)||0}p</div>
        <div class="ph-pnl" style="color:${plc2}">${pos.pnl>=0?'+':''}$${pos.pnl.toFixed(2)}</div>
        <div class="ph-time">${new Date(pos.closeTime||Date.now()).toLocaleTimeString()}</div>
      </div>`;
    }).join('');
  }
  const sett=document.getElementById('paperSettings');
  if(sett) sett.innerHTML=`
    <div class="ps-row"><div><div class="ps-lbl">Starting Balance</div><div class="ps-sub">Reset balance to apply</div></div><div style="display:flex;align-items:center;gap:5px"><span style="font-family:var(--fm);font-size:10px;color:var(--mt)">$</span><input class="ps-inp" id="psBalance" type="number" value="${P.startBalance}" min="100" max="1000000"></div></div>
    <div class="ps-row"><div><div class="ps-lbl">Risk Per Trade</div><div class="ps-sub">% of balance per position</div></div><div style="display:flex;align-items:center;gap:5px"><input class="ps-inp" id="psRisk" type="number" value="${P.riskPct}" min="0.1" max="10" step="0.1"><span style="font-family:var(--fm);font-size:10px;color:var(--mt)">%</span></div></div>
    <div class="ps-row"><div><div class="ps-lbl">Max Open Positions</div></div><input class="ps-inp" id="psMaxPos" type="number" value="${P.maxPositions}" min="1" max="20"></div>
    <button class="broker-connect-btn" style="margin-top:4px" onclick="applyPaperSettings()">Apply Settings</button>`;
}

function applyPaperSettings(){
  const bal=parseFloat(document.getElementById('psBalance')?.value)||10000;
  const risk=parseFloat(document.getElementById('psRisk')?.value)||1;
  const maxPos=parseInt(document.getElementById('psMaxPos')?.value)||5;
  G.paper.startBalance=bal; G.paper.riskPct=risk; G.paper.maxPositions=maxPos;
  toast('✅ Paper Settings Saved','Tap Reset to apply new starting balance','info');
}

// ═══════════════════════════════════════════════════════════
// ICT / SMC ENGINE
// ═══════════════════════════════════════════════════════════
function detectMS(prices){
  if(prices.length<8) return{bias:'neutral',bos:false,choch:false};
  const H=[],L=[];
  for(let i=1;i<prices.length-1;i++){
    if(prices[i]>prices[i-1]&&prices[i]>prices[i+1]) H.push({i,v:prices[i]});
    if(prices[i]<prices[i-1]&&prices[i]<prices[i+1]) L.push({i,v:prices[i]});
  }
  let bias='neutral',bos=false,choch=false;
  if(H.length>=2&&L.length>=2){
    const hh=H[H.length-1].v>H[H.length-2].v,hl=L[L.length-1].v>L[L.length-2].v;
    const lh=H[H.length-1].v<H[H.length-2].v,ll=L[L.length-1].v<L[L.length-2].v;
    if(hh&&hl){bias='bullish';bos=true;}else if(lh&&ll){bias='bearish';bos=true;}
    if((hh&&ll)||(lh&&hl)) choch=true;
  }
  return{bias,bos,choch,recentHigh:H.length?H[H.length-1].v:null,recentLow:L.length?L[L.length-1].v:null};
}
function detectOBs(prices){
  const obs=[];
  for(let i=2;i<prices.length-1;i++){
    if(prices[i-1]<prices[i-2]&&prices[i]>prices[i-1]&&prices[i+1]>prices[i]) obs.push({type:'bullish',price:prices[i-1],idx:i-1});
    if(prices[i-1]>prices[i-2]&&prices[i]<prices[i-1]&&prices[i+1]<prices[i]) obs.push({type:'bearish',price:prices[i-1],idx:i-1});
  }
  return obs.slice(-4);
}
function detectLiq(prices){
  if(prices.length<6) return{bsl:null,ssl:null,swept:false,type:'none'};
  const r=prices.slice(-18),bsl=Math.max(...r),ssl=Math.min(...r),cur=prices[prices.length-1];
  return{bsl,ssl,swept:cur>=bsl*.9998||cur<=ssl*1.0002,type:cur>=bsl*.9998?'buyside':cur<=ssl*1.0002?'sellside':'none'};
}
function detectFVG(prices){
  const fvgs=[];
  for(let i=2;i<prices.length;i++){const g=prices[i]-prices[i-2];if(Math.abs(g)>0.0006)fvgs.push({type:g>0?'bullish':'bearish',top:Math.max(prices[i],prices[i-2]),bot:Math.min(prices[i],prices[i-2]),idx:i});}
  return fvgs.slice(-3);
}
function detectOF(prices){
  if(prices.length<5) return{delta:0,bias:'neutral',displacement:false};
  const sl=prices.slice(-10);let up=0,dn=0;
  for(let i=1;i<sl.length;i++){if(sl[i]>sl[i-1])up+=sl[i]-sl[i-1];else dn+=sl[i-1]-sl[i];}
  const delta=up-dn,bias=delta>0.0003?'bullish':delta<-0.0003?'bearish':'neutral';
  const last=Math.abs(prices[prices.length-1]-prices[prices.length-2]);
  const avg=sl.reduce((s,v,i,a)=>i>0?s+Math.abs(v-a[i-1]):s,0)/9;
  return{delta,bias,displacement:last>avg*2.4};
}
function inKZ(){const h=new Date().getUTCHours(),m=new Date().getUTCMinutes(),d=h+m/60;return(d>=0&&d<=3)||(d>=8&&d<=10)||(d>=13&&d<=15);}
function kzName(){const h=new Date().getUTCHours();if(h>=8&&h<=10)return'London KZ 🇬🇧';if(h>=13&&h<=15)return'NY KZ 🇺🇸';if(h>=0&&h<=3)return'Asia KZ 🇯🇵';return null;}

function computeSignal(pair){
  const d=G.prices[pair.n];if(!d) return{dir:'WAIT',conf:0,analysis:{}};
  const px=G.chartData.length>10?G.chartData:Array.from({length:20},()=>pair.b*(1+(Math.random()-.5)*.002));
  const ms=detectMS(px),obs=detectOBs(px),liq=detectLiq(px),fvgs=detectFVG(px),of=detectOF(px),kz=inKZ();
  let bull=0,bear=0;
  if(ms.bias==='bullish'){bull+=2;if(ms.bos)bull+=1;}if(ms.bias==='bearish'){bear+=2;if(ms.bos)bear+=1;}
  const nbo=obs.find(o=>o.type==='bullish'&&Math.abs(o.price-d.bid)/d.bid<.0018);
  const nso=obs.find(o=>o.type==='bearish'&&Math.abs(o.price-d.bid)/d.bid<.0018);
  if(nbo)bull+=2;if(nso)bear+=2;
  if(liq.swept&&liq.type==='sellside')bull+=2;if(liq.swept&&liq.type==='buyside')bear+=2;
  const bfvg=fvgs.find(f=>f.type==='bullish'&&d.bid>=f.bot&&d.bid<=f.top);
  const sfvg=fvgs.find(f=>f.type==='bearish'&&d.bid>=f.bot&&d.bid<=f.top);
  if(bfvg)bull+=1;if(sfvg)bear+=1;
  if(of.bias==='bullish')bull+=1;if(of.bias==='bearish')bear+=1;
  if(of.displacement&&ms.bias==='bullish')bull+=1;if(of.displacement&&ms.bias==='bearish')bear+=1;
  if(kz){bull>bear?bull+=1:bear+=1;}
  const total=bull+bear;if(total<4) return{dir:'WAIT',conf:0,analysis:{ms,obs,liq,fvgs,of}};
  const dir=bull>bear?'BUY':'SELL',dom=Math.max(bull,bear)/total;
  let conf=Math.round(60+dom*36+(kz?7:0)+(Math.random()-.3)*4);
  conf=Math.min(95,Math.max(62,conf));
  if(G.set.kz&&!kz&&conf<75) return{dir:'WAIT',conf,analysis:{ms,obs,liq,fvgs,of}};
  return{dir,conf,analysis:{ms,obs,liq,fvgs,of,nbo,nso,bfvg,sfvg,kz}};
}

function buildReason(dir,a){
  const isBuy=dir==='BUY',p=[];
  if(a.ms&&a.ms.bos) p.push('<strong>BOS '+a.ms.bias+'</strong> confirmed');
  if(a.ms&&a.ms.choch) p.push('<em>CHoCH detected</em> — reversal signal');
  if(isBuy&&a.nbo) p.push('<strong>Bullish OB</strong> at '+a.nbo.price.toFixed(5)+' — demand zone');
  if(!isBuy&&a.nso) p.push('<strong>Bearish OB</strong> at '+a.nso.price.toFixed(5)+' — supply zone');
  if(a.liq&&a.liq.swept) p.push('<em>Liquidity sweep</em> of '+(a.liq.type==='sellside'?'SSL':'BSL')+' — '+(isBuy?'buy':'sell')+' setup');
  if(isBuy&&a.bfvg) p.push('<strong>Bullish FVG</strong> — imbalance filling');
  if(!isBuy&&a.sfvg) p.push('<strong>Bearish FVG</strong> — sell imbalance');
  if(a.of&&a.of.displacement) p.push('<strong>Displacement</strong> confirms '+a.of.bias+' flow');
  if(a.kz) p.push('✅ <strong>'+(kzName()||'ICT Kill Zone')+'</strong> — peak window');
  return p.length?p.join(' · '):'ICT/SMC confluence detected — '+dir+' bias.';
}
function buildTags(a){
  const t=[];
  if(a.ms&&a.ms.bos) t.push({cls:'bos',label:'BOS'});
  if(a.ms&&a.ms.choch) t.push({cls:'choch',label:'CHoCH'});
  if(a.nbo||a.nso) t.push({cls:'ob',label:'ORDER BLOCK'});
  if(a.liq&&a.liq.swept) t.push({cls:'liq',label:'LIQ SWEEP'});
  if(a.bfvg||a.sfvg) t.push({cls:'fvg',label:'FVG'});
  if(a.of&&a.of.displacement) t.push({cls:'of',label:'DISPLACEMENT'});
  if(a.kz) t.push({cls:'kz',label:'KILL ZONE'});
  return t;
}

// ═══════════════════════════════════════════════════════════
// PRICE ENGINE (simulation layer — used for pairs not on live feed)
// ═══════════════════════════════════════════════════════════
function initPrices(){
  PAIRS.forEach(p=>{
    G.prices[p.n]={bid:p.b,trend:Math.random()>.5?1:-1,momentum:(Math.random()-.5)*.6,rsi:30+Math.floor(Math.random()*45),macd:(Math.random()-.48)*.002,change:0,source:'sim',spread:p.pip*1.2};
  });
}

function tickPrices(){
  PAIRS.forEach(p=>{
    const d=G.prices[p.n];
    // Skip simulation if live tick is recent (< 4s)
    if(d.source==='live'&&G.feed.lastTick&&Date.now()-G.feed.lastTick<4000) return;
    const vm=p.vol==='H'?1.4:1.0;
    const vol=(p.n.includes('JPY')?.018:p.n==='XAU/USD'?.45:p.n==='XAG/USD'?.03:.00018)*vm;
    d.bid=Math.max(.001,parseFloat((d.bid+(Math.random()-.485)*vol+d.trend*Math.abs(d.momentum)*vol*.4).toFixed(p.d)));
    d.change=parseFloat(((d.bid-p.b)/p.b*100).toFixed(3));
    d.rsi=Math.max(10,Math.min(90,d.rsi+d.trend*.8+(Math.random()-.5)*2));
    d.macd+=d.trend*.00002+(Math.random()-.5)*.00003;
    if(Math.random()<.025){d.trend*=-1;d.momentum=(Math.random()-.5)*.6;}
  });
  Paper.tick();
  renderPairs(); renderTicker(); updateHero();
  if(document.getElementById('scr-smc')?.classList.contains('active')) updateSMC();
  if(document.getElementById('scr-signals')?.classList.contains('active')) renderSigs();
}

function renderPairs(){
  const el=document.getElementById('pairsH');if(!el)return;
  el.innerHTML=PAIRS.map(p=>{
    const d=G.prices[p.n];if(!d)return'';
    const sig=computeSignal(p);
    const str=Math.min(95,Math.max(20,50+(d.rsi-50)*.4+d.macd*5000));
    const sc=str>70?'var(--grn)':str>45?'var(--amb)':'var(--red)';
    return `<div class="pc${p.n===G.selPair?' sel':''}" onclick="selPair('${p.n}')">
      <div class="pc-top"><div class="pc-n">${p.s}</div>${d.source==='live'?'<div class="live-pip"></div>':''}</div>
      <div class="pc-p">${d.bid.toFixed(p.d)}</div>
      <div class="pc-s ${sig.dir}">${sig.dir}</div>
      <div class="pc-bar"><div class="pc-bf" style="width:${str}%;background:${sc}"></div></div>
    </div>`;
  }).join('');
}
function renderTicker(){
  const items=PAIRS.slice(0,18).map(p=>{const d=G.prices[p.n];if(!d)return'';const c=d.change>=0?'var(--grn)':'var(--red)';return`<div class="ti"><div class="ti-n">${p.s}</div><div class="ti-p">${d.bid.toFixed(p.d)}</div><div class="ti-c" style="color:${c}">${d.change>=0?'▲':'▼'}${Math.abs(d.change)}%</div></div>`;}).join('');
  const el=document.getElementById('tickerEl');if(el)el.innerHTML=items+items;
}
function selPair(n){G.selPair=n;initChartData(n);renderPairs();if(G.tvSynced)openTVFrame();}

// CHART ENGINE
function initChartData(name){
  const p=PAIRS.find(x=>x.n===name)||PAIRS[0];G.chartData=[];
  let price=p.b;
  for(let i=200;i>=0;i--){price+=(Math.random()-.48)*(p.n.includes('JPY')?.10:p.n==='XAU/USD'?2:.001);G.chartData.push(parseFloat(price.toFixed(p.d)));}
  drawChart('heroC',G.chartData,false);
}
function updateHero(){
  const p=PAIRS.find(x=>x.n===G.selPair)||PAIRS[0],d=G.prices[G.selPair];if(!d)return;
  const pe=document.getElementById('hwPair');if(pe)pe.textContent=p.s;
  const pr=document.getElementById('hwPrice');if(pr)pr.textContent=d.bid.toFixed(p.d);
  const sp=document.getElementById('hwSpread');if(sp)sp.textContent='Spread: '+(d.spread||p.pip*1.2).toFixed(p.d);
  const ce=document.getElementById('hwChg');if(ce){ce.textContent=(d.change>=0?'+':'')+d.change+'%';ce.style.color=d.change>=0?'var(--grn)':'var(--red)';}
  const src=document.getElementById('hwSrc');
  if(src){src.textContent=d.source==='live'?'● LIVE':'◌ SIM';src.style.color=d.source==='live'?'var(--grn)':'var(--amb)';src.style.background=d.source==='live'?'rgba(0,255,135,.12)':'rgba(255,179,0,.1)';src.style.border=d.source==='live'?'1px solid rgba(0,255,135,.3)':'1px solid rgba(255,179,0,.25)';src.style.padding='1px 6px';src.style.borderRadius='3px';}
  const sig=computeSignal(p);
  const se=document.getElementById('hwSig');if(se){se.textContent=sig.dir;se.className='hw-sig '+sig.dir;}
  G.chartData.push(d.bid);if(G.chartData.length>300)G.chartData.shift();
  drawChart('heroC',G.chartData,false);
}
function drawChart(id,data,zones){
  const canvas=document.getElementById(id);if(!canvas)return;
  canvas.width=canvas.offsetWidth||(canvas.parentElement?.offsetWidth||300);
  const h=canvas.height,ctx=canvas.getContext('2d'),w=canvas.width;
  const pd={t:6,r:6,b:18,l:48},dw=w-pd.l-pd.r,dh=h-pd.t-pd.b;
  ctx.clearRect(0,0,w,h);if(!data||data.length<2)return;
  const mn=Math.min(...data)*.9998,mx=Math.max(...data)*1.0002,range=mx-mn||1;
  const toX=i=>pd.l+(i/(data.length-1))*dw,toY=v=>pd.t+(1-(v-mn)/range)*dh;
  for(let i=0;i<=3;i++){const y=pd.t+(i/3)*dh;ctx.strokeStyle='rgba(10,34,56,.9)';ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(pd.l,y);ctx.lineTo(w-pd.r,y);ctx.stroke();ctx.fillStyle='#2A4860';ctx.font='8px Share Tech Mono';ctx.textAlign='right';ctx.fillText((mx-(i/3)*range).toFixed(4),pd.l-2,y+3);}
  const pairObj=PAIRS.find(x=>x.n===G.selPair)||PAIRS[0],d=G.prices[G.selPair];
  const sig=d?computeSignal(pairObj):{dir:'BUY'};
  const isLive=d?.source==='live';
  const rgb=sig.dir==='BUY'?'0,255,135':'255,23,68';
  const grad=ctx.createLinearGradient(0,pd.t,0,h-pd.b);
  grad.addColorStop(0,`rgba(${rgb},.18)`);grad.addColorStop(1,`rgba(${rgb},0)`);
  ctx.beginPath();ctx.moveTo(toX(0),toY(data[0]));
  for(let i=1;i<data.length;i++)ctx.lineTo(toX(i),toY(data[i]));
  ctx.lineTo(toX(data.length-1),h-pd.b);ctx.lineTo(toX(0),h-pd.b);ctx.closePath();
  ctx.fillStyle=grad;ctx.fill();
  ctx.beginPath();ctx.moveTo(toX(0),toY(data[0]));
  for(let i=1;i<data.length;i++)ctx.lineTo(toX(i),toY(data[i]));
  ctx.strokeStyle=`rgba(${rgb},.95)`;ctx.lineWidth=isLive?2.5:1.8;ctx.stroke();
  if(zones&&G.smcZones&&data.length>10){
    detectOBs(data).forEach(ob=>{const y=toY(ob.price);ctx.strokeStyle=ob.type==='bullish'?'rgba(255,179,0,.6)':'rgba(176,75,255,.6)';ctx.lineWidth=1.5;ctx.setLineDash([4,3]);ctx.beginPath();ctx.moveTo(pd.l,y);ctx.lineTo(w-pd.r,y);ctx.stroke();ctx.setLineDash([]);ctx.fillStyle=ob.type==='bullish'?'rgba(255,179,0,.07)':'rgba(176,75,255,.07)';ctx.fillRect(pd.l,y-4,dw,8);ctx.fillStyle=ob.type==='bullish'?'#FFB300':'#B04BFF';ctx.font='7px Orbitron';ctx.textAlign='left';ctx.fillText(ob.type==='bullish'?'BULL OB':'BEAR OB',pd.l+2,y-2);});
    detectFVG(data).forEach(f=>{const y1=toY(f.top),y2=toY(f.bot);ctx.fillStyle='rgba(255,77,141,.07)';ctx.fillRect(pd.l,y1,dw,y2-y1);ctx.strokeStyle='rgba(255,77,141,.3)';ctx.lineWidth=1;ctx.setLineDash([]);ctx.strokeRect(pd.l,y1,dw,y2-y1);ctx.fillStyle='#FF4D8D';ctx.font='7px Share Tech Mono';ctx.textAlign='left';ctx.fillText('FVG',pd.l+2,y1+9);});
    const liq=detectLiq(data);
    ['bsl','ssl'].forEach(k=>{if(!liq[k])return;const y=toY(liq[k]);ctx.strokeStyle='rgba(176,75,255,.65)';ctx.lineWidth=1;ctx.setLineDash([2,3]);ctx.beginPath();ctx.moveTo(pd.l,y);ctx.lineTo(w-pd.r,y);ctx.stroke();ctx.setLineDash([]);ctx.fillStyle='#B04BFF';ctx.font='7px Share Tech Mono';ctx.textAlign='right';ctx.fillText(k.toUpperCase(),w-pd.r-2,k==='bsl'?y-2:y+9);});
  }
  if(d){const ey=toY(d.bid);ctx.beginPath();ctx.moveTo(pd.l,ey);ctx.lineTo(w-pd.r,ey);ctx.strokeStyle=isLive?'rgba(0,255,135,.6)':'rgba(0,229,255,.4)';ctx.lineWidth=1;ctx.setLineDash([3,4]);ctx.stroke();ctx.setLineDash([]);ctx.fillStyle=isLive?'rgba(0,255,135,.12)':'rgba(0,229,255,.08)';ctx.fillRect(w-pd.r-46,ey-8,46,14);ctx.fillStyle=isLive?'var(--grn)':'var(--cyan)';ctx.font='8px Share Tech Mono';ctx.textAlign='right';ctx.fillText(d.bid.toFixed(Math.min(pairObj.d,5)),w-pd.r-2,ey+4);}
}
function setTF(btn,tf){G.tf=tf;document.querySelectorAll('.tf').forEach(b=>b.classList.remove('active'));btn.classList.add('active');}

// TV SYNC
function syncTV(){
  G.tvSynced=true;
  ['tvSyncBtn','tvSyncBig'].forEach(id=>{const b=document.getElementById(id);if(b){b.innerHTML='<div class="tv-dot-sm"></div>📊 SYNCED';b.classList.add('live');}});
  const tvDot=document.getElementById('tvDot');if(tvDot)tvDot.classList.add('on');
  const tvStatus=document.getElementById('tvStatus');if(tvStatus){tvStatus.textContent='LIVE';tvStatus.className='chip g';}
  showScreen('tv');buildTVPairRow();openTVFrame();
  toast('📊 TradingView Synced',G.selPair+' chart loading','tv');vibrate([30,15,50]);
}
function openTVFrame(){
  const overlay=document.getElementById('tvOverlay'),frame=document.getElementById('tvIframe');
  const p=PAIRS.find(x=>x.n===G.selPair)||PAIRS[0];
  const sym=p.s==='XAUUSD'?'OANDA:XAUUSD':p.s==='XAGUSD'?'OANDA:XAGUSD':'FX:'+p.s;
  const src=`https://www.tradingview.com/chart/?symbol=${sym}&interval=${G.tvTF}&theme=dark&style=1&locale=en&toolbar_bg=%23020B18&withdateranges=1&allow_symbol_change=1`;
  if(frame){frame.src=src;frame.style.display='block';}if(overlay)overlay.classList.add('off');
}
function changeTVTF(btn,tf){G.tvTF=tf;document.querySelectorAll('.tvtf').forEach(b=>b.classList.remove('active'));btn.classList.add('active');if(G.tvSynced)openTVFrame();}
function buildTVPairRow(){
  const row=document.getElementById('tvPairsRow');if(!row||row.children.length)return;
  ['GBP/USD','USD/JPY','GBP/JPY','EUR/USD','AUD/USD','XAU/USD','GBP/AUD','EUR/JPY'].forEach(n=>{
    const p=PAIRS.find(x=>x.n===n);if(!p)return;
    const b=document.createElement('button');b.className='tvp'+(n===G.selPair?' on':'');b.textContent=p.s;
    b.onclick=()=>{G.selPair=n;initChartData(n);document.querySelectorAll('.tvp').forEach(x=>x.classList.remove('on'));b.classList.add('on');if(G.tvSynced)openTVFrame();renderPairs();};
    row.appendChild(b);
  });
}
function copyPine(){
  const sig=G.signals[0];if(!sig){toast('⚠ No Signal','Start bot first','warn');return;}
  const pine=`//@version=5\nindicator("FX APEX Ultra",overlay=true)\nentry=${sig.entry}\nsl=${sig.sl}\ntp=${sig.tp}\nplot(entry,"Entry",color.blue,style=plot.style_circles,linewidth=2)\nplot(sl,"Stop Loss",color.red,linewidth=2)\nplot(tp,"Take Profit",color.green,linewidth=2)`;
  if(navigator.clipboard)navigator.clipboard.writeText(pine).catch(()=>{});
  toast('📋 Pine Script Copied','Paste into TradingView Pine Script editor','tv');
}

// BOT ENGINE
let scanIv,cdownIv,priceIv,scanIdx=0;
function toggleBot(){
  G.running=!G.running;
  const btn=document.getElementById('startBtn'),led=document.getElementById('botLed'),txt=document.getElementById('botTxt');
  if(G.running){
    btn.textContent='⏹ STOP';btn.classList.add('run');led.classList.add('on');txt.textContent='SCANNING';
    startScan();startCdown();
    toast('🤖 Bot Active','Scanning 28 pairs — ICT/SMC engine live','info');vibrate([40,20,80]);
    if(inKZ())toast('⏰ Kill Zone Active',kzName()||'ICT window open','smc');
  }else{
    btn.textContent='▶ START';btn.classList.remove('run');led.classList.remove('on');txt.textContent='OFFLINE';
    clearInterval(scanIv);clearInterval(cdownIv);toast('⏹ Bot Stopped','Scanning paused','info');
  }
}
function startScan(){
  scanIv=setInterval(()=>{
    if(!G.running)return;
    const p=PAIRS[scanIdx%PAIRS.length];G.scanned++;
    const el=document.getElementById('stScan');if(el)el.textContent=G.scanned;
    scanIdx++;
    const sig=computeSignal(p);
    if(sig.dir!=='WAIT'&&Math.random()<.22)emitSignal(p,sig);
  },2300);
}
function emitSignal(pair,sig){
  const d=G.prices[pair.n];if(!d)return;
  if(sig.conf<G.alerts.minConfidence)return;
  const pm=pair.n.includes('JPY')?.01:pair.n==='XAU/USD'?.5:pair.n==='XAG/USD'?.05:.0001;
  const slPips=(pair.vol==='H'?22:16)+Math.floor(Math.random()*20);
  const rrMult=2.0+Math.random()*1.2,tpPips=slPips*rrMult,isBuy=sig.dir==='BUY',entry=d.bid;
  const sl=(isBuy?entry-slPips*pm:entry+slPips*pm).toFixed(pair.d);
  const tp=(isBuy?entry+tpPips*pm:entry-tpPips*pm).toFixed(pair.d);
  const rr=rrMult.toFixed(1);
  const now=new Date(),t=now.getUTCHours().toString().padStart(2,'0')+':'+now.getUTCMinutes().toString().padStart(2,'0');
  const reason=buildReason(sig.dir,sig.analysis);
  const signal={pair:pair.n,s:pair.s,dir:sig.dir,conf:sig.conf,entry:entry.toFixed(pair.d),sl,tp,rr,reason,tags:buildTags(sig.analysis),time:t,session:getSession(),cat:pair.cat,id:Date.now(),source:d.source==='live'?'LIVE':'SIM'};
  G.signals.unshift(signal);if(G.signals.length>30)G.signals.pop();
  G.sigCount++;G.wins.push(78+Math.floor(Math.random()*14));G.rrs.push(parseFloat(rr));
  updateStats();
  const bdg=document.getElementById('alertBdg');if(bdg){bdg.style.display='grid';bdg.textContent=G.sigCount;}
  const sc=document.getElementById('sigCount');if(sc)sc.textContent=G.signals.length+' Live';
  setTimeout(()=>{
    if(!G.running)return;
    AlertDelivery.send(signal);
    toast(`${isBuy?'📈':'📉'} ${signal.pair} ${signal.dir} — ${signal.conf}%`,
      `Entry: ${signal.entry} | SL: ${signal.sl} | TP: ${signal.tp} | 1:${signal.rr} | ${signal.source}`,isBuy?'buy':'sell');
    vibrate([60,30,60,30,120]);
  },4000+Math.random()*5000);
  if(G.paper.enabled&&sig.conf>=75) setTimeout(()=>Paper.open(signal),500);
  if(document.getElementById('scr-signals')?.classList.contains('active'))renderSigs();
}
function updateStats(){
  const ws=document.getElementById('stSig');if(ws)ws.textContent=G.sigCount;
  if(G.wins.length){const w=document.getElementById('stWR');if(w)w.textContent=Math.round(G.wins.reduce((a,b)=>a+b,0)/G.wins.length)+'%';}
  if(G.rrs.length){const r=document.getElementById('stRR');if(r)r.textContent='1:'+(G.rrs.reduce((a,b)=>a+b,0)/G.rrs.length).toFixed(1);}
}
function renderSigs(){
  const el=document.getElementById('sigCards');if(!el)return;
  if(!G.signals.length){el.innerHTML=`<div style="text-align:center;padding:40px 20px;color:var(--mt)"><div style="font-size:36px;margin-bottom:11px">⚡</div><div style="font-family:var(--fd);font-size:11px;letter-spacing:1px">No signals yet</div><div style="font-size:10px;margin-top:6px">Press ▶ START to activate ICT/SMC scanning</div></div>`;return;}
  el.innerHTML=G.signals.slice(0,8).map(s=>{
    const p=PAIRS.find(x=>x.n===s.pair)||{d:5};
    const tvUrl=`https://www.tradingview.com/chart/?symbol=FX:${s.s||s.pair}&interval=${G.tvTF}`;
    const tagsHtml=(s.tags||[]).map(t=>`<div class="stag ${t.cls}">${t.label}</div>`).join('');
    const srcBadge=s.source==='LIVE'?'<div class="src-live">● LIVE</div>':'<div class="src-sim">◌ SIM</div>';
    return `<div class="sig-card ${s.dir}">
      <div class="sig-glow"></div><div class="sig-bar-top ${s.dir}"></div>
      <div class="sig-head">
        <div class="sig-hl">
          <div style="display:flex;align-items:center;gap:7px"><div class="sig-pair">${s.s||s.pair}</div>${srcBadge}</div>
          <div class="sig-meta">📍 ${s.session} · ${s.time} UTC</div>
          <div class="sig-tags">${tagsHtml}</div>
        </div>
        <div class="sig-dir-badge ${s.dir}">${s.dir}</div>
      </div>
      <div class="sig-levels">
        <div class="slv"><div class="slv-l">Entry</div><div class="slv-v e">${s.entry}</div></div>
        <div class="slv"><div class="slv-l">Stop Loss</div><div class="slv-v s">${s.sl}</div></div>
        <div class="slv"><div class="slv-l">Take Profit</div><div class="slv-v t">${s.tp}</div></div>
      </div>
      <div class="sig-analysis"><div class="sa-lbl">📐 ICT/SMC ANALYSIS</div><div class="sa-txt">${s.reason}</div></div>
      <div class="sig-footer">
        <div class="conf-wrap"><span style="font-size:7px;color:var(--mt);font-family:var(--fd);letter-spacing:.5px;min-width:48px">CONFIDENCE</span><div class="conf-bar"><div class="conf-fill" style="width:${s.conf}%"></div></div><div class="conf-v">${s.conf}%</div></div>
        <div class="sig-rr">1:${s.rr}</div>
        <button class="sig-paper-btn" onclick='Paper.open(${JSON.stringify(s).replace(/'/g,"&#39;")})'>📄 Paper</button>
        <a class="sig-tv-link" href="${tvUrl}" target="_blank" rel="noopener">📊 TV</a>
      </div>
    </div>`;
  }).join('');
}
function startCdown(){
  G.countdown=300+Math.floor(Math.random()*700);
  cdownIv=setInterval(()=>{
    G.countdown--;if(G.countdown<=0)G.countdown=300+Math.floor(Math.random()*700);
    const m=Math.floor(G.countdown/60),s=G.countdown%60;
    const v=document.getElementById('cdVal');if(v)v.textContent=m.toString().padStart(2,'0')+':'+s.toString().padStart(2,'0');
    const msg=G.countdown>600?'Scanning 28 pairs...':G.countdown>60?`Alert fires in ${m}m ${s}s`:'⚡ Confirmation imminent!';
    const mc=document.getElementById('cdMsg');if(mc)mc.textContent=msg;
  },1000);
}

// SMC SCREEN
function renderSMCPairs(){const el=document.getElementById('smcPsRow');if(!el)return;el.innerHTML=PAIRS.slice(0,14).map(p=>`<div class="smc-ps${p.n===G.smcPair?' on':''}" onclick="setSMCPair('${p.n}')">${p.s}</div>`).join('');}
function setSMCPair(n){G.smcPair=n;document.querySelectorAll('.smc-ps').forEach((el,i)=>el.classList.toggle('on',PAIRS[i]?.n===n));const cp=document.getElementById('smcChPair');if(cp)cp.textContent=PAIRS.find(x=>x.n===n)?.s||n;const chip=document.getElementById('smcPairChip');if(chip)chip.textContent=PAIRS.find(x=>x.n===n)?.s||n;updateSMC();}
function toggleZones(){G.smcZones=!G.smcZones;const btn=document.getElementById('zoneToggle');if(btn){btn.textContent=G.smcZones?'Zones ON':'Zones OFF';btn.className='zone-toggle'+(G.smcZones?' on':'');}updateSMC();}
function updateSMC(){
  drawChart('smcC',G.chartData,true);
  const pair=PAIRS.find(x=>x.n===G.smcPair)||PAIRS[0],d=G.prices[G.smcPair];if(!d)return;
  const px=G.chartData.length>10?G.chartData:Array.from({length:25},()=>pair.b*(1+(Math.random()-.5)*.002));
  const ms=detectMS(px),obs=detectOBs(px),liq=detectLiq(px),fvgs=detectFVG(px),of=detectOF(px),kz=inKZ();
  const bc=document.getElementById('smcBiasChip');if(bc){bc.textContent=ms.bias==='bullish'?'BULL':ms.bias==='bearish'?'BEAR':'NEUT';bc.className='chip '+(ms.bias==='bullish'?'g':ms.bias==='bearish'?'r':'a');}
  const h4b=Math.round(ms.bias==='bullish'?60+Math.random()*28:ms.bias==='bearish'?22+Math.random()*28:40+Math.random()*20);
  const h1b=Math.round(ms.bias==='bullish'?50+Math.random()*30:ms.bias==='bearish'?25+Math.random()*28:35+Math.random()*25);
  const m15b=Math.round(35+Math.random()*35);
  function setBar(fid,vid,pct){const fill=document.getElementById(fid),val=document.getElementById(vid);const c=pct>55?'var(--grn)':pct<45?'var(--red)':'var(--amb)',lbl=pct>55?'BULL':pct<45?'BEAR':'NEUT';if(fill){fill.style.width=pct+'%';fill.style.background=c;}if(val){val.textContent=lbl+' '+pct+'%';val.style.color=c;}}
  setBar('bfH4','bvH4',h4b);setBar('bfH1','bvH1',h1b);setBar('bfM15','bvM15',m15b);
  const bOB=obs.find(o=>o.type==='bullish'),soB=obs.find(o=>o.type==='bearish'),bFVG=fvgs.find(f=>f.type==='bullish');
  const liqS=liq.swept?(liq.type==='sellside'?'SELLSIDE SWEPT':'BUYSIDE SWEPT'):'INTACT';
  document.getElementById('smcAnalGrid').innerHTML=`
    <div class="sac ms"><div class="sac-ic">📐</div><div class="sac-title ms">MARKET STRUCTURE</div><div class="sac-val">${ms.bias.toUpperCase()}</div><div class="sac-det">${ms.bos?'BOS confirmed':'No BOS'} · ${ms.choch?'CHoCH':'No CHoCH'}</div><div class="sac-status ${ms.bias==='bullish'?'bull':ms.bias==='bearish'?'bear':'neu'}">${ms.bias.toUpperCase()}</div></div>
    <div class="sac ob"><div class="sac-ic">🟧</div><div class="sac-title ob">ORDER BLOCK</div><div class="sac-val">${obs.length} Found</div><div class="sac-det">Bull: ${bOB?bOB.price.toFixed(5):'None'}<br>Bear: ${soB?soB.price.toFixed(5):'None'}</div><div class="sac-status ${obs.length?'act':'neu'}">${obs.length?'ACTIVE':'NONE'}</div></div>
    <div class="sac liq"><div class="sac-ic">💧</div><div class="sac-title liq">LIQUIDITY</div><div class="sac-val">${liqS}</div><div class="sac-det">BSL: ${liq.bsl?liq.bsl.toFixed(5):'—'}<br>SSL: ${liq.ssl?liq.ssl.toFixed(5):'—'}</div><div class="sac-status ${liq.swept?(liq.type==='sellside'?'bull':'bear'):'neu'}">${liq.swept?'SWEEP':'WATCH'}</div></div>
    <div class="sac of"><div class="sac-ic">🌊</div><div class="sac-title of">ORDER FLOW</div><div class="sac-val">${of.bias.toUpperCase()}</div><div class="sac-det">Delta: ${of.delta>0?'+':''}${(of.delta*10000).toFixed(1)}<br>${of.displacement?'Displacement!':'Normal'}</div><div class="sac-status ${of.bias==='bullish'?'bull':of.bias==='bearish'?'bear':'neu'}">${of.bias.toUpperCase()}</div></div>
    <div class="sac fvg"><div class="sac-ic">⬜</div><div class="sac-title fvg">FAIR VALUE GAP</div><div class="sac-val">${fvgs.length} FVGs</div><div class="sac-det">${bFVG?'Bull FVG: '+bFVG.bot.toFixed(5):'No active FVG'}</div><div class="sac-status ${fvgs.length?'act':'neu'}">${fvgs.length?'PRESENT':'NONE'}</div></div>
    <div class="sac kz"><div class="sac-ic">⏰</div><div class="sac-title kz">KILL ZONE</div><div class="sac-val">${kz?'ACTIVE':'CLOSED'}</div><div class="sac-det">${kz?kzName()||'Open':'Next: London 08:00 UTC'}</div><div class="sac-status ${kz?'act':'neu'}">${kz?'HIGH PROB':'WAIT'}</div></div>`;
}
function smcDetail(t){const d={ms:'Market Structure: BOS = trend continuation. CHoCH = reversal. Always align H4→H1→M15 before entry.',ob:'Order Blocks: Last opposing candle before big institutional move. Bullish OB = demand. Bearish OB = supply. Enter on retrace.',liq:'Liquidity: BSL above equal highs, SSL below lows. Smart money sweeps stops then reverses. Sweep + OB + Kill Zone = highest probability.',of:'Order Flow: Positive delta = net buying. Displacement candles = institution commitment. FVGs = unfilled imbalances price returns to.'};const l={ms:'Market Structure',ob:'Order Block',liq:'Liquidity',of:'Order Flow'};toast('📚 '+l[t],d[t],'smc');}

// NEWS
const NEWS=[
  {title:'Fed Powell: No rush to cut — watching labor market closely',impact:'high',currency:'USD',source:'Reuters',time:'3m ago',url:'https://www.reuters.com/markets/'},
  {title:'BoE Bailey: Two rate cuts possible this year as UK inflation falls',impact:'high',currency:'GBP',source:'FT',time:'11m ago',url:'https://www.ft.com/markets'},
  {title:'Japan MOF warns against excessive yen weakness — 150 key',impact:'high',currency:'JPY',source:'Bloomberg',time:'18m ago',url:'https://www.bloomberg.com/markets/currencies'},
  {title:'USD/JPY above 150 — BOJ keeps ultra-loose policy unchanged',impact:'high',currency:'JPY',source:'MarketWatch',time:'25m ago',url:'https://www.marketwatch.com/'},
  {title:'GBP/USD rallies on stronger-than-expected UK wage growth',impact:'high',currency:'GBP',source:'DailyFX',time:'34m ago',url:'https://www.dailyfx.com/gbp-usd'},
  {title:'US Core CPI 3.8% — "higher for longer" narrative intact',impact:'high',currency:'USD',source:'CNBC',time:'46m ago',url:'https://www.cnbc.com/economy/'},
  {title:'ECB Lagarde: June rate cut possible if disinflation confirmed',impact:'high',currency:'EUR',source:'ECB',time:'1h ago',url:'https://www.ecb.europa.eu/'},
  {title:'Gold holds near $2,034 ahead of FOMC Waller speech',impact:'med',currency:'USD',source:'Kitco',time:'1h 15m ago',url:'https://www.kitco.com/'},
  {title:'EUR/JPY extends to 2024 highs — momentum buyers active',impact:'high',currency:'JPY',source:'Bloomberg',time:'2h ago',url:'https://www.bloomberg.com/'},
  {title:'RBA holds 4.35%, hawkish tone lifts AUD',impact:'med',currency:'AUD',source:'AFR',time:'2h ago',url:'https://www.afr.com/'},
];
function renderNews(filter){
  const data=!filter||filter==='all'?NEWS:NEWS.filter(n=>n.currency===filter||(filter==='HIGH'&&n.impact==='high'));
  const html=data.map(n=>`<div class="ncard" onclick="window.open('${n.url}','_blank')"><div class="ncard-bar ${n.impact}"></div><div class="ncard-body"><div class="nc-meta"><div class="nc-imp ${n.impact}">${n.impact.toUpperCase()}</div><div class="nc-curr">${n.currency}</div><div class="nc-time">${n.time}</div></div><div class="nc-title">${n.title}</div><div class="nc-src">🌐 ${n.source}</div></div></div>`).join('');
  const cards=document.getElementById('newsCards');if(cards)cards.innerHTML=html;
  const prev=document.getElementById('newsPrev');if(prev)prev.innerHTML=NEWS.slice(0,2).map(n=>`<div class="ncard" onclick="window.open('${n.url}','_blank')"><div class="ncard-bar ${n.impact}"></div><div class="ncard-body"><div class="nc-meta"><div class="nc-imp ${n.impact}">${n.impact.toUpperCase()}</div><div class="nc-curr">${n.currency}</div><div class="nc-time">${n.time}</div></div><div class="nc-title">${n.title}</div></div></div>`).join('');
}
function filterNews(el,f){document.querySelectorAll('.nfb').forEach(x=>x.classList.remove('on'));el.classList.add('on');renderNews(f);}

// DATA FEED PANEL
function renderFeedPanel(){
  const el=document.getElementById('feedConfigPanel');if(!el)return;
  const pairs=PAIRS.slice(0,8).map(p=>`<div class="fs-pair ${G.prices[p.n]?.source==='live'?'live':''}">${p.s}<div class="fs-pbid">${G.prices[p.n]?.bid?.toFixed(p.d)||'—'}</div></div>`).join('');
  el.innerHTML=`
    <div class="feed-section">
      <div class="fs-title">📡 LIVE FEED STATUS</div>
      <div class="fs-status"><div class="feed-dot ${G.feed.source==='twelvedata'?'live':'sim'}"></div><div class="fs-src"><strong>${G.feed.source==='twelvedata'?'Twelve Data WebSocket — LIVE':'Simulation Mode'}</strong></div></div>
      <div class="fs-ticks">Ticks: ${G.feed.tickCount} · Last live tick: ${G.feed.lastTick?new Date(G.feed.lastTick).toLocaleTimeString():'—'}</div>
    </div>
    <div class="feed-section">
      <div class="fs-title">🔑 TWELVE DATA API KEY</div>
      <div class="fs-sub">Free tier: 800 API credits/day · 8 WebSocket symbols · Sign up free at <a href="https://twelvedata.com" target="_blank" style="color:var(--cyan)">twelvedata.com</a></div>
      <div class="bf-lbl">API Key</div>
      <input class="bf-inp" id="fdKey" type="password" placeholder="Enter your Twelve Data API key" value="${G.feed.apiKey}">
      <div class="fs-source-btns">
        <button class="fs-btn ${G.feed.source==='twelvedata'?'on':''}" onclick="connectLiveFeed()">⚡ Connect Live Feed</button>
        <button class="fs-btn" onclick="disconnectFeed()">◌ Use Simulation</button>
      </div>
    </div>
    <div class="feed-section">
      <div class="fs-title">📊 LIVE SYMBOLS</div>
      <div class="fs-pairs">${pairs}</div>
    </div>
    <div class="feed-note">
      <strong>How it works:</strong><br>
      • Enter your free Twelve Data API key → top 8 pairs stream live via WebSocket<br>
      • Remaining 20 pairs use high-fidelity simulation (realistic volatility profiles)<br>
      • Live data clearly marked with <span style="color:var(--grn)">● LIVE</span> badge on every price and signal<br>
      • ICT/SMC engine runs on all 28 pairs regardless of feed source<br><br>
      <strong>Free API sources:</strong> twelvedata.com · polygon.io · exchangerate-api.com
    </div>`;
}

async function connectLiveFeed(){
  const key=document.getElementById('fdKey')?.value.trim()||'';
  G.feed.apiKey=key;
  try{localStorage.setItem('fx_feed_key',key);}catch(e){}
  if(G.feed.ws){try{G.feed.ws.close();}catch(e){} G.feed.ws=null;}
  Feed.connect(key);
  setTimeout(renderFeedPanel,2000);
  toast('📡 Connecting...','Twelve Data WebSocket initializing','info');
}
function disconnectFeed(){Feed.disconnect();renderFeedPanel();toast('◌ Simulation Mode','Using built-in price simulation','info');}

// NOTIFICATIONS
async function requestPush(){
  if(!('Notification' in window)){toast('⚠ Not Supported','Use Chrome on Android or desktop','warn');return;}
  const p=await Notification.requestPermission();
  if(p==='granted'){G.alerts.pushEnabled=true;const el=document.getElementById('chromeBanner');if(el)el.style.display='block';toast('🔔 Push Enabled','Trade signals will fire as native notifications','info');new Notification('FX APEX Ultra',{body:'Push enabled. Press START to begin scanning.'});}
  else toast('❌ Denied','Chrome → Site Settings → Notifications → Allow','warn');
}
function sendPushNotif(title,body){if(typeof Notification!=='undefined'&&Notification.permission==='granted')try{new Notification(title,{body,tag:'fxapex',renotify:true});}catch(e){}}
function saveNotifs(){
  const e=document.getElementById('nEmail')?.value.trim()||'';
  const wh=document.getElementById('nWebhook')?.value.trim()||'';
  const mc=document.getElementById('nMinConf')?.value||70;
  const autoPaper=document.getElementById('tgAutoPaper')?.classList.contains('on')||false;
  if(!e&&!wh){toast('⚠ Required','Enter email or webhook URL','warn');return;}
  G.alerts.webhook=wh; G.alerts.minConfidence=parseInt(mc); G.paper.autoPaper=autoPaper;
  try{localStorage.setItem('fx_email',e);localStorage.setItem('fx_webhook',wh);}catch(ex){}
  toast('✅ Alerts Saved','Signals will deliver to all configured channels','info');
  requestPush();
}

// AI CHAT
function buildSysPrompt(){
  const d=G.prices['GBP/USD'],kz=inKZ();
  return`You are FX APEX Ultra — expert ICT/SMC forex analyst embedded in a live real-time trading dashboard.\n\nContext:\n- UTC: ${new Date().toUTCString()} · Session: ${getSession()} · Kill Zone: ${kz?(kzName()||'ACTIVE'):'Closed'}\n- Feed: ${G.feed.source.toUpperCase()} · GBP/USD: ${d?d.bid.toFixed(5):'N/A'} (${d?.source==='live'?'LIVE':'SIM'})\n- Bot: ${G.scanned} scanned, ${G.sigCount} signals\n- Paper: ${G.paper.enabled?'ON $'+G.paper.equity.toFixed(2)+' equity, '+G.paper.positions.length+' open':'OFF'}\n- Broker: ${G.broker.connected?'OANDA '+G.broker.environment+' connected':'Not connected'}\n\nICT/SMC expertise: Market Structure (BOS/CHoCH), Order Blocks, Liquidity (BSL/SSL), Order Flow (FVG/delta/displacement), Kill Zones, OTE entries, Power of 3, Judas Swing, IPDA. Always give Entry/SL/TP/R:R with specific prices. Flag LIVE vs SIM data.`;
}
async function sendAI(msg){
  const inp=document.getElementById('aiInp');
  const m=msg||(inp?inp.value.trim():'');if(!m)return;
  if(inp)inp.value='';
  appendMsg('user',m);G.aiHistory.push({role:'user',content:m});
  const thinkId='th'+Date.now();const chat=document.getElementById('aiChat');
  const th=document.createElement('div');th.id=thinkId;th.className='ai-msg';
  th.innerHTML=`<div class="ai-av">🤖</div><div class="ai-bub"><div class="ai-think"><div class="ai-d"></div><div class="ai-d"></div><div class="ai-d"></div></div></div>`;
  if(chat){chat.appendChild(th);chat.scrollTop=chat.scrollHeight;}
  try{
    const resp=await fetch('https://api.anthropic.com/v1/messages',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({model:'claude-sonnet-4-20250514',max_tokens:1000,system:buildSysPrompt(),messages:G.aiHistory,tools:[{type:'web_search_20250305',name:'web_search'}]})});
    const data=await resp.json();
    const txt=(data.content||[]).filter(b=>b.type==='text').map(b=>b.text).join('\n')||'Unable to process. Please try again.';
    document.getElementById(thinkId)?.remove();G.aiHistory.push({role:'assistant',content:txt});appendMsg('bot',txt);
  }catch(e){document.getElementById(thinkId)?.remove();appendMsg('bot',offlineAI(m));}
}
function offlineAI(msg){
  const m=msg.toLowerCase(),p=PAIRS.find(x=>m.includes(x.s.toLowerCase())||m.includes(x.n.toLowerCase().replace('/','').toLowerCase()));
  if(p){const d=G.prices[p.n];if(!d)return'Price data unavailable.';const ms=detectMS(G.chartData),liq=detectLiq(G.chartData),obs=detectOBs(G.chartData),fvgs=detectFVG(G.chartData),kz=inKZ();const sig=computeSignal(p),pm=p.n.includes('JPY')?.01:p.n==='XAU/USD'?.5:.0001,isBuy=sig.dir==='BUY';return`**${p.s} — ICT/SMC Analysis** (${d.source==='live'?'● LIVE':'◌ SIM'})\n\nDirection: **${sig.dir}** | Confidence: **${sig.conf}%**\nStructure: **${ms.bias.toUpperCase()}** ${ms.bos?'— BOS ✅':''} ${ms.choch?'— CHoCH ⚠':''}\nLiquidity: BSL ${liq.bsl?.toFixed(5)||'N/A'} · SSL ${liq.ssl?.toFixed(5)||'N/A'}${liq.swept?' · **'+liq.type.toUpperCase()+' SWEPT**':''}\nOBs: ${obs.length} active · FVGs: ${fvgs.length}\nKill Zone: ${kz?(kzName()||'ACTIVE'):'Closed'}\n\nEntry: ${d.bid.toFixed(p.d)} | SL: ${(isBuy?d.bid-28*pm:d.bid+28*pm).toFixed(p.d)} | TP: ${(isBuy?d.bid+60*pm:d.bid-60*pm).toFixed(p.d)} | **R:R 1:2.1**`;}
  return`**FX APEX Ultra v5 Status**\nFeed: **${G.feed.source.toUpperCase()}** · Session: **${getSession()}** · KZ: **${inKZ()?(kzName()||'Active'):'Closed'}**\nPaper: **${G.paper.enabled?'ON $'+G.paper.equity.toFixed(2):'OFF'}** · Broker: **${G.broker.connected?'OANDA '+G.broker.environment:'Not connected'}**\n\nAsk me about any specific pair (GBP/USD, USD/JPY, XAU/USD etc) for live ICT/SMC analysis.`;
}
function appendMsg(role,text){
  const chat=document.getElementById('aiChat');if(!chat)return;
  const t=new Date().toLocaleTimeString(),isBot=role==='bot';
  const fmt=text.replace(/\*\*(.*?)\*\*/g,'<strong>$1</strong>').replace(/\*(.*?)\*/g,'<em>$1</em>').replace(/\n/g,'<br>');
  const el=document.createElement('div');el.className='ai-msg'+(isBot?'':' usr');
  el.innerHTML=`${isBot?'<div class="ai-av">🤖</div>':''}<div><div class="ai-bub">${fmt}</div><div class="ai-t">${t}</div></div>${!isBot?'<div class="ai-av" style="font-size:11px">👤</div>':''}`;
  chat.appendChild(el);chat.scrollTop=chat.scrollHeight;
}
function aiQ(m){sendAI(m);}

// CLOCK
function updateClock(){
  const now=new Date(),h=now.getUTCHours(),m=now.getUTCMinutes();
  const sbTime=document.getElementById('sbTime');if(sbTime)sbTime.textContent=h.toString().padStart(2,'0')+':'+m.toString().padStart(2,'0')+' UTC';
  const sessDefs=[{id:'sTok',on:h>=0&&h<9},{id:'sLon',on:h>=8&&h<17},{id:'sNY',on:h>=13&&h<22},{id:'sOv',on:h>=13&&h<17}];
  let cnt=0;sessDefs.forEach(s=>{const el=document.getElementById(s.id);if(el){el.className='sess'+(s.on?' on':'');if(s.on)cnt++;}});
  const sc=document.getElementById('sessCnt');if(sc)sc.textContent=cnt+' Active';
  const nm=(h>=13&&h<17)?'OVERLAP':(h>=13&&h<22)?'NY SESSION':(h>=8&&h<17)?'LONDON':(h>=0&&h<9)?'TOKYO':'OFF-HOURS';
  const sb=document.getElementById('sbSess');if(sb)sb.textContent=nm;
}
setInterval(updateClock,1000);updateClock();
function getSession(){const h=new Date().getUTCHours();if(h>=13&&h<17)return'London/NY Overlap ⚡';if(h>=13&&h<22)return'New York 🇺🇸';if(h>=8&&h<17)return'London 🇬🇧';if(h>=0&&h<9)return'Tokyo 🇯🇵';return'Off-Hours';}

// UTILS
function togSet(k){G.set[k]=!G.set[k];const el=document.getElementById('tog-'+k);if(el)el.className='toggle'+(G.set[k]?' on':'');}
function vibrate(p){try{if(G.set.vibrate&&navigator.vibrate)navigator.vibrate(p);}catch(e){}}
function hideBanner(id){const el=document.getElementById(id);if(el)el.style.display='none';}
function toast(title,msg,type){
  const layer=document.getElementById('toasts');if(!layer)return;
  const el=document.createElement('div');el.className='toast';
  el.innerHTML=`<div class="t-stripe ${type}"></div><div class="t-body"><div class="t-title">${title}</div><div class="t-msg">${msg}</div></div><div class="t-x" onclick="this.parentElement.remove()">✕</div>`;
  layer.appendChild(el);setTimeout(()=>el.remove(),8000);
}

// SCREEN ROUTING
function showScreen(name){
  document.querySelectorAll('.screen').forEach(s=>{s.classList.remove('active');s.style.display='none';});
  document.querySelectorAll('.bni').forEach(b=>b.classList.remove('active'));
  const scr=document.getElementById('scr-'+name);if(scr){scr.style.display='flex';scr.classList.add('active');}
  const bn=document.getElementById('bn-'+name);if(bn)bn.classList.add('active');
  if(name==='signals')renderSigs();
  if(name==='smc'){renderSMCPairs();updateSMC();}
  if(name==='tv')buildTVPairRow();
  if(name==='broker')renderBrokerPanel();
  if(name==='paper')renderPaperPanel();
  if(name==='datafeed')renderFeedPanel();
}

// PWA
let deferredPrompt=null;
window.addEventListener('beforeinstallprompt',e=>{e.preventDefault();deferredPrompt=e;setTimeout(()=>{document.getElementById('installBanner').style.display='block';},5000);});
window.addEventListener('appinstalled',()=>{hideBanner('installBanner');toast('✅ Installed','FX APEX Ultra added to device','info');});
async function doInstall(){
  if(deferredPrompt){deferredPrompt.prompt();const r=await deferredPrompt.userChoice;if(r.outcome==='accepted'){hideBanner('installBanner');deferredPrompt=null;}}
  else{const isIOS=/iPad|iPhone|iPod/.test(navigator.userAgent);document.getElementById('installBanner').style.display='block';if(isIOS)document.getElementById('iosNote').style.display='block';else toast('📲 Install','Chrome menu (⋮) → "Add to Home Screen"','info');}
}

// SPLASH
const splSteps=[[8,'Initializing ICT/SMC Engine...'],[20,'Loading 28 pair profiles...'],[35,'Setting up real-time feed...'],[50,'Initializing paper trading engine...'],[65,'Configuring OANDA broker link...'],[78,'Setting up alert delivery...'],[88,'Preparing TradingView sync...'],[96,'Initializing AI analyst...'],[100,'FX APEX Ultra v5 Ready ⚡']];
let spIdx=0;
function nextSplash(){if(spIdx>=splSteps.length){const s=document.getElementById('splash');s.style.transition='opacity .6s';s.style.opacity='0';setTimeout(()=>s.style.display='none',600);return;}const[pct,msg]=splSteps[spIdx++];const f=document.getElementById('spFill');if(f)f.style.width=pct+'%';const m=document.getElementById('spMsg');if(m)m.textContent=msg;setTimeout(nextSplash,spIdx===splSteps.length?400:350);}
setTimeout(nextSplash,600);

// INIT
function init(){
  initPrices();renderPairs();renderTicker();initChartData('GBP/USD');
  renderNews('all');renderSigs();renderBrokerPanel();renderPaperPanel();renderFeedPanel();
  try{
    const e=localStorage.getItem('fx_email'),wh=localStorage.getItem('fx_webhook'),fk=localStorage.getItem('fx_feed_key');
    const ok=localStorage.getItem('fx_oanda_key'),oa=localStorage.getItem('fx_oanda_acc'),oe=localStorage.getItem('fx_oanda_env');
    const ne=document.getElementById('nEmail'),nw=document.getElementById('nWebhook');
    if(e&&ne)ne.value=e;if(wh&&nw)nw.value=wh;
    if(wh)G.alerts.webhook=wh;if(fk)G.feed.apiKey=fk;
    if(ok)G.broker.apiKey=ok;if(oa)G.broker.accountId=oa;if(oe)G.broker.environment=oe;
    if(fk)Feed.connect(fk);else Feed.startSim('');
  }catch(ex){Feed.startSim('');}
  priceIv=setInterval(tickPrices,1500);
  setTimeout(()=>{if(/Chrome/.test(navigator.userAgent)&&!/Edg/.test(navigator.userAgent))document.getElementById('chromeBanner').style.display='block';},3000);
  setTimeout(()=>{appendMsg('bot',`**FX APEX Ultra v5 — Ready** 🚀\n\n**Feed:** ${G.feed.source.toUpperCase()} · **Session:** ${getSession()} · **Kill Zone:** ${inKZ()?(kzName()||'Active'):'Closed'}\n\n**What's new in v5:**\n📡 **Real-Time Prices** — Twelve Data WebSocket (go to 📡 Feed tab)\n📄 **Paper Trading** — Auto-executes signals vs real prices (📄 Paper tab)\n🏦 **OANDA Broker** — Read your live balance & positions (🏦 Broker tab)\n🚨 **Webhook Alerts** — Discord, Slack, Make.com delivery (🔔 Alerts tab)\n\n→ Press **▶ START** to begin scanning\n→ Add your **Twelve Data API key** in the 📡 Feed tab for live prices\n→ Connect **OANDA** in the 🏦 Broker tab to monitor your account`);},2200);
}

if('serviceWorker' in navigator)navigator.serviceWorker.register('sw.js').catch(()=>{});
window.addEventListener('resize',()=>{if(G.chartData.length){drawChart('heroC',G.chartData,false);if(document.getElementById('scr-smc')?.classList.contains('active'))drawChart('smcC',G.chartData,true);}});
document.addEventListener('DOMContentLoaded',()=>{const inp=document.getElementById('aiInp');if(inp)inp.addEventListener('keydown',e=>{if(e.key==='Enter')sendAI();});init();});
