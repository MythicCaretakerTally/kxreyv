// 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh

// ─── State ────────────────────────────────────────────────────────────────────
const S = {
  address: '',
  limitOrders: {},  // String(oid) → order
  positions: {},    // coin → position
  prices: {},       // coin → float
  histCount: 0,
  ordersTab: 'PERP',
  histTrades: [],
  trackingPnl: { realized: 0, net: 0, fees: 0, trades: 0 }  // PnL since tracking start
};

// Tracks which coins are in the filter combobox (to avoid unnecessary rebuilds)
let _filterCoins = new Set();
// Flag: has the first full render been done?
let _initDone = false;
// Tracks orders that are currently being removed (to avoid double-scheduling)
const _removing = new Set();

let sse = null, refreshTimer = null, slowTimer = null;
const SLOW_REFRESH_MS = 300000, MAX_FEED = 120;  // 5-min refresh for DB-only data

// History pagination state
let _histPage = 0, _histTotal = 0, _histPageSize = 50;
let _histSortCol = 'closed_at', _histSortDir = 'desc', _histCoinFilter = '';
let _histReloadTimer = null;

// Coin breakdown mode
let _breakdownMode = 'since';
let _allTimeBreakdown = null;

// ─── Utils ────────────────────────────────────────────────────────────────────
const $ = id => document.getElementById(id);

function fmt(v, d=2) {
  if (v == null || isNaN(+v)) return '—';
  return (+v).toLocaleString('en-US', {minimumFractionDigits:d, maximumFractionDigits:d});
}
function fmtPx(v) {
  if (v == null || isNaN(+v)) return '—';
  const n=+v; return n>=1000?fmt(n,2):n>=1?fmt(n,4):fmt(n,6);
}
function fmtPnl(v) {
  if (v==null||isNaN(+v)) return '—';
  const n=+v; return (n>=0?'+':'')+fmt(n,2);
}
function fmtTs(ms) {
  if (!ms) return '—';
  return new Date(+ms).toISOString().replace('T',' ').slice(0,16)+' UTC';
}
function now8() { return new Date().toISOString().slice(11,19); }
function shortAddr(a) { return a?a.slice(0,6)+'…'+a.slice(-4):''; }
function pc(v) { return v==null?'': +v>=0?'g':'r'; }

// ─── Section toggles (user-driven only, never auto-triggered on refresh) ──────
function toggleSec(id) {
  const sec=$(id), arrow=sec.querySelector('.sec-arrow');
  sec.classList.toggle('closed');
  arrow.style.transform = sec.classList.contains('closed') ? 'rotate(-90deg)' : '';
}
// Open only once (on first data load), ignore if user already interacted
const _sectionOpened = {};
function openSecOnce(id) {
  if (_sectionOpened[id]) return;
  _sectionOpened[id] = true;
  const sec=$(id);
  if (sec && sec.classList.contains('closed')) toggleSec(id);
}
function toggleSide(name) {
  const body=$(name+'-body'), arrow=$(name+'-arrow');
  if (!body) return;
  body.classList.toggle('closed');
  if (arrow) arrow.style.transform = body.classList.contains('closed')?'rotate(-90deg)':'';
}

// ─── SSE ─────────────────────────────────────────────────────────────────────
function connectSSE() {
  if (sse) { try{sse.close();}catch(e){} }
  sse = new EventSource('/api/events');
  sse.onmessage = e => { try{dispatch(JSON.parse(e.data));}catch(ex){console.error(ex);} };
  sse.onerror = () => { setSt('ws','x','SSE reconnecting…'); setTimeout(connectSSE,3500); };
  setSt('ws','g','SSE connected');
}

function dispatch(msg) {
  if (!msg||!msg.type) return;
  if (msg.type==='ping') return;
  if (msg.type==='prices') { onPrices(msg.data); return; }
  if (msg.type==='status') { onWsStatus(msg); return; }
  if (msg.type==='event') {
    const isActive=!S.address||!msg.wallet||msg.wallet===S.address;
    // webData2 / orderUpdates: update UI only for active wallet
    if (isActive) {
      if (msg.channel==='webData2') onWebData2(msg.data);
      else if (msg.channel==='orderUpdates') onOrderUpdates(msg.data);
    }
    // webData2 for ALL wallets → capture trader state (balance + positions) for simulation
    if (msg.channel==='webData2' && msg.wallet) _simCaptureTraderState(msg.wallet, msg.data);
    // userFills: process from ALL wallets
    if (msg.channel==='userFills') onUserFills(msg.data, msg.wallet, isActive);
  }
}
function onWsStatus(msg) {
  const m={connected:'g',reconnecting:'y',unsubscribed:'x'};
  // Briefly show which wallet changed, then refresh global count
  setSt('ws',m[msg.status]||'x',`WS: ${msg.status} (${shortAddr(msg.wallet)})`);
  loadSubs();
  _refreshWalletDots();
}

// ─── API ─────────────────────────────────────────────────────────────────────
async function doAnalyze() {
  const addr=$('addr-input').value.trim().toLowerCase();
  if (!addr.startsWith('0x')||addr.length<10){alert('Enter a valid 0x address');return;}
  S.address=addr; _initDone=false;
  setSt('analyze','y','Loading…');
  try {
    const r=await post('/api/analyze',{address:addr});
    if (r.error) throw new Error(r.error);
    _allTimeBreakdown=r.coin_breakdown||null;
    applyAnalyze(r, true);
    _histPage=0; loadDbHistory(addr);
    loadTrackingStats(addr);
    loadActivity(_activityDays);
    loadOrderStats();
    loadDashboard();
    setSt('analyze','g',`${r.fills_count} fills · analyzed ${now8()}`);
    scheduleSlowRefresh();
  } catch(err){ setSt('analyze','r','Error: '+err.message); }
}

async function doSubscribe() {
  const addr=$('addr-input').value.trim().toLowerCase();
  if (!addr.startsWith('0x')){alert('Enter a valid 0x address');return;}
  try {
    const r=await post('/api/subscribe',{address:addr});
    if (r.error) throw new Error(r.error);
    renderSubs(r.subscriptions);
    $('unsub-btn').style.display='';
    $('unsub-btn').dataset.addr=addr;
  } catch(err){alert('Subscribe error: '+err.message);}
}
async function doUnsubscribeActive() {
  const addr=$('unsub-btn').dataset.addr||S.address;
  if (!addr) return;
  const r=await post('/api/unsubscribe',{address:addr});
  renderSubs(r.subscriptions||[]);
  $('unsub-btn').style.display='none';
}
async function unsubAddr(addr) {
  const r=await post('/api/unsubscribe',{address:addr});
  renderSubs(r.subscriptions||[]);
  if (addr===S.address) $('unsub-btn').style.display='none';
}
async function loadSubs() {
  try {
    const subs=await(await fetch('/api/subscriptions')).json();
    renderSubs(subs);
    const n=subs.length;
    setSt('ws',n>0?'g':'x',`WS: ${n} wallet${n!==1?'s':''} live`);
  } catch(e) {}
}
async function post(url,body) {
  const r=await fetch(url,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
  return r.json();
}

function scheduleSlowRefresh() {
  clearTimeout(slowTimer);
  slowTimer = setTimeout(async () => {
    if (!S.address) return;
    loadActivity(_activityDays);
    loadOrderStats();
    loadDashboard();
    loadTrackingStats(S.address);
    scheduleSlowRefresh();
  }, SLOW_REFRESH_MS);
}

function setSt(key,dot,text) {
  const el=$('st-'+key); if (!el) return;
  const pulse=dot==='y'?' dot-pulse':'';
  el.innerHTML=dot?`<span class="dot dot-${dot}${pulse}"></span>${text}`:text;
}

// ─── Main data handler ────────────────────────────────────────────────────────
// isInit=true → full render (first load or new address)
// isInit=false → patch values only, no DOM structure changes
function applyAnalyze(data, isInit) {
  if (isInit) {
    // Wipe state for new wallet
    S.limitOrders={};
    S.positions={};
    S.histCount=0;
    _filterCoins=new Set();
    _removing.clear();
  }

  if (data.stats) {
    if (isInit) renderAccount(data.stats);
    else patchAccount(data.stats);
  }

  if (data.open_positions) {
    if (isInit) {
      S.positions={};
      for (const p of data.open_positions) S.positions[p.coin]=normalizePos(p);
      renderPositions();
      openSecOnce('sec-pos');
    } else {
      patchPositions(data.open_positions);
    }
  }

  if (data.pending_orders) {
    if (isInit) {
      S.limitOrders={};
      for (const o of data.pending_orders) {
        S.limitOrders[String(o.order_id)]=normalizeOrder(o);
      }
      renderOrders();
      openSecOnce('sec-orders');
    } else {
      reconcileOrders(data.pending_orders);
    }
  }

  if (data.closed_trades && isInit) {
    // History loaded from DB in doAnalyze() → loadDbHistory(); fallback to these trades
    if (data.closed_trades.length) openSecOnce('sec-hist');
  }

  if (data.coin_breakdown && isInit) {
    _allTimeBreakdown = data.coin_breakdown;
    loadBreakdown();
  }

  if (isInit) _initDone=true;
}

// ─── Normalizers ─────────────────────────────────────────────────────────────
function normalizePos(p) {
  return {
    coin:p.coin, szi:p.size,
    entryPx:p.entry_px, unrealizedPnl:p.unrealized_pnl,
    roe:p.roe_pct, leverage:p.leverage, leverageType:'cross',
    liquidationPx:p.liq_px,
    markPx:p.mark_px||S.prices[p.coin],
    notional:p.pos_val_usd,
    marginUsed:p.pos_val_usd&&p.leverage?p.pos_val_usd/p.leverage:null
  };
}

function normalizeOrder(o) {
  return {
    oid:String(o.order_id), coin:o.coin, side:o.side,
    limitPx:o.limit_px, triggerPx:o.trigger_px, sz:o.size,
    notional:o.notional_usd, placedAt:o.placed_at,
    status:'open', marketType:o.market_type||'PERP',
    leverage:o.leverage, marginUsd:o.margin_usd,
    orderType:o.order_type||'Limit', tpsl:o.tpsl
  };
}

function normalizePosWs(p) {
  return {
    coin:p.coin, szi:+(p.szi||0),
    entryPx:+(p.entryPx||0), unrealizedPnl:+(p.unrealizedPnl||0),
    roe:+(p.returnOnEquity||0)*100,
    leverage:p.leverage?.value||1, leverageType:p.leverage?.type||'cross',
    liquidationPx:p.liquidationPx?+p.liquidationPx:null,
    markPx:S.prices[p.coin]||+(p.entryPx),
    notional:+(p.positionValue||0),
    marginUsed:+(p.marginUsed||0)
  };
}

// ─── PATCH functions (no DOM structure changes) ───────────────────────────────
function patchAccount(stats) {
  // Update only the value cells inside the existing stats grid
  const fields=['account_value','total_pnl','win_rate_pct','trade_count',
                'total_volume','total_fees','avg_trade_pnl','sharpe','total_funding'];
  for (const k of fields) {
    const el=document.querySelector(`[data-stat="${k}"]`);
    if (!el||stats[k]==null) continue;
    const renders={
      account_value:v=>`$${fmt(v)}`,
      total_pnl:v=>`<span class="${pc(v)}">${fmtPnl(v)}</span>`,
      win_rate_pct:v=>fmt(v,1)+'%',
      trade_count:v=>v,
      total_volume:v=>`$${fmt(v,0)}`,
      total_fees:v=>`<span class="r">$${fmt(v,2)}</span>`,
      avg_trade_pnl:v=>`<span class="${pc(v)}">${fmtPnl(v)}</span>`,
      sharpe:v=>fmt(v,2),
      total_funding:v=>`<span class="${pc(v)}">${fmtPnl(v)}</span>`
    };
    if (renders[k]) el.innerHTML=renders[k](stats[k]);
  }
}

function patchPositions(newList) {
  const newCoins=new Set(newList.map(p=>p.coin));
  // Update existing rows
  for (const p of newList) {
    const pos=normalizePos(p);
    S.positions[p.coin]=pos;
    const tr=document.querySelector(`#pos-tbody tr[data-coin="${p.coin}"]`);
    if (tr) {
      const m=+(S.prices[p.coin]||pos.markPx||pos.entryPx);
      const pnl=pos.unrealizedPnl!=null?pos.unrealizedPnl:pos.szi*(m-pos.entryPx);
      const roe=pos.roe!=null?pos.roe:(pos.marginUsed?pnl/pos.marginUsed*100:null);
      tr.querySelector('.pmk').textContent=fmtPx(m);
      const pnlC=tr.querySelector('.ppnl'); pnlC.textContent=fmtPnl(pnl); pnlC.className='ppnl mono '+pc(pnl);
      const roeC=tr.querySelector('.proe'); roeC.textContent=roe!=null?(roe>=0?'+':'')+fmt(roe,2)+'%':'—'; roeC.className='proe mono '+pc(roe);
    } else {
      // New position appeared — append row
      appendPosRow(pos);
      openSecOnce('sec-pos');
    }
    updatePosHeaderRow(p.coin);
  }
  // Remove rows for closed positions
  for (const coin of Object.keys(S.positions)) {
    if (!newCoins.has(coin)) {
      delete S.positions[coin];
      document.querySelector(`#pos-tbody tr[data-coin="${coin}"]`)?.remove();
      document.querySelector(`#orders-tbody tr.pos-hdr-row[data-coin="${coin}"]`)?.remove();
    }
  }
  $('cnt-pos').textContent=Object.keys(S.positions).length;
  if (!document.querySelector('#pos-tbody tr[data-coin]')) {
    $('pos-tbody').innerHTML='<tr class="empty-row"><td colspan="8">No open positions</td></tr>';
  }
  refreshRiskBadges();
}

function reconcileOrders(newList) {
  const apiOids=new Set(newList.map(o=>String(o.order_id)));
  // Update or add orders
  for (const o of newList) {
    const oid=String(o.order_id);
    if (S.limitOrders[oid]) {
      // Just update size in case it changed
      if (S.limitOrders[oid].sz !== o.size) {
        S.limitOrders[oid].sz=o.size;
        const tr=document.querySelector(`#orders-tbody tr[data-oid="${oid}"]`);
        if (tr) tr.querySelector('.ord-sz').textContent=fmt(o.size,4);
      }
    } else {
      // Genuinely new order
      S.limitOrders[oid]=normalizeOrder(o);
      insertOrderRow(oid);
    }
  }
  // Orders in state marked 'open' but absent from API snapshot → canceled
  for (const [oid,ord] of Object.entries(S.limitOrders)) {
    if (ord.status==='open' && !apiOids.has(oid) && !_removing.has(oid)) {
      scheduleRemove(oid,'canceled',800);
    }
  }
  updateOrderCount();
}

// ─── webData2 (live WS snapshot) ─────────────────────────────────────────────
function onWebData2(data) {
  if (!data) return;
  if (data.assetPositions) {
    const newCoins=new Set();
    for (const ap of data.assetPositions) {
      const p=ap.position; if (!p||+p.szi===0) continue;
      const coin=p.coin; newCoins.add(coin);
      const pos=normalizePosWs(p);
      const existed=!!S.positions[coin];
      S.positions[coin]=pos;
      if (!existed) {
        if (_initDone) appendPosRow(pos);
        openSecOnce('sec-pos');
      } else {
        patchPosRow(coin, pos);
      }
      updatePosHeaderRow(coin);
    }
    // Closed positions
    for (const coin of Object.keys(S.positions)) {
      if (!newCoins.has(coin)) {
        feedMsg(`<span class="feed-ts">${now8()}</span><span class="feed-coin">${coin}</span> <span class="dim">position closed</span>`);
        delete S.positions[coin];
        document.querySelector(`#pos-tbody tr[data-coin="${coin}"]`)?.remove();
        document.querySelector(`#orders-tbody tr.pos-hdr-row[data-coin="${coin}"]`)?.remove();
      }
    }
    $('cnt-pos').textContent=Object.keys(S.positions).length;
    if (!document.querySelector('#pos-tbody tr[data-coin]'))
      $('pos-tbody').innerHTML='<tr class="empty-row"><td colspan="8">No open positions</td></tr>';
    refreshRiskBadges();
  }
  if (data.openOrders && _initDone) {
    const snap=new Set(data.openOrders.map(o=>String(o.oid)));
    for (const o of data.openOrders) {
      const oid=String(o.oid);
      if (!S.limitOrders[oid]) {
        S.limitOrders[oid]={
          oid,coin:o.coin,side:o.side==='B'?'BUY':'SELL',
          limitPx:+(o.limitPx||0),triggerPx:+(o.triggerPx||0)||null,sz:+(o.sz||0),
          notional:+(o.sz||0)*+(o.limitPx||0),
          placedAt:o.timestamp?fmtTs(o.timestamp):null,
          status:'open',marketType:'PERP',
          orderType:o.orderType||'Limit',tpsl:o.tpsl
        };
        insertOrderRow(oid);
      }
    }
    for (const [oid,ord] of Object.entries(S.limitOrders)) {
      if (ord.status==='open' && !snap.has(oid) && !_removing.has(oid))
        scheduleRemove(oid,'canceled',800);
    }
    updateOrderCount();
  }
}

// ─── orderUpdates ─────────────────────────────────────────────────────────────
function onOrderUpdates(data) {
  if (!data) return;
  const arr=Array.isArray(data)?data:[data];
  for (const upd of arr) {
    const o=upd.order||upd;
    const oid=String(o.oid);
    const status=(upd.status||'').toLowerCase();
    if (!S.limitOrders[oid]) {
      if (status==='open'||!status) {
        S.limitOrders[oid]={
          oid,coin:o.coin,side:o.side==='B'?'BUY':'SELL',
          limitPx:+(o.limitPx||0),triggerPx:+(o.triggerPx||0)||null,sz:+(o.sz||0),
          notional:+(o.sz||0)*+(o.limitPx||0),
          placedAt:o.timestamp?fmtTs(o.timestamp):null,
          status:'open',marketType:'PERP',
          orderType:o.orderType||'Limit',tpsl:o.tpsl
        };
        if (_initDone) insertOrderRow(oid);
      }
    } else {
      if (o.sz!==undefined) {
        S.limitOrders[oid].sz=+(o.sz);
        const tr=document.querySelector(`#orders-tbody tr[data-oid="${oid}"]`);
        if (tr) tr.querySelector('.ord-sz').textContent=fmt(+(o.sz),4);
      }
      if (status==='filled' && !_removing.has(oid)) {
        const ord=S.limitOrders[oid];
        feedFilled({ts:upd.statusTimestamp,coin:ord.coin,side:ord.side,px:ord.limitPx,sz:ord.sz});
        scheduleRemove(oid,'filled',2000);
      } else if (status==='canceled' && !_removing.has(oid)) {
        scheduleRemove(oid,'canceled',1000);
      }
    }
  }
  updateOrderCount();
}

// ─── userFills ────────────────────────────────────────────────────────────────
function onUserFills(data, wallet, isActive) {
  if (!data) return;
  let fills; let isSnapshot=false;
  if (Array.isArray(data)) fills=data;
  else if (data.fills){isSnapshot=!!data.isSnapshot;fills=data.fills;}
  else return;
  for (const f of fills) {
    const cpnl=+(f.closedPnl||0);
    if (Math.abs(cpnl)>0.001) {
      if (isActive) {
        const fee=+(f.fee||0);
        updateTrackingOnFill(cpnl, fee);
        // Debounced reload so rapid fills don't spam the API
        clearTimeout(_histReloadTimer);
        _histReloadTimer=setTimeout(()=>{ if(S.address) loadDbHistory(S.address); }, 600);
      }
      feedClosed({ts:f.time,coin:f.coin,closedPnl:cpnl,sz:f.sz,px:f.px,dir:f.dir,
                  wallet: isActive ? null : wallet});
    }
    // Route every non-snapshot fill to the simulation engine
    if (!isSnapshot) _simProcessFill(wallet||S.address, f);
  }
}

// ─── Order remove scheduling ──────────────────────────────────────────────────
function scheduleRemove(oid, newStatus, delayMs) {
  _removing.add(oid);
  if (S.limitOrders[oid]) S.limitOrders[oid].status=newStatus;
  const tr=document.querySelector(`#orders-tbody tr[data-oid="${oid}"]`);
  if (tr) {
    // Update status badge immediately
    const osEl=tr.querySelector('.ord-status');
    if (osEl) {
      const cls=newStatus==='filled'?'b-filled':'b-canceled';
      osEl.innerHTML=`<span class="badge ${cls}">${newStatus.toUpperCase()}</span>`;
    }
    // Animate out
    setTimeout(()=>{
      tr.classList.add('removing');
      setTimeout(()=>{
        tr.remove();
        delete S.limitOrders[oid];
        _removing.delete(oid);
        updateOrderCount();
        // If no rows left, show empty
        if (!document.querySelector('#orders-tbody tr[data-oid]') &&
            !document.querySelector('#orders-tbody tr.pos-hdr-row')) {
          $('orders-tbody').innerHTML='<tr class="empty-row"><td colspan="7">No limit orders</td></tr>';
        }
      }, 400);
    }, delayMs);
  } else {
    setTimeout(()=>{ delete S.limitOrders[oid]; _removing.delete(oid); updateOrderCount(); }, delayMs);
  }
}

// ─── Price updates ────────────────────────────────────────────────────────────
function onPrices(mids) {
  if (!mids) return;
  Object.assign(S.prices, mids);

  // Update order rows (mark + % dist) — only open orders
  document.querySelectorAll('#orders-tbody tr[data-oid]').forEach(tr=>{
    const ord=S.limitOrders[tr.dataset.oid];
    if (!ord||ord.status!=='open') return;
    const mark=+S.prices[ord.coin]; if (!mark) return;
    const prev=ord._prevMark; ord._prevMark=mark;
    const isTrigger=ord.tpsl==='tp'||ord.tpsl==='sl';
    const displayPx=isTrigger?(ord.triggerPx||ord.limitPx):ord.limitPx;
    const dist=displayPx?(displayPx-mark)/mark*100:null;
    const mkC=tr.querySelector('.ord-mark');
    const dfC=tr.querySelector('.ord-dist');
    if (mkC){
      mkC.textContent=fmtPx(mark);
      if (prev!=null){mkC.classList.remove('fgr','frd');void mkC.offsetWidth;mkC.classList.add(mark>prev?'fgr':'frd');}
    }
    if (dfC&&dist!=null){dfC.textContent=(dist>=0?'+':'')+fmt(dist,2)+'%';dfC.className='ord-dist mono '+(dist>=0?'g':'r');}
  });

  // Update position header rows inside orders table
  document.querySelectorAll('#orders-tbody tr.pos-hdr-row').forEach(tr=>{
    const coin=tr.dataset.coin, pos=S.positions[coin]; if (!pos) return;
    const m=+S.prices[coin]; if (!m) return;
    const pnl=pos.szi*(m-pos.entryPx);
    const mkEl=tr.querySelector('.ph-mark'); if(mkEl) mkEl.textContent=fmtPx(m);
    const pnlEl=tr.querySelector('.ph-pnl');
    if(pnlEl){pnlEl.textContent=fmtPnl(pnl);pnlEl.className='ph-pnl mono '+(pnl>=0?'g':'r');}
  });

  // Update dedicated positions table
  document.querySelectorAll('#pos-tbody tr[data-coin]').forEach(tr=>{
    const pos=S.positions[tr.dataset.coin]; if (!pos) return;
    const m=+S.prices[pos.coin]; if (!m) return;
    const pnl=pos.szi*(m-pos.entryPx);
    const mkC=tr.querySelector('.pmk'); if(mkC) mkC.textContent=fmtPx(m);
    const pnlC=tr.querySelector('.ppnl');
    if(pnlC){pnlC.textContent=fmtPnl(pnl);pnlC.className='ppnl mono '+pc(pnl);}
    if(pos.marginUsed){
      const roeC=tr.querySelector('.proe');
      const roe=pnl/pos.marginUsed*100;
      if(roeC){roeC.textContent=(roe>=0?'+':'')+fmt(roe,2)+'%';roeC.className='proe mono '+pc(roe);}
    }
  });
  // Refresh tracking bar unrealized PnL (recalculated from live prices)
  renderTrackingBar();
  if (_simRunning && _currentPage === 'trading' && _currentExch === 'sim') renderCopySimUI();
}

// ─── Render: Account ─────────────────────────────────────────────────────────
function renderAccount(stats) {
  const body=$('sec-acct-body');
  if (!stats||!Object.keys(stats).length){body.innerHTML='<div style="padding:12px;color:var(--muted)">No data</div>';return;}
  const fields=[
    ['account_value','Account Value',v=>`$${fmt(v)}`],
    ['total_pnl','Total PnL',v=>`<span class="${pc(v)}">${fmtPnl(v)}</span>`],
    ['win_rate_pct','Win Rate',v=>fmt(v,1)+'%'],
    ['trade_count','Trades',v=>v],
    ['total_volume','Volume',v=>`$${fmt(v,0)}`],
    ['total_fees','Fees',v=>`<span class="r">$${fmt(v,2)}</span>`],
    ['avg_trade_pnl','Avg PnL',v=>`<span class="${pc(v)}">${fmtPnl(v)}</span>`],
    ['sharpe','Sharpe',v=>fmt(v,2)],
    ['total_funding','Funding',v=>`<span class="${pc(v)}">${fmtPnl(v)}</span>`],
  ];
  let html='<div class="stats-grid">';
  for (const [k,lbl,fn] of fields) {
    if (stats[k]==null) continue;
    html+=`<div class="stat"><div class="stat-lbl">${lbl}</div><div class="stat-val" data-stat="${k}">${fn(stats[k])}</div></div>`;
  }
  body.innerHTML=html+'</div>';
}

// ─── Render: Orders (full, on init only) ─────────────────────────────────────
function renderOrders() {
  const tbody=$('orders-tbody');
  tbody.innerHTML='';
  const orders=Object.values(S.limitOrders);
  if (!orders.length && !Object.keys(S.positions).length) {
    tbody.innerHTML='<tr class="empty-row"><td colspan="7">No orders</td></tr>';
    updateOrderCount(); return;
  }
  const byCoins={};
  for (const ord of orders) {
    if (!byCoins[ord.coin]) byCoins[ord.coin]=[];
    byCoins[ord.coin].push(ord);
  }
  const allCoins=new Set([...Object.keys(byCoins),...Object.keys(S.positions)]);
  for (const coin of [...allCoins].sort()) {
    if (S.positions[coin]) tbody.appendChild(buildPosHeaderRow(coin));
    for (const ord of (byCoins[coin]||[])) tbody.appendChild(buildOrderRow(ord));
  }
  rebuildCoinFilter();
  updateOrderCount();
  refreshRiskBadges();
  applyFilter();
}

// ─── Position header row ──────────────────────────────────────────────────────
function buildPosHeaderRow(coin) {
  const tr=document.createElement('tr');
  tr.className='pos-hdr-row';
  tr.dataset.coin=coin; tr.dataset.markettype='PERP';
  updatePosHeaderRowEl(tr, S.positions[coin]);
  return tr;
}

function updatePosHeaderRow(coin) {
  const tr=document.querySelector(`#orders-tbody tr.pos-hdr-row[data-coin="${coin}"]`);
  const pos=S.positions[coin];
  if (!pos) { tr?.remove(); return; }
  if (!tr) {
    // Need to insert one
    const tbody=$('orders-tbody');
    tbody.querySelector('.empty-row')?.remove();
    const newTr=buildPosHeaderRow(coin);
    const firstOrderOfCoin=tbody.querySelector(`tr[data-oid][data-coin="${coin}"]`);
    firstOrderOfCoin ? tbody.insertBefore(newTr,firstOrderOfCoin) : tbody.insertBefore(newTr,tbody.firstChild);
    applyFilter();
  } else {
    updatePosHeaderRowEl(tr, pos);
  }
}

function updatePosHeaderRowEl(tr, pos) {
  if (!pos) return;
  const m=+(S.prices[pos.coin]||pos.markPx||pos.entryPx);
  const dir=pos.szi>0?'LONG':'SHORT';
  const pnl=pos.unrealizedPnl!=null?pos.unrealizedPnl:pos.szi*(m-pos.entryPx);
  const roe=pos.roe!=null?pos.roe:(pos.marginUsed?pnl/pos.marginUsed*100:null);
  const riskBadge=(roe!=null&&roe<-30)?' <span class="badge b-risk">RISK</span>':'';
  tr.innerHTML=`<td colspan="7">
    <strong>${pos.coin}</strong>
    <span class="badge ${dir==='LONG'?'b-long':'b-short'}" style="margin:0 5px">${dir}</span>
    <span class="dim">entry</span> <span class="mono">${fmtPx(pos.entryPx)}</span>
    <span class="dim" style="margin:0 6px">→</span>
    <span class="dim">mark</span> <span class="ph-mark mono">${fmtPx(m)}</span>
    <span class="dim" style="margin:0 6px">·</span>
    <span class="dim">size</span> <span class="mono">${fmt(Math.abs(pos.szi),4)}</span>
    <span class="dim" style="margin:0 6px">·</span>
    <span class="dim">PnL</span> <span class="ph-pnl mono ${pc(pnl)}">${fmtPnl(pnl)}</span>
    ${roe!=null?` <span class="dim">ROE</span> <span class="mono ${pc(roe)}">${roe>=0?'+':''}${fmt(roe,2)}%</span>`:''}
    ${riskBadge}
    <span class="dim" style="margin-left:6px;font-size:10px">${pos.leverage}×</span>
  </td>`;
}

// ─── Order row ────────────────────────────────────────────────────────────────
function buildOrderRow(ord) {
  const oid=String(ord.oid);
  const isTrigger=ord.tpsl==='tp'||ord.tpsl==='sl';
  const displayPx=isTrigger?(ord.triggerPx||ord.limitPx):ord.limitPx;
  const mark=S.prices[ord.coin]?+S.prices[ord.coin]:null;
  const dist=(mark&&displayPx)?(displayPx-mark)/mark*100:null;
  ord._prevMark=mark;
  const sideBadge=ord.side==='BUY'?'<span class="badge b-buy">BUY</span>':'<span class="badge b-sell">SELL</span>';
  const typeBadge=ord.marketType==='SPOT'?'<span class="badge b-spot">SPOT</span>':'<span class="badge b-perp">PERP</span>';
  const tpslBadge=ord.tpsl==='tp'?' <span class="badge b-tp">TP</span>':ord.tpsl==='sl'?' <span class="badge b-sl">SL</span>':'';
  const distHtml=dist!=null?`<span class="ord-dist mono ${dist>=0?'g':'r'}">${dist>=0?'+':''}${fmt(dist,2)}%</span>`:'<span class="ord-dist mono dim">—</span>';
  const tr=document.createElement('tr');
  tr.dataset.oid=oid; tr.dataset.coin=ord.coin; tr.dataset.markettype=ord.marketType||'PERP';
  tr.innerHTML=`
    <td class="bold">${ord.coin}</td>
    <td>${typeBadge}${tpslBadge}</td>
    <td>${sideBadge}</td>
    <td class="mono ord-px">${fmtPx(displayPx)}</td>
    <td><span class="ord-dist mono ${dist!=null?(dist>=0?'g':'r'):'dim'}">${dist!=null?(dist>=0?'+':'')+fmt(dist,2)+'%':'—'}</span> <span class="ord-mark mono dim" style="font-size:10px">${mark?fmtPx(mark):''}</span></td>
    <td class="ord-sz mono">${fmt(ord.sz,4)}</td>
    <td class="ord-status"><span class="badge b-open">OPEN</span> <span class="ord-risk"></span></td>
  `;
  return tr;
}

function insertOrderRow(oid) {
  const tbody=$('orders-tbody');
  tbody.querySelector('.empty-row')?.remove();
  const ord=S.limitOrders[oid]; if (!ord) return;
  const tr=buildOrderRow(ord);
  const posHdr=tbody.querySelector(`tr.pos-hdr-row[data-coin="${ord.coin}"]`);
  const coinRows=[...tbody.querySelectorAll(`tr[data-oid][data-coin="${ord.coin}"]`)];
  const last=coinRows[coinRows.length-1];
  if (last) last.after(tr);
  else if (posHdr) posHdr.after(tr);
  else tbody.insertBefore(tr, tbody.firstChild);
  addCoinToFilter(ord.coin);
  updateOrderCount();
  applyFilter();
}

function updateOrderCount() {
  const all=Object.values(S.limitOrders);
  const open=all.filter(o=>o.status==='open').length;
  $('cnt-orders').textContent=`${open}/${all.length}`;
}

function refreshRiskBadges() {
  document.querySelectorAll('#orders-tbody tr[data-oid]').forEach(tr=>{
    const ord=S.limitOrders[tr.dataset.oid]; if (!ord) return;
    const el=tr.querySelector('.ord-risk'); if (!el) return;
    const pos=S.positions[ord.coin];
    el.innerHTML=(pos&&pos.roe!=null&&pos.roe<-30)?'<span class="badge b-risk">RISK</span>':'';
  });
}

// ─── Coin filter ──────────────────────────────────────────────────────────────
function rebuildCoinFilter() {
  const sel=$('coin-filter');
  const prev=sel.value;
  const coins=new Set([
    ...Object.keys(S.positions),
    ...Object.values(S.limitOrders).map(o=>o.coin)
  ]);
  _filterCoins=coins;
  sel.innerHTML='<option value="">All coins</option>';
  [...coins].sort().forEach(c=>{
    const opt=document.createElement('option');
    opt.value=c; opt.textContent=c;
    if (c===prev) opt.selected=true;
    sel.appendChild(opt);
  });
}

function addCoinToFilter(coin) {
  if (_filterCoins.has(coin)) return;
  _filterCoins.add(coin);
  const sel=$('coin-filter');
  const opt=document.createElement('option');
  opt.value=coin; opt.textContent=coin;
  // Insert alphabetically
  let inserted=false;
  for (const o of sel.options) {
    if (o.value && o.value>coin){sel.insertBefore(opt,o);inserted=true;break;}
  }
  if (!inserted) sel.appendChild(opt);
}

function switchOrdersTab(tab) {
  S.ordersTab=tab;
  document.querySelectorAll('#orders-tabs .tab').forEach(b=>{
    b.classList.toggle('active', b.dataset.tab===tab);
  });
  applyFilter();
}

function applyFilter() {
  const coinVal=$('coin-filter').value;
  const tab=S.ordersTab;
  document.querySelectorAll('#orders-tbody tr[data-oid], #orders-tbody tr.pos-hdr-row').forEach(tr=>{
    const mtype=tr.dataset.markettype||'PERP';
    const coinMatch=!coinVal||tr.dataset.coin===coinVal;
    const tabMatch=mtype===tab;
    tr.style.display=(coinMatch&&tabMatch)?'':'none';
  });
}

// ─── History filter ───────────────────────────────────────────────────────────
let _histCoins=new Set();

function addHistCoin(coin) {
  if (_histCoins.has(coin)) return;
  _histCoins.add(coin);
  const sel=$('hist-filter');
  const prev=sel.value;
  const opt=document.createElement('option');
  opt.value=coin; opt.textContent=coin;
  let inserted=false;
  for (const o of sel.options) {
    if (o.value && o.value>coin){sel.insertBefore(opt,o);inserted=true;break;}
  }
  if (!inserted) sel.appendChild(opt);
  if (prev) sel.value=prev;
}

function rebuildHistFilter(trades) {
  _histCoins=new Set();
  const sel=$('hist-filter');
  sel.innerHTML='<option value="">All coins</option>';
  const coins=new Set((trades||[]).map(t=>t.coin));
  for (const c of [...coins].sort()) {
    _histCoins.add(c);
    const opt=document.createElement('option');
    opt.value=c; opt.textContent=c;
    sel.appendChild(opt);
  }
}

function applyHistFilter() { onHistFilterChange(); }

// ─── Render: Positions ────────────────────────────────────────────────────────
function renderPositions() {
  const tbody=$('pos-tbody');
  tbody.innerHTML='';
  const positions=Object.values(S.positions);
  $('cnt-pos').textContent=positions.length;
  if (!positions.length){tbody.innerHTML='<tr class="empty-row"><td colspan="8">No open positions</td></tr>';return;}
  for (const pos of positions) appendPosRow(pos);
}

function appendPosRow(pos) {
  const tbody=$('pos-tbody');
  tbody.querySelector('.empty-row')?.remove();
  const m=+(S.prices[pos.coin]||pos.markPx||pos.entryPx);
  const dir=pos.szi>0?'LONG':'SHORT';
  const sz=Math.abs(pos.szi);
  const pnl=pos.unrealizedPnl!=null?pos.unrealizedPnl:pos.szi*(m-pos.entryPx);
  const roe=pos.roe!=null?pos.roe:(pos.marginUsed?pnl/pos.marginUsed*100:null);
  const tr=document.createElement('tr');
  tr.dataset.coin=pos.coin;
  tr.innerHTML=`
    <td class="bold">${pos.coin}</td>
    <td><span class="badge ${dir==='LONG'?'b-long':'b-short'}">${dir}</span></td>
    <td class="mono">${fmtPx(pos.entryPx)}</td>
    <td class="pmk mono">${fmtPx(m)}</td>
    <td class="mono">${fmt(sz,4)}</td>
    <td class="ppnl mono ${pc(pnl)}">${fmtPnl(pnl)}</td>
    <td class="proe mono ${pc(roe)}">${roe!=null?(roe>=0?'+':'')+fmt(roe,2)+'%':'—'}</td>
    <td class="mono dim">${pos.leverage??'—'}×</td>
  `;
  tbody.appendChild(tr);
  $('cnt-pos').textContent=Object.keys(S.positions).length;
}

function patchPosRow(coin, pos) {
  const tr=document.querySelector(`#pos-tbody tr[data-coin="${coin}"]`); if (!tr) return;
  const m=+(S.prices[coin]||pos.markPx||pos.entryPx);
  const pnl=pos.unrealizedPnl!=null?pos.unrealizedPnl:pos.szi*(m-pos.entryPx);
  const roe=pos.roe!=null?pos.roe:(pos.marginUsed?pnl/pos.marginUsed*100:null);
  tr.querySelector('.pmk').textContent=fmtPx(m);
  const pnlC=tr.querySelector('.ppnl'); pnlC.textContent=fmtPnl(pnl); pnlC.className='ppnl mono '+pc(pnl);
  const roeC=tr.querySelector('.proe'); roeC.textContent=roe!=null?(roe>=0?'+':'')+fmt(roe,2)+'%':'—'; roeC.className='proe mono '+pc(roe);
}

// ─── Render: History ─────────────────────────────────────────────────────────
function renderHistory(trades) {
  const tbody=$('hist-tbody'); tbody.innerHTML='';
  S.histCount=0; S.histTrades=trades||[];
  // Rebuild filter only on first page to avoid resetting
  if(_histPage===0) rebuildHistFilter(trades);
  if (!trades||!trades.length){
    tbody.innerHTML='<tr class="empty-row"><td colspan="12">No trade history</td></tr>';
    $('cnt-hist').textContent=_histTotal||'0'; updateHistSummary([]); return;
  }
  // Cumulative PnL computed in display order (newest first when sorted desc)
  let cum=0;
  for (const t of trades){
    const pnl=+(t.net_pnl!=null?t.net_pnl:(t.closed_pnl??t.closedPnl??0));
    cum+=pnl;
    tbody.appendChild(buildHistRow(t,cum));
    S.histCount++;
  }
  $('cnt-hist').textContent=_histTotal||trades.length;
  updateHistSummary(trades);
}

function tradeDur(openedAt, closedAt) {
  if (!openedAt || !closedAt) return null;
  const ms = new Date(closedAt.replace(' ','T')+'Z') - new Date(openedAt.replace(' ','T')+'Z');
  if (ms <= 0) return null;
  const s = Math.floor(ms / 1000);
  if (s < 60)   return s + 's';
  const m = Math.floor(s / 60);
  if (m < 60)   return m + 'm';
  const h = Math.floor(m / 60), rm = m % 60;
  if (h < 24)   return h + 'h ' + (rm ? rm + 'm' : '');
  const d = Math.floor(h / 24), rh = h % 24;
  return d + 'd ' + (rh ? rh + 'h' : '');
}

function fmtDurMs(ms) {
  if (!ms || ms <= 0) return '—';
  const s = Math.floor(ms / 1000);
  if (s < 60)  return s + 's';
  const m = Math.floor(s / 60);
  if (m < 60)  return m + 'm';
  const h = Math.floor(m / 60), rm = m % 60;
  if (h < 24)  return h + 'h ' + (rm ? rm + 'm' : '');
  const d = Math.floor(h / 24), rh = h % 24;
  return d + 'd ' + (rh ? rh + 'h' : '');
}

function buildHistRow(t, cumPnl) {
  const pnl=t.net_pnl!=null?t.net_pnl:(t.closed_pnl??t.closedPnl);
  const fee=t.fees??t.fee;
  const openedAt=t.opened_at||t.open_time||null;
  const closedAt=t.close_time||t.closed_at||t.time||null;
  const dur=tradeDur(openedAt, closedAt);
  const entryStr=openedAt?openedAt.slice(5,16):'—';
  const closedStr=closedAt?closedAt.slice(5,16):'—';
  const marginStr=t.margin_usd!=null?'$'+fmt(t.margin_usd,0):'—';
  const levStr=t.leverage!=null?t.leverage+'×':'—';
  const entryPxStr=t.entry_px!=null?fmtPx(t.entry_px):'—';
  const tr=document.createElement('tr');
  tr.dataset.coin=t.coin;
  const cumHtml=cumPnl!=null?`<td class="mono ${pc(cumPnl)}">${fmtPnl(cumPnl)}</td>`:'<td class="mono dim">—</td>';
  tr.innerHTML=`
    <td class="bold">${t.coin}</td>
    <td class="dim">${t.direction||t.dir||''}</td>
    <td class="mono">${fmtPx(t.exit_px||t.exitPx)}</td>
    <td class="mono dim" style="font-size:11px">${entryPxStr}</td>
    <td class="mono">${marginStr}</td>
    <td class="mono dim">${levStr}</td>
    <td class="mono ${pc(pnl)}">${fmtPnl(pnl)}</td>
    <td class="mono r">${fee!=null&&fee!==0?'-$'+fmt(Math.abs(fee),2):'—'}</td>
    ${cumHtml}
    <td class="mono dim" style="font-size:10px">${entryStr}</td>
    <td class="mono dim">${dur||'—'}</td>
    <td class="dim" style="font-size:10px">${closedStr}</td>
  `;
  return tr;
}

function prependHistRow(trade) {
  const tbody=$('hist-tbody');
  tbody.querySelector('.empty-row')?.remove();
  tbody.insertBefore(buildHistRow(trade,null),tbody.firstChild);
  S.histCount++; S.histTrades.unshift(trade);
  $('cnt-hist').textContent=S.histCount;
  addHistCoin(trade.coin);
  applyHistFilter();
}

function updateHistSummary(trades) {
  let rpnl=0, fees=0, npnl=0, durSum=0, durCount=0;
  for (const t of (trades||[])) {
    rpnl+=+(t.realized_pnl||t.closed_pnl||0);
    fees+=+(t.fee||t.fees||0);
    npnl+=+(t.net_pnl||0);
    const openedAt=t.opened_at||t.open_time;
    const closedAt=t.closed_at||t.close_time;
    if (openedAt && closedAt) {
      const ms=new Date(closedAt.replace(' ','T')+'Z')-new Date(openedAt.replace(' ','T')+'Z');
      if (ms > 0) { durSum+=ms; durCount++; }
    }
  }
  const n=(trades||[]).length;
  const hsCount=$('hs-count'); if(hsCount) hsCount.textContent=n;
  const hsRpnl=$('hs-rpnl');
  if(hsRpnl) hsRpnl.innerHTML=n?`<span class="${pc(rpnl)}">${fmtPnl(rpnl)}</span>`:'—';
  const hsFees=$('hs-fees');
  if(hsFees) hsFees.textContent=fees?'-$'+fmt(Math.abs(fees),2):'—';
  const hsNpnl=$('hs-npnl');
  if(hsNpnl) hsNpnl.innerHTML=n?`<span class="${pc(npnl)}">${fmtPnl(npnl)}</span>`:'—';
  const hsAvgDur=$('hs-avgdur');
  if(hsAvgDur) hsAvgDur.textContent=durCount?fmtDurMs(durSum/durCount):'—';
}

async function loadDbHistory(addr) {
  if (!addr) return;
  const params=new URLSearchParams({
    limit: _histPageSize, offset: _histPage * _histPageSize,
    sort: _histSortCol, sort_dir: _histSortDir
  });
  if (_histCoinFilter) params.set('coin', _histCoinFilter);
  try {
    const res=await(await fetch(`/api/wallets/${encodeURIComponent(addr)}/trades?${params}`)).json();
    _histTotal=res.total||0;
    renderHistory(res.trades||[]);
    renderHistPagination();
    const el=$('hist-updated');
    if(el) el.textContent=`updated ${now8()}`;
    if(_histTotal>0) openSecOnce('sec-hist');
  } catch(e) {}
}

function renderHistPagination() {
  const el=$('hist-pagination'); if(!el) return;
  const pages=Math.ceil(_histTotal/_histPageSize)||1;
  const cur=_histPage+1;
  el.innerHTML=`
    <button class="btn btn-sm" onclick="histPrevPage()" ${_histPage===0?'disabled':''} style="padding:2px 8px">←</button>
    <span class="dim">${cur} / ${pages} &nbsp;·&nbsp; ${_histTotal} trades</span>
    <button class="btn btn-sm" onclick="histNextPage()" ${_histPage>=pages-1?'disabled':''} style="padding:2px 8px">→</button>
    <select onchange="histPageSizeChange(this.value)" style="background:var(--bg3);border:1px solid var(--border);border-radius:4px;color:var(--muted);font-size:10px;padding:1px 4px;outline:none;margin-left:6px">
      ${[25,50,100,200].map(n=>`<option value="${n}" ${n===_histPageSize?'selected':''}>${n}/page</option>`).join('')}
    </select>
  `;
}

function histPrevPage() { if(_histPage>0){_histPage--;loadDbHistory(S.address);} }
function histNextPage() { const p=Math.ceil(_histTotal/_histPageSize)||1; if(_histPage<p-1){_histPage++;loadDbHistory(S.address);} }
function histPageSizeChange(v) { _histPageSize=+v; _histPage=0; loadDbHistory(S.address); }

function onHistFilterChange() {
  _histCoinFilter=$('hist-filter').value;
  _histPage=0; loadDbHistory(S.address);
}

function onHistSortChange() {
  const [col,dir]=$('hist-sort-sel').value.split('|');
  _histSortCol=col; _histSortDir=dir; _histPage=0;
  loadDbHistory(S.address);
}

function exportHistCsv() {
  if(!S.address) return;
  window.open(`/api/wallets/${encodeURIComponent(S.address)}/trades.csv`, '_blank');
}

// ─── Render: Breakdown ────────────────────────────────────────────────────────
function switchBreakdownTab(mode) {
  _breakdownMode = mode;
  $('coins-tab-since').classList.toggle('active', mode==='since');
  $('coins-tab-all').classList.toggle('active',   mode==='alltime');
  loadBreakdown();
}

async function loadBreakdown() {
  if (!S.address) return;
  if (_breakdownMode==='since') {
    try {
      const rows=await(await fetch(`/api/wallets/${encodeURIComponent(S.address)}/coin-breakdown`)).json();
      // Update thead for since-tracking columns
      $('coins-thead').innerHTML='<tr><th>Coin</th><th>Trades</th><th>Realized</th><th>Fees</th><th>Net PnL</th></tr>';
      const tbody=$('coins-tbody'); tbody.innerHTML='';
      if (!rows.length){tbody.innerHTML='<tr class="empty-row"><td colspan="5">No data since tracking</td></tr>';return;}
      for (const r of rows.slice(0,60)){
        const tr=document.createElement('tr');
        tr.innerHTML=`<td class="bold">${r.coin}</td><td class="mono dim">${r.trades}</td><td class="mono ${pc(r.realized_pnl)}">${fmtPnl(r.realized_pnl)}</td><td class="mono r">${r.total_fee?'-$'+fmt(Math.abs(r.total_fee),2):'—'}</td><td class="mono ${pc(r.net_pnl)}">${fmtPnl(r.net_pnl)}</td>`;
        tbody.appendChild(tr);
      }
    } catch(e) {}
  } else {
    // All time from analyze cache
    $('coins-thead').innerHTML='<tr><th>Coin</th><th>Fills</th><th>Volume</th><th>PnL</th><th>Fees</th><th>Net</th></tr>';
    const tbody=$('coins-tbody'); tbody.innerHTML='';
    const cb=_allTimeBreakdown||{};
    const entries=Object.entries(cb);
    if (!entries.length){tbody.innerHTML='<tr class="empty-row"><td colspan="6">No data</td></tr>';return;}
    for (const [coin,d] of entries.slice(0,60)){
      const net=(d.closed_pnl||0)+(d.fees||0);
      const tr=document.createElement('tr');
      tr.innerHTML=`<td class="bold">${coin}</td><td class="mono dim">${d.fills||0}</td><td class="mono">$${fmt(d.volume||0,0)}</td><td class="mono ${pc(d.closed_pnl)}">${fmtPnl(d.closed_pnl)}</td><td class="mono r">${d.fees?'-$'+fmt(Math.abs(d.fees),2):'—'}</td><td class="mono ${pc(net)}">${fmtPnl(net)}</td>`;
      tbody.appendChild(tr);
    }
  }
}

function renderBreakdown(cb) {
  _allTimeBreakdown=cb; loadBreakdown();
}

// ─── Subscriptions ────────────────────────────────────────────────────────────
function renderSubs(subs) {
  const list=$('subs-list'); $('cnt-subs').textContent=subs.length;
  list.innerHTML='';
  if (!subs.length){list.innerHTML='<div style="padding:12px;color:var(--muted);font-size:11px">No active subscriptions</div>';return;}
  for (const addr of subs){
    const div=document.createElement('div'); div.className='sub-row';
    div.innerHTML=`<span class="dot dot-g dot-pulse"></span><span class="sub-addr" title="${addr}">${shortAddr(addr)}</span><span class="dim mono" style="font-size:10px">${addr.slice(6,14)}…</span><button class="btn btn-sm" style="background:rgba(248,81,73,.12);color:var(--red);border:1px solid rgba(248,81,73,.3)" onclick="unsubAddr('${addr}')">×</button>`;
    list.appendChild(div);
  }
}

// ─── Feed ─────────────────────────────────────────────────────────────────────
function feedFilled(d) {
  const ts=d.ts?new Date(+d.ts).toISOString().slice(11,19):now8();
  feedMsg(`<span class="feed-ts">${ts}</span><span class="feed-coin">${d.coin}</span> <span class="${d.side==='BUY'?'g':'r'}">${d.side} FILLED</span> <span class="dim">@ ${fmtPx(d.px)} × ${fmt(d.sz,4)}</span>`);
}
function feedClosed(d) {
  const ts=d.ts?new Date(+d.ts).toISOString().slice(11,19):now8();
  const pnl=+d.closedPnl;
  const wTag=d.wallet?`<span class="dim" style="font-size:10px">[${shortAddr(d.wallet)}]</span> `:'';
  feedMsg(`<span class="feed-ts">${ts}</span> ${wTag}<span class="feed-coin">${d.coin}</span> <span class="dim">${d.dir||'closed'}</span> <span class="${pnl>=0?'fpnlg':'fpnlr'}">PnL: ${fmtPnl(pnl)}</span> <span class="dim">@ ${fmtPx(d.px)}</span>`);
}
function feedMsg(html) {
  const feed=$('feed-body');
  feed.querySelector('.dim:not([data-real])')?.remove();
  const div=document.createElement('div'); div.className='feed-item'; div.dataset.real='1'; div.innerHTML=html;
  feed.insertBefore(div,feed.firstChild);
  while(feed.children.length>MAX_FEED) feed.removeChild(feed.lastChild);
}

// ─── Wallets ──────────────────────────────────────────────────────────────────
function toggleAddWallet() {
  const form = $('wallet-add-form');
  const visible = form.style.display === 'flex';
  form.style.display = visible ? 'none' : 'flex';
  if (!visible) setTimeout(() => $('wallet-add-input').focus(), 50);
}

async function loadWallets() {
  try {
    const r = await fetch('/api/wallets');
    renderWalletList(await r.json());
  } catch(e) {}
}

async function addWallet() {
  const addr = $('wallet-add-input').value.trim().toLowerCase();
  if (!addr.startsWith('0x') || addr.length < 10) {
    alert('Enter a valid 0x address'); return;
  }
  try {
    const r = await post('/api/wallets', {address: addr});
    if (r.error) throw new Error(r.error);
    $('wallet-add-form').style.display = 'none';
    $('wallet-add-input').value = '';
    loadDashboard();
    switchWallet(addr);
  } catch(err) { alert('Error: ' + err.message); }
}

async function removeWallet(addr) {
  if (!confirm(`Remove ${shortAddr(addr)} from tracking?\nTrade history will be deleted.`)) return;
  // Unsubscribe first
  await post('/api/unsubscribe', {address: addr});
  await fetch(`/api/wallets/${addr}`, {method: 'DELETE'});
  loadDashboard();
  loadSubs();
  if (S.address === addr) {
    S.address = '';
    setSt('analyze', 'x', 'Ready');
  }
}

async function switchWallet(addr) {
  $('addr-input').value = addr;
  S.address = addr; _initDone = false;
  clearTimeout(refreshTimer);
  document.querySelectorAll('.dash-card').forEach(c => {
    c.classList.toggle('active', c.dataset.addr === addr);
  });

  // Try cached result first — no API call, instant display
  setSt('analyze', 'y', 'Loading…');
  try {
    const res = await fetch(`/api/analyze/${encodeURIComponent(addr)}/cached`);
    if (res.ok) {
      const cached = await res.json();
      if (!cached.error) {
        _allTimeBreakdown = cached.coin_breakdown || null;
        applyAnalyze(cached, true);
        _histPage = 0; loadDbHistory(addr);
        loadTrackingStats(addr);
        loadActivity(_activityDays);
        loadOrderStats();
        const ageStr = cached.cache_source === 'db' ? 'DB'
          : cached.cache_age_s < 60 ? `${cached.cache_age_s}s`
          : `${Math.floor(cached.cache_age_s / 60)}m`;
        setSt('analyze', 'y', `${cached.fills_count} fills · cached ${ageStr} · refreshing…`);
        _bgRefresh(addr);
        return;
      }
    }
  } catch(e) {}

  // No cache → full blocking analyze
  await doAnalyze();
}

async function _bgRefresh(addr) {
  try {
    const r = await post('/api/analyze', {address: addr});
    if (!r.error && addr === S.address) {
      _allTimeBreakdown = r.coin_breakdown || _allTimeBreakdown;
      applyAnalyze(r, false);
      loadTrackingStats(addr);
      loadOrderStats();
      loadDashboard();
      setSt('analyze', 'g', `${r.fills_count} fills · updated ${now8()}`);
      scheduleSlowRefresh();
    }
  } catch(e) { setSt('analyze', 'r', 'Background refresh failed'); }
}

function renderWalletList(_wallets) {
  loadDashboard();
}

function editWalletLabel(addr, currentLabel) {
  const card=document.querySelector(`.dash-card[data-addr="${addr}"]`);
  if (!card) return;
  card.onclick=null;
  const uid=addr.slice(2,10);
  card.innerHTML=`
    <input id="lbl-${uid}" value="${(currentLabel||'').replace(/"/g,'&quot;')}" placeholder="Label…"
      style="width:100%;background:var(--bg);border:1px solid var(--blue);border-radius:4px;padding:3px 7px;color:var(--text);font-size:11px;font-family:inherit;outline:none;margin-bottom:4px"
      onkeydown="if(event.key==='Enter')saveWalletLabel('${addr}');if(event.key==='Escape')loadDashboard()">
    <div style="display:flex;gap:4px;justify-content:flex-end">
      <button class="btn btn-primary btn-sm" onclick="saveWalletLabel('${addr}')">✓</button>
      <button class="btn btn-sm" style="background:rgba(139,148,158,.12);color:var(--muted)" onclick="loadDashboard()">✕</button>
    </div>
  `;
  setTimeout(()=>{const inp=$('lbl-'+uid);if(inp){inp.focus();inp.select();}},30);
}

async function saveWalletLabel(addr) {
  const uid=addr.slice(2,10);
  const inp=$('lbl-'+uid);
  const label=inp?inp.value.trim():'';
  try {
    await fetch(`/api/wallets/${addr}`,{
      method:'PATCH',
      headers:{'Content-Type':'application/json'},
      body:JSON.stringify({label})
    });
  } catch(e) {}
  loadDashboard();
}

// Update active wallet indicator after doAnalyze
const _origApplyAnalyze = applyAnalyze;
// Patch switchWallet to refresh wallet list status after WS connect/disconnect
function _refreshWalletDots() {
  fetch('/api/wallets').then(r=>r.json()).then(wallets=>{
    wallets.forEach(w=>{
      const card=document.querySelector(`.dash-card[data-addr="${w.address}"]`);
      if (!card) return;
      const dot=card.querySelector('.dot');
      if (dot) { dot.className=`dot ${w.subscribed?'dot-g dot-pulse':'dot-x'}`; }
      card.classList.toggle('active', w.address===S.address);
    });
  }).catch(()=>{});
}

// ─── Since-tracking PnL widget ───────────────────────────────────────────────
async function loadTrackingStats(addr) {
  try {
    const r=await(await fetch(`/api/wallets/${encodeURIComponent(addr)}/stats`)).json();
    S.trackingPnl={
      realized:  +(r.realized_pnl||0),
      net:       +(r.net_pnl||0),
      fees:      +(r.total_fee||0),
      trades:    +(r.trade_count||0),
      unrealized:+(r.unrealized_pnl||0),
    };
    renderTrackingBar();
    renderStreak(r.streak||{});
    const hint=$('acct-hint');
    if(hint) hint.style.display='none';
  } catch(e) {}
}

function renderTrackingBar() {
  const bar=$('track-bar'); if (!bar) return;
  bar.style.display='flex';
  // Recalculate unrealized live from positions + prices
  const unreal=Object.values(S.positions).reduce((s,p)=>{
    const m=+(S.prices[p.coin]||p.markPx||p.entryPx);
    return s+(p.unrealizedPnl!=null?p.unrealizedPnl:p.szi*(m-p.entryPx));
  }, S.trackingPnl.unrealized||0);
  const total=(S.trackingPnl.net||0)+unreal;
  const rEl=$('tb-realized'); if(rEl) rEl.innerHTML=`<span class="${pc(S.trackingPnl.realized)}">${fmtPnl(S.trackingPnl.realized)}</span>`;
  const nEl=$('tb-net');      if(nEl) nEl.innerHTML=`<span class="${pc(S.trackingPnl.net)}">${fmtPnl(S.trackingPnl.net)}</span>`;
  const uEl=$('tb-unreal');   if(uEl) uEl.innerHTML=`<span class="${pc(unreal)}">${fmtPnl(unreal)}</span>`;
  const ttEl=$('tb-total');   if(ttEl){ttEl.innerHTML=`<span class="${pc(total)}">${fmtPnl(total)}</span>`;}
  const tEl=$('tb-trades');   if(tEl) tEl.textContent=S.trackingPnl.trades;
  const fEl=$('tb-fees');     if(fEl) fEl.textContent=S.trackingPnl.fees?'-$'+fmt(Math.abs(S.trackingPnl.fees),2):'—';
}

function renderStreak(streak) {
  const bar=$('streak-bar'); if(!bar) return;
  const cur=streak.current||0;
  if(!cur){bar.style.display='none';return;}
  bar.style.display='flex';
  const isWin=cur>0;
  const curStr=`<span class="mono ${isWin?'g':'r'}">${isWin?'+'+cur:cur} ${isWin?'wins':'losses'}</span>`;
  const cEl=$('sb-current');   if(cEl) cEl.innerHTML=curStr;
  const wEl=$('sb-maxwin');    if(wEl) wEl.textContent=streak.max_win||0;
  const lEl=$('sb-maxloss');   if(lEl) lEl.textContent=streak.max_loss||0;
}

function updateTrackingOnFill(cpnl, fee) {
  S.trackingPnl.realized+=cpnl;
  S.trackingPnl.net+=cpnl+fee;
  S.trackingPnl.fees+=fee;
  S.trackingPnl.trades++;
  renderTrackingBar();
}

// ─── Dashboard ────────────────────────────────────────────────────────────────
async function loadDashboard() {
  try {
    const wallets=await(await fetch('/api/dashboard')).json();
    renderDashboard(wallets);
  } catch(e) {}
}

function renderDashboard(wallets) {
  const grid=$('dash-grid'), empty=$('dash-empty');
  $('cnt-dash').textContent=wallets.length;
  if (!wallets.length) { grid.style.display='none'; empty.style.display=''; return; }
  empty.style.display='none'; grid.style.display='';
  const incoming=new Map(wallets.map((w,i)=>[w.address,{w,i}]));
  // Remove cards for wallets no longer tracked
  grid.querySelectorAll('.dash-card').forEach(card=>{
    if (!incoming.has(card.dataset.addr)) card.remove();
  });
  // Update or create each card
  for (const [addr, {w, i}] of incoming) {
    const st=w.since_tracking||{};
    const net=+(st.net_pnl||0);
    const rpnl=+(st.realized_pnl||0);
    const trades=st.trade_count||0;
    const label=w.label||shortAddr(w.address);
    const dotCls=w.subscribed?'dot-g dot-pulse':'dot-x';
    let card=grid.querySelector(`.dash-card[data-addr="${addr}"]`);
    if (!card) {
      card=document.createElement('div');
      card.dataset.addr=addr;
      card.onclick=()=>switchWallet(addr);
      grid.appendChild(card);
    }
    const unreal=+(st.unrealized_pnl||0);
    const total=net+unreal;
    card.className='dash-card'+(addr===S.address?' active':'');
    const safeLabel=label.replace(/'/g,'&#39;').replace(/"/g,'&quot;');
    card.innerHTML=`
      <div class="dash-card-top">
        <span class="dot ${dotCls}"></span>
        <span class="dash-card-name">${i+1}. ${label}</span>
        <div class="dash-card-btns">
          <button class="dash-card-btn" onclick="event.stopPropagation();editWalletLabel('${addr}','${safeLabel}')" title="Edit label">✎</button>
          <button class="dash-card-btn" onclick="event.stopPropagation();removeWallet('${addr}')" title="Remove" style="color:var(--red)">×</button>
        </div>
      </div>
      <div class="dash-card-row"><span class="dash-card-lbl">Net PnL</span><span class="dash-card-val ${net>=0?'g':'r'}">${fmtPnl(net)}</span></div>
      <div class="dash-card-row"><span class="dash-card-lbl">Realized</span><span class="dash-card-val ${rpnl>=0?'g':'r'}">${fmtPnl(rpnl)}</span></div>
      ${unreal!==0?`<div class="dash-card-row"><span class="dash-card-lbl">Unrealized</span><span class="dash-card-val ${unreal>=0?'g':'r'}">${fmtPnl(unreal)}</span></div>`:''}
      ${unreal!==0?`<div class="dash-card-row" style="border-top:1px solid var(--border2);margin-top:3px;padding-top:3px"><span class="dash-card-lbl">Total P&L</span><span class="dash-card-val ${total>=0?'g':'r'}">${fmtPnl(total)}</span></div>`:''}
      <div class="dash-card-row"><span class="dash-card-lbl">Trades</span><span class="dash-card-val dim">${trades}</span></div>
    `;
  }
  openSecOnce('sec-dash');
}

// ─── Activity Charts ──────────────────────────────────────────────────────────
let _chartHourly=null, _chartDaily=null, _activityDays=30;

const CHART_DEFAULTS = {
  color: '#8b949e',
  gridColor: 'rgba(48,54,61,.6)',
  font: { family: "ui-monospace,'Segoe UI Mono',monospace", size: 10 }
};

async function loadActivity(days) {
  _activityDays=days||_activityDays;
  if (!S.address) return;
  // Update range button active state
  document.querySelectorAll('.range-btn').forEach(b=>{
    b.classList.toggle('active', +b.dataset.days===_activityDays);
  });
  try {
    const data=await(await fetch(`/api/wallets/${encodeURIComponent(S.address)}/activity?days=${_activityDays}`)).json();
    renderHourlyChart(data.hourly||[]);
    renderDailyChart(data.daily||[]);
    openSecOnce('sec-activity');
  } catch(e) {}
}

function renderHourlyChart(hourly) {
  const labels=[...Array(24).keys()].map(h=>h.toString().padStart(2,'0')+'h');
  const counts=Array(24).fill(0);
  for (const h of hourly) counts[h.hour]=h.count;

  if (_chartHourly) { _chartHourly.destroy(); _chartHourly=null; }
  const ctx=document.getElementById('chart-hourly');
  if (!ctx) return;
  _chartHourly=new Chart(ctx, {
    type:'bar',
    data:{labels, datasets:[{
      label:'Trades',data:counts,
      backgroundColor:'rgba(88,166,255,.45)',borderColor:'rgba(88,166,255,.8)',borderWidth:1,borderRadius:3
    }]},
    options:{
      responsive:true, maintainAspectRatio:true,
      plugins:{legend:{display:false},tooltip:{callbacks:{title:l=>`${l[0].label} UTC`}}},
      scales:{
        x:{ticks:{color:CHART_DEFAULTS.color,font:CHART_DEFAULTS.font,maxRotation:0},grid:{color:CHART_DEFAULTS.gridColor}},
        y:{ticks:{color:CHART_DEFAULTS.color,font:CHART_DEFAULTS.font,precision:0},grid:{color:CHART_DEFAULTS.gridColor},beginAtZero:true}
      }
    }
  });
}

function renderDailyChart(daily) {
  if (_chartDaily) { _chartDaily.destroy(); _chartDaily=null; }
  const ctx=document.getElementById('chart-daily');
  if (!ctx||!daily.length) return;
  const labels=daily.map(d=>d.date.slice(5));   // MM-DD
  const counts=daily.map(d=>d.count);
  _chartDaily=new Chart(ctx, {
    type:'line',
    data:{labels, datasets:[{
      label:'Trades per day',data:counts,
      borderColor:'rgba(63,185,80,.8)',backgroundColor:'rgba(63,185,80,.12)',
      borderWidth:2,pointRadius:3,pointBackgroundColor:'rgba(63,185,80,.9)',
      fill:true,tension:.3
    }]},
    options:{
      responsive:true, maintainAspectRatio:true,
      plugins:{legend:{display:false}},
      scales:{
        x:{ticks:{color:CHART_DEFAULTS.color,font:CHART_DEFAULTS.font,maxTicksLimit:12,maxRotation:30},grid:{color:CHART_DEFAULTS.gridColor}},
        y:{ticks:{color:CHART_DEFAULTS.color,font:CHART_DEFAULTS.font,precision:0},grid:{color:CHART_DEFAULTS.gridColor},beginAtZero:true}
      }
    }
  });
}

// ─── Order Price Analysis ─────────────────────────────────────────────────────
async function loadOrderStats() {
  if (!S.address) return;
  try {
    const d=await(await fetch(`/api/wallets/${encodeURIComponent(S.address)}/order-stats`)).json();
    renderOrderStats(d);
    if ((d.total_orders||0)>0) openSecOnce('sec-orderstats');
  } catch(e) {}
}

function renderOrderStats(d) {
  $('cnt-ordmarks').textContent=d.total_orders||0;
  const total=d.total_orders||0;
  const byType=d.by_type||{};
  const perCoin=d.per_coin||[];
  const perpData=byType['PERP']||null;
  const spotData=byType['SPOT']||null;
  const hasPERP=perpData&&perpData.n>0;
  const hasSPOT=spotData&&spotData.n>0;
  $('ordstats-empty').style.display=(total===0)?'':'none';
  const perpSec=$('ordstats-perp');
  perpSec.style.display=hasPERP?'':'none';
  if (hasPERP) {
    $('os-perp-n').textContent=perpData.n;
    $('os-perp-avg').textContent=perpData.avg_abs_dist!=null?'±'+fmt(perpData.avg_abs_dist,3)+'%':'—';
    $('os-perp-min').textContent=perpData.min_dist!=null?fmt(perpData.min_dist,3)+'%':'—';
    $('os-perp-max').textContent=perpData.max_dist!=null?fmt(perpData.max_dist,3)+'%':'—';
    const tbody=$('ordstats-perp-tbody'); tbody.innerHTML='';
    for (const r of perCoin.filter(x=>x.market_type==='PERP')) {
      const signed=r.avg_dist!=null?(r.avg_dist>=0?'+':'')+fmt(r.avg_dist,3)+'%':'—';
      const tr=document.createElement('tr');
      tr.innerHTML=`<td class="bold">${r.coin}</td><td class="mono dim">${r.n}</td><td class="mono">±${fmt(r.avg_abs_dist,3)}%</td><td class="mono ${r.avg_dist>=0?'g':'r'}">${signed}</td>`;
      tbody.appendChild(tr);
    }
  }
  const spotSec=$('ordstats-spot');
  spotSec.style.display=hasSPOT?'':'none';
  if (hasSPOT) {
    $('os-spot-n').textContent=spotData.n;
    $('os-spot-avg').textContent=spotData.avg_abs_dist!=null?'±'+fmt(spotData.avg_abs_dist,3)+'%':'—';
    $('os-spot-min').textContent=spotData.min_dist!=null?fmt(spotData.min_dist,3)+'%':'—';
    $('os-spot-max').textContent=spotData.max_dist!=null?fmt(spotData.max_dist,3)+'%':'—';
    const tbody=$('ordstats-spot-tbody'); tbody.innerHTML='';
    for (const r of perCoin.filter(x=>x.market_type==='SPOT')) {
      const signed=r.avg_dist!=null?(r.avg_dist>=0?'+':'')+fmt(r.avg_dist,3)+'%':'—';
      const tr=document.createElement('tr');
      tr.innerHTML=`<td class="bold">${r.coin}</td><td class="mono dim">${r.n}</td><td class="mono">±${fmt(r.avg_abs_dist,3)}%</td><td class="mono ${r.avg_dist>=0?'g':'r'}">${signed}</td>`;
      tbody.appendChild(tr);
    }
  }
}

// ─── Page navigation ─────────────────────────────────────────────────────────
let _currentPage = 'analytics';

function switchPage(page) {
  _currentPage = page;
  $('page-analytics').style.display = page === 'analytics' ? '' : 'none';
  $('page-trading').style.display   = page === 'trading'   ? '' : 'none';
  document.querySelectorAll('.pnav-btn').forEach(b => {
    b.classList.toggle('active', b.dataset.page === page);
  });
  if (page === 'trading') loadTradingPage();
}

// ─── Exchange selector ────────────────────────────────────────────────────────
let _currentExch = 'extended';

function switchExch(exch) {
  _currentExch = exch;
  document.querySelectorAll('.exch-tab').forEach(b => {
    b.classList.toggle('active', b.dataset.exch === exch);
  });
  ['hl','extended','avantis','sim'].forEach(e => {
    $('exch-'+e).style.display = (e === exch) ? '' : 'none';
  });
  if (exch === 'extended') renderCopyWallets();
  if (exch === 'sim') initCopySimulation();
}

// ─── Trading page init ────────────────────────────────────────────────────────
let _tradingLoaded = false;

async function loadTradingPage() {
  if (_tradingLoaded) return;
  _tradingLoaded = true;
  if (_currentExch === 'extended') renderCopyWallets();
}

// ─── Rating computation ───────────────────────────────────────────────────────
function computeTraderRating(stats) {
  if (!stats) return 0;
  const tc     = +(stats.trade_count || 0);
  const net    = +(stats.net_pnl     || 0);
  const real   = +(stats.realized_pnl|| 0);
  const fees   = Math.abs(+(stats.total_fee || 0));
  const streak = stats.streak || {};
  const maxLoss= +(streak.max_loss   || 0);

  // Win rate proxy (35 pts): profitability signal  —  50 base ± 30
  const profSign = net > 0 ? 1 : (net < 0 ? -1 : 0);
  const wrProxy  = Math.min(100, Math.max(0, 50 + profSign * 30 + (real > 0 ? 5 : 0)));
  const wrScore  = (wrProxy / 100) * 35;

  // Profit factor proxy (35 pts): gross gains / (gross losses + fees)
  const grossGain = Math.max(0, real);
  const grossLoss = Math.max(0, -real) + fees;
  const pf       = grossLoss > 0 ? grossGain / grossLoss : (grossGain > 0 ? 4 : 1);
  const pfScore  = (Math.min(pf, 4) / 4) * 35;

  // Experience (20 pts): trade count up to 300
  const expScore = (Math.min(tc, 300) / 300) * 20;

  // Consistency (10 pts): inverse of loss-streak ratio
  const consRatio = maxLoss > 0
    ? Math.max(0, 1 - (maxLoss * 2) / Math.max(tc, 1))
    : (tc > 0 ? 1 : 0.5);
  const consScore = consRatio * 10;

  return Math.round(Math.min(wrScore + pfScore + expScore + consScore, 100));
}

function ratingTier(score) {
  if (score >= 80) return 'S';
  if (score >= 65) return 'A';
  if (score >= 50) return 'B';
  if (score >= 35) return 'C';
  return 'D';
}

// ─── Allocation sliders (linked, always sum to 100) ───────────────────────────
let _cpAllocations = {};   // addr → pct int
let _cpWalletData  = [];   // [{wallet, stats, rating, tier, label}]

function onAllocChange(addr, rawVal) {
  const val = Math.max(0, Math.min(100, Math.round(+rawVal)));
  _cpAllocations[addr] = val;
  // Distribute remainder proportionally among others
  const others = Object.keys(_cpAllocations).filter(a => a !== addr);
  if (!others.length) { _syncAllocUI(); return; }
  const remaining = Math.max(0, 100 - val);
  const prevSum   = others.reduce((s, a) => s + _cpAllocations[a], 0);
  if (prevSum > 0) {
    let distributed = 0;
    others.forEach((a, i) => {
      if (i === others.length - 1) {
        _cpAllocations[a] = Math.max(0, remaining - distributed);
      } else {
        const share = Math.round(_cpAllocations[a] / prevSum * remaining);
        _cpAllocations[a] = share;
        distributed += share;
      }
    });
  } else {
    const share = Math.floor(remaining / others.length);
    others.forEach((a, i) => {
      _cpAllocations[a] = i === others.length - 1
        ? Math.max(0, remaining - share * (others.length - 1))
        : share;
    });
  }
  _syncAllocUI();
}

function _syncAllocUI() {
  let total = 0;
  for (const [addr, pct] of Object.entries(_cpAllocations)) {
    total += pct;
    const slider = document.querySelector(`.cp-card[data-addr="${addr}"] [data-alloc]`);
    const label  = document.querySelector(`.cp-card[data-addr="${addr}"] [data-alloc-lbl]`);
    if (slider) slider.value = pct;
    if (label)  label.textContent = pct + '%';
  }
  const el = $('cp-alloc-total');
  if (el) {
    el.textContent = total + '%';
    el.style.color = total === 100 ? 'var(--green)' : total > 100 ? 'var(--red)' : 'var(--muted)';
  }
  // Update stats table allocation column
  document.querySelectorAll('#cp-stats-tbody tr[data-addr]').forEach(tr => {
    const allocEl = tr.querySelector('.cp-alloc-cell');
    if (allocEl) allocEl.textContent = (_cpAllocations[tr.dataset.addr] || 0) + '%';
  });
}

// ─── Margin type toggle ───────────────────────────────────────────────────────
function setMarginType(addr, type) {
  const card = document.querySelector(`.cp-card[data-addr="${addr}"]`);
  if (!card) return;
  card.querySelectorAll('.mtype-btn').forEach(b => {
    b.classList.toggle('active', b.dataset.mtype === type);
  });
}

// ─── Min rating filter ────────────────────────────────────────────────────────
function applyMinRatingFilter() {
  const min = +($('cp-min-rating')?.value || 0);
  document.querySelectorAll('#cp-wallets-list .cp-card').forEach(card => {
    const rating = +(card.dataset.rating || 0);
    card.style.display = rating >= min ? '' : 'none';
  });
}

// ─── Render copy wallet cards ─────────────────────────────────────────────────
async function renderCopyWallets() {
  const listEl = $('cp-wallets-list');
  if (!listEl) return;
  listEl.innerHTML = '<div class="dim" style="padding:10px;font-size:11px;text-align:center">Loading…</div>';

  try {
    const wallets = await (await fetch('/api/wallets')).json();
    $('cp-wallet-count').textContent = wallets.length;

    if (!wallets.length) {
      listEl.innerHTML = '<div class="dim" style="padding:12px;font-size:11px;text-align:center">No wallets tracked yet.<br>Add wallets in the Analytics tab first.</div>';
      $('cp-stats-tbody').innerHTML = '<tr class="empty-row"><td colspan="6">No wallets</td></tr>';
      return;
    }

    // Init allocations evenly (only on first load)
    const share = Math.floor(100 / wallets.length);
    wallets.forEach((w, i) => {
      if (_cpAllocations[w.address] == null) {
        _cpAllocations[w.address] = i === wallets.length - 1
          ? 100 - share * (wallets.length - 1)
          : share;
      }
    });

    // Fetch stats in parallel
    const allStats = await Promise.all(
      wallets.map(w =>
        fetch(`/api/wallets/${encodeURIComponent(w.address)}/stats`)
          .then(r => r.json()).catch(() => ({}))
      )
    );

    // Build wallet data cache
    _cpWalletData = wallets.map((w, i) => {
      const stats  = allStats[i] || {};
      const rating = computeTraderRating(stats);
      return { wallet: w, stats, rating, tier: ratingTier(rating), label: w.label || shortAddr(w.address) };
    });

    // Render cards
    listEl.innerHTML = '';
    _cpWalletData.forEach(({ wallet: w, stats, rating, tier, label }) => {
      listEl.appendChild(buildCpCard(w, stats, rating, tier, label));
    });

    _syncAllocUI();
    renderCpStatsTable();
    initCpPnlChart();
    applyMinRatingFilter();
  } catch(e) {
    listEl.innerHTML = '<div class="r" style="padding:12px;font-size:11px">Error loading wallets</div>';
  }
}

function buildCpCard(w, stats, rating, tier, label) {
  const alloc  = _cpAllocations[w.address] || 0;
  const wr     = stats.trade_count
    ? (+(stats.net_pnl||0) > 0 ? '~' + fmt(50 + Math.min(30, Math.abs(+(stats.net_pnl||0)) / Math.max(+(stats.total_fee||1),1) * 5), 0) + '%' : '—')
    : '—';
  const trades = stats.trade_count || 0;
  const net    = stats.net_pnl != null ? fmtPnl(stats.net_pnl) : '—';
  const netCls = stats.net_pnl != null ? pc(stats.net_pnl)     : 'dim';

  const card = document.createElement('div');
  card.className    = 'cp-card';
  card.dataset.addr = w.address;
  card.dataset.rating = rating;

  card.innerHTML = `
    <div class="cp-card-top">
      <span class="rating-badge rb-${tier}" title="${rating}/100">${tier}</span>
      <div style="flex:1;min-width:0">
        <div class="cp-card-name" title="${w.address}">${label}</div>
        <div class="cp-card-addr">${shortAddr(w.address)} &nbsp;·&nbsp; ${rating}/100</div>
      </div>
      <div style="text-align:right;flex-shrink:0">
        <div style="font-size:10px;color:var(--muted)">Net PnL</div>
        <div class="mono ${netCls}" style="font-size:12px;font-weight:600">${net}</div>
      </div>
    </div>
    <div style="display:flex;gap:14px;font-size:10px;color:var(--muted);margin-bottom:7px">
      <span>Trades: <span class="mono">${trades}</span></span>
      <span>Fees: <span class="mono r">${stats.total_fee ? '-$'+fmt(Math.abs(+(stats.total_fee||0)),2) : '—'}</span></span>
      <span>Streak: <span class="mono ${(stats.streak?.current||0)>0?'g':'r'}">${stats.streak?.current||0}</span></span>
    </div>
    <div class="alloc-row">
      <label>Allocation</label>
      <input type="range" class="range-slider" data-alloc="${w.address}" min="0" max="100" value="${alloc}"
        oninput="onAllocChange('${w.address}', this.value)" style="flex:1;margin:0">
      <span class="alloc-pct" data-alloc-lbl="${w.address}">${alloc}%</span>
    </div>
    <div style="display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap">
      <div class="margin-toggle">
        <button class="mtype-btn active" data-mtype="cross"     onclick="setMarginType('${w.address}','cross')">Cross</button>
        <button class="mtype-btn"        data-mtype="isolated"  onclick="setMarginType('${w.address}','isolated')">Isolated</button>
      </div>
      <div class="tpsl-row">
        <label>TP</label>
        <input type="text" class="tpsl-input" placeholder="%" title="Take Profit %">
        <label>SL</label>
        <input type="text" class="tpsl-input" placeholder="%" title="Stop Loss %">
      </div>
    </div>
  `;
  return card;
}

// ─── Per-wallet stats table ───────────────────────────────────────────────────
function renderCpStatsTable() {
  const tbody = $('cp-stats-tbody');
  if (!tbody) return;
  tbody.innerHTML = '';
  if (!_cpWalletData.length) {
    tbody.innerHTML = '<tr class="empty-row"><td colspan="6">—</td></tr>';
    return;
  }
  // Sort by rating desc
  const sorted = [..._cpWalletData].sort((a, b) => b.rating - a.rating);
  for (const { wallet: w, stats, rating, tier, label } of sorted) {
    const net    = stats.net_pnl != null ? fmtPnl(stats.net_pnl) : '—';
    const netCls = stats.net_pnl != null ? pc(stats.net_pnl)     : 'dim';
    const alloc  = _cpAllocations[w.address] || 0;
    const maxLoss = stats.streak?.max_loss || 0;
    const maxWin  = stats.streak?.max_win  || 0;
    const tr = document.createElement('tr');
    tr.dataset.addr = w.address;
    tr.innerHTML = `
      <td class="bold" title="${w.address}">${label}</td>
      <td><span class="rating-badge rb-${tier}">${tier}</span> <span class="mono dim" style="font-size:10px">${rating}</span></td>
      <td class="mono dim">${maxWin > 0 ? maxWin + 'W / ' + maxLoss + 'L' : '—'}</td>
      <td class="mono">${stats.trade_count || '—'}</td>
      <td class="mono ${netCls}">${net}</td>
      <td class="mono cp-alloc-cell">${alloc}%</td>
    `;
    tbody.appendChild(tr);
  }
}

// ─── PnL chart (multi-line, per wallet) ──────────────────────────────────────
let _cpChart       = null;
let _cpChartMode   = 'realized';
let _cpChartPeriod = 30;

const CP_COLORS = ['#58a6ff','#3fb950','#bc8cff','#d29922','#f85149','#39d353','#ff7b72','#79c0ff'];

function switchCpChartMode(mode) {
  _cpChartMode = mode;
  document.querySelectorAll('.mode-btn').forEach(b => {
    b.classList.toggle('active', b.dataset.mode === mode);
  });
  buildCpChart();
}

function switchCpChartPeriod(days) {
  _cpChartPeriod = days;
  document.querySelectorAll('#cp-range-btns .range-btn').forEach(b => {
    b.classList.toggle('active', +b.dataset.days === days);
  });
  buildCpChart();
}

async function initCpPnlChart() {
  const ctx = document.getElementById('cp-chart');
  if (!ctx) return;
  if (!_cpWalletData.length) {
    ctx.style.display = 'none';
    const empty = $('cp-chart-empty');
    if (empty) empty.style.display = '';
    return;
  }

  ctx.style.display = '';
  const empty = $('cp-chart-empty');
  if (empty) empty.style.display = 'none';

  // Fetch daily trade data for all wallets in parallel
  _cpChartRawData = await Promise.all(
    _cpWalletData.map(({ wallet: w }) =>
      fetch(`/api/wallets/${encodeURIComponent(w.address)}/activity?days=365`)
        .then(r => r.json()).catch(() => ({ daily: [] }))
    )
  );
  buildCpChart();
}

let _cpChartRawData = [];

function buildCpChart() {
  const ctx = document.getElementById('cp-chart');
  if (!ctx || !_cpWalletData.length || !_cpChartRawData.length) return;

  if (_cpChart) { _cpChart.destroy(); _cpChart = null; }

  // Build unified date labels from all wallets
  const now    = new Date();
  const cutoff = _cpChartPeriod < 9999
    ? new Date(now.getTime() - _cpChartPeriod * 86400000).toISOString().slice(0,10)
    : '2000-01-01';

  const allDates = new Set();
  _cpChartRawData.forEach(d => {
    (d.daily || []).forEach(row => {
      if (row.date >= cutoff) allDates.add(row.date);
    });
  });
  const labels = [...allDates].sort().map(d => d.slice(5));  // MM-DD
  const fullDates = [...allDates].sort();

  const datasets = _cpWalletData.slice(0, 6).map(({ wallet: w, label }, i) => {
    const dailyMap = {};
    const raw = _cpChartRawData[i] || {};
    (raw.daily || []).forEach(row => { dailyMap[row.date] = row.count; });

    // Cumulative trade count as proxy for PnL activity (real PnL needs more DB work)
    let cum = 0;
    const data = fullDates.map(d => {
      cum += dailyMap[d] || 0;
      return cum;
    });

    return {
      label,
      data,
      borderColor: CP_COLORS[i % CP_COLORS.length],
      backgroundColor: CP_COLORS[i % CP_COLORS.length] + '18',
      borderWidth: 2,
      pointRadius: labels.length < 30 ? 3 : 1,
      fill: false,
      tension: 0.3
    };
  });

  _cpChart = new Chart(ctx, {
    type: 'line',
    data: { labels, datasets },
    options: {
      responsive: true,
      maintainAspectRatio: true,
      plugins: {
        legend: {
          display: true,
          labels: { color: '#8b949e', font: CHART_DEFAULTS.font, boxWidth: 10, padding: 8 }
        },
        tooltip: { mode: 'index', intersect: false }
      },
      scales: {
        x: {
          ticks: { color: CHART_DEFAULTS.color, font: CHART_DEFAULTS.font, maxTicksLimit: 14, maxRotation: 30 },
          grid: { color: CHART_DEFAULTS.gridColor }
        },
        y: {
          ticks: { color: CHART_DEFAULTS.color, font: CHART_DEFAULTS.font, precision: 0 },
          grid:  { color: CHART_DEFAULTS.gridColor },
          beginAtZero: true,
          title: { display: true, text: 'Cumulative trades', color: CHART_DEFAULTS.color, font: CHART_DEFAULTS.font }
        }
      },
      interaction: { mode: 'nearest', axis: 'x', intersect: false }
    }
  });
}

// ─── API key / limit helpers ──────────────────────────────────────────────────
function saveCpApiKey() {
  const key = ($('cp-api-key')?.value || '').trim();
  const id  = ($('cp-account-id')?.value || '').trim();
  if (!key || !id) { alert('Enter both API key and Account ID'); return; }
  // Backend integration not yet wired — store client-side only for now
  sessionStorage.setItem('cp_api_key', key);
  sessionStorage.setItem('cp_account_id', id);
  const btn = document.querySelector('[onclick="saveCpApiKey()"]');
  if (btn) { btn.textContent = 'Saved'; setTimeout(() => btn.textContent = 'Save', 1500); }
}

function onLimitChange(val) {
  const pct = +val;
  const pctEl = $('cp-limit-pct');
  if (pctEl) pctEl.textContent = pct + '%';
  // Will update USD amount when balance is fetched from backend
  const usdEl = $('cp-limit-usd');
  if (usdEl) usdEl.textContent = '—';
}


// ─── Copy Trading Simulation Engine ──────────────────────────────────────────
const SIM_FEE_RATE = 0.00035;
let _sim           = null;
let _simRunning    = false;
let _simInitDone   = false;
let _simWalletData = [];
// Live state snapshot for each tracked trader: addr → {balance, positions:{coin:{dir,szi,entryPx}}}
const _traderStates = {};

// Called on every webData2 event for any tracked wallet
function _simCaptureTraderState(addr, data) {
  if (!data) return;
  const st = _traderStates[addr] || {};
  const ms = data.crossMarginSummary || data.marginSummary || {};
  if (ms.accountValue != null) st.balance = +(ms.accountValue) || st.balance;
  if (data.assetPositions) {
    st.positions = {};
    for (const ap of data.assetPositions) {
      const p = ap.position; if (!p || +p.szi === 0) continue;
      st.positions[p.coin] = { dir: +p.szi > 0 ? 'long' : 'short', szi: Math.abs(+p.szi), entryPx: +(p.entryPx||0) };
    }
  }
  _traderStates[addr] = st;
  // Keep wData in sync with latest known balance
  const wd = _simWalletData.find(x => x.addr === addr);
  if (wd && st.balance > 0) wd.traderBalance = st.balance;
}

function _simNow() { return new Date().toISOString().replace('T',' ').slice(0,19); }
function _simTs()  { return _simNow().slice(11,19); }

// ── State ─────────────────────────────────────────────────────────────────────
function _resetSimState(balance) {
  _sim = { startBalance:balance, balance, positions:{}, trades:[], log:[], realized:0, fees:0, winCount:0 };
}
function _saveSimState() {
  try { localStorage.setItem('hl_copy_sim', JSON.stringify({..._sim, log:_sim.log.slice(0,50)})); } catch(e) {}
}

// ── Init ──────────────────────────────────────────────────────────────────────
function initCopySimulation() {
  if (_simInitDone) return;
  _simInitDone = true;
  try { const saved = localStorage.getItem('hl_copy_sim'); if (saved) _sim = JSON.parse(saved); } catch(e) {}
  if (!_sim) _resetSimState(10000);
  _simRunning = false;
  loadSimWallets();
  renderCopySimUI();
}

// ── Settings ──────────────────────────────────────────────────────────────────
function _simMinRating() { return +($('sim-min-rating')?.value || 0); }
function _simOffsetPct()  { return +($('sim-offset')?.value   || 0); }
function _simUnivTp()    { return +($('sim-univ-tp')?.value   || 0) || null; }
function _simUnivSl()    { return +($('sim-univ-sl')?.value   || 0) || null; }

// ── Wallet list ───────────────────────────────────────────────────────────────
async function loadSimWallets() {
  const container = $('sim-cp-wallets'); if (!container) return;
  let walletData = _cpWalletData.length ? _cpWalletData : null;
  if (!walletData) {
    try {
      const wallets = await (await fetch('/api/wallets')).json();
      const allStats = await Promise.all(wallets.map(w => fetch(`/api/wallets/${encodeURIComponent(w.address)}/stats`).then(r=>r.json()).catch(()=>({}))));
      walletData = wallets.map((w,i) => { const stats=allStats[i]||{}; const rating=computeTraderRating(stats); return {wallet:w,stats,rating,tier:ratingTier(rating),label:w.label||shortAddr(w.address)}; });
    } catch(e) { container.innerHTML='<div class="r dim" style="padding:8px;font-size:11px">Error loading wallets</div>'; return; }
  }
  const prev = Object.fromEntries(_simWalletData.map(x=>[x.addr,x]));
  const evenShare = walletData.length ? Math.floor(100/walletData.length) : 0;
  _simWalletData = walletData.map((d,i) => {
    const p = prev[d.wallet.address];
    // Prefer live state, then previous, then cached analyze account_value
    const liveBal = _traderStates[d.wallet.address]?.balance || 0;
    return { addr:d.wallet.address, label:d.label, rating:d.rating, tier:d.tier,
      alloc:  p?.alloc ?? (i===walletData.length-1 ? 100-evenShare*(walletData.length-1) : evenShare),
      tp: p?.tp ?? null, sl: p?.sl ?? null, enabled: p?.enabled ?? true,
      traderBalance: liveBal || p?.traderBalance || 0 };
  });
  // Fetch trader balances from cached analyze (non-blocking, background)
  _simWalletData.forEach(async wd => {
    if (wd.traderBalance > 0) return; // already known
    try {
      const r = await fetch(`/api/analyze/${encodeURIComponent(wd.addr)}/cached`);
      if (!r.ok) return;
      const d = await r.json();
      const bal = +(d?.stats?.account_value || 0);
      if (bal > 0) { wd.traderBalance = bal; _traderStates[wd.addr] = _traderStates[wd.addr] || {}; _traderStates[wd.addr].balance = bal; }
    } catch(_) {}
  });
  $('sim-wallet-cnt') && ($('sim-wallet-cnt').textContent = _simWalletData.length);
  if (!_simWalletData.length) {
    container.innerHTML='<div class="dim" style="padding:12px;font-size:11px;text-align:center">No wallets tracked.<br>Add wallets in Analytics first.</div>'; return;
  }
  container.innerHTML='';
  _simWalletData.forEach(w => container.appendChild(_buildSimWalletRow(w)));
  _syncSimAllocTotal();
}

function _buildSimWalletRow(w) {
  const div = document.createElement('div');
  div.className = 'cp-card';
  div.dataset.addr = w.addr;
  div.innerHTML = `
    <div class="cp-card-top">
      <input type="checkbox" ${w.enabled?'checked':''} onchange="_simToggleWallet('${w.addr}',this.checked)" style="accent-color:var(--blue);cursor:pointer;flex-shrink:0">
      <span class="rating-badge rb-${w.tier}">${w.tier}</span>
      <span class="cp-card-name" title="${w.addr}">${w.label}</span>
      <span class="dim mono" style="font-size:9px">${w.rating}/100</span>
    </div>
    <div class="alloc-row">
      <label>Alloc</label>
      <input type="range" min="0" max="100" value="${w.alloc}" data-alloc-addr="${w.addr}"
        oninput="_simAllocChange('${w.addr}',this.value)" style="flex:1;height:3px;accent-color:var(--blue);cursor:pointer">
      <span data-alloc-lbl="${w.addr}" class="mono" style="font-size:10px;min-width:34px;text-align:right">${w.alloc}%</span>
    </div>
    <div class="tpsl-row">
      <span style="font-size:9px;color:var(--green);font-weight:600;min-width:14px">TP</span>
      <input type="number" class="tpsl-input" value="${w.tp||''}" placeholder="%" min="0" max="1000" oninput="_simSetWalletTp('${w.addr}',+this.value||null)">
      <span class="dim" style="font-size:9px">%</span>
      <span style="font-size:9px;color:var(--red);font-weight:600;min-width:14px;margin-left:6px">SL</span>
      <input type="number" class="tpsl-input" value="${w.sl||''}" placeholder="%" min="0" max="100" oninput="_simSetWalletSl('${w.addr}',+this.value||null)">
      <span class="dim" style="font-size:9px">%</span>
    </div>`;
  return div;
}

function _simToggleWallet(addr, enabled) { const w=_simWalletData.find(x=>x.addr===addr); if(w) w.enabled=enabled; }
function _simAllocChange(addr, val) {
  const w=_simWalletData.find(x=>x.addr===addr); if(!w) return;
  w.alloc=Math.max(0,Math.min(100,Math.round(+val)));
  const lbl=document.querySelector(`[data-alloc-lbl="${addr}"]`); if(lbl) lbl.textContent=w.alloc+'%';
  _syncSimAllocTotal();
}
function _simSetWalletTp(addr,val) { const w=_simWalletData.find(x=>x.addr===addr); if(w) w.tp=val; }
function _simSetWalletSl(addr,val) { const w=_simWalletData.find(x=>x.addr===addr); if(w) w.sl=val; }
function _syncSimAllocTotal() {
  const total=_simWalletData.filter(x=>x.enabled).reduce((s,x)=>s+x.alloc,0);
  const el=$('sim-alloc-total'); if(!el) return;
  el.textContent=total+'%'; el.style.color=total===100?'var(--green)':total>100?'var(--red)':'var(--muted)';
}

// ── Start / Stop / Reset ──────────────────────────────────────────────────────
async function startCopySimulation() {
  if (_simRunning) return;
  await loadSimWallets();
  _simRunning = true;
  _updateSimEngineStatus();
  const enabled = _simWalletData.filter(x=>x.enabled);
  _simLog('ENGINE','Copy simulation started — watching '+enabled.length+' wallets','info');
  // Snapshot already-open positions for each enabled wallet
  for (const wData of enabled) {
    try {
      const r = await fetch(`/api/analyze/${encodeURIComponent(wData.addr)}/cached`);
      if (!r.ok) continue;
      const data = await r.json();
      const positions = data?.positions || data?.assetPositions || [];
      for (const pos of positions) {
        const coin = pos.coin || pos.position?.coin;
        const szi  = +(pos.position?.szi ?? pos.szi ?? 0);
        const entryPx = +(pos.position?.entryPx ?? pos.entryPx ?? 0);
        if (!coin || !szi || !entryPx || _sim.positions[coin]) continue;
        const dir = szi > 0 ? 'long' : 'short';
        const minRating = _simMinRating();
        if (wData.rating < minRating) continue;
        const mark = +(S.prices[coin] || entryPx);
        const notional = _sim.balance * ((wData.alloc||0)/100);
        if (notional < 1 || notional > _sim.balance) continue;
        const fee = notional * SIM_FEE_RATE;
        const tpPct = wData.tp!=null?wData.tp:_simUnivTp();
        const slPct = wData.sl!=null?wData.sl:_simUnivSl();
        const tpPx = tpPct ? entryPx*(1+(dir==='long'?tpPct:-tpPct)/100) : null;
        const slPx = slPct ? entryPx*(1-(dir==='long'?slPct:-slPct)/100) : null;
        _sim.balance -= notional + fee; _sim.fees += fee;
        _sim.positions[coin] = {coin,dir,entryPx,size:notional/entryPx,notional,tpPx,slPx,
          openedAt:_simNow(),traderAddr:wData.addr,traderRating:wData.rating,traderTier:wData.tier,unrealizedPnl:0};
        const tpslStr = (tpPx||slPx)?` — TP ${tpPx?fmtPx(tpPx):'—'} SL ${slPx?fmtPx(slPx):'—'}`:'';
        _simLog('COPY',`${coin} ${dir.toUpperCase()} from ${shortAddr(wData.addr)} (${wData.tier}/${wData.rating}) — snapshot @ ${fmtPx(entryPx)}${tpslStr}`,'copy');
      }
    } catch(e) { /* cached data unavailable for this wallet */ }
  }
  _saveSimState(); renderCopySimUI();
}
function stopCopySimulation() {
  _simRunning=false; _updateSimEngineStatus(); _simLog('ENGINE','Simulation paused','info');
}
function resetCopySimulation() {
  const cnt=Object.keys(_sim?.positions||{}).length;
  if (!confirm(cnt?`Reset simulation? ${cnt} open position(s) will be closed.\nAll history and log will be cleared.`:'Reset simulation? All history and log will be cleared.')) return;
  _simRunning=false;
  const bal=Math.max(100,+($('sim-start-balance')?.value||10000));
  _resetSimState(bal); _updateSimEngineStatus(); _saveSimState(); renderCopySimUI();
}
function clearSimLog() { if(!_sim) return; _sim.log=[]; renderSimLog(); }
function _updateSimEngineStatus() {
  const s=$('sim-start-btn'),p=$('sim-stop-btn'),e=$('sim-engine-status');
  if(s) s.style.display=_simRunning?'none':'';
  if(p) p.style.display=_simRunning?'':'none';
  if(e){e.textContent=_simRunning?'● RUNNING':'○ STOPPED';e.style.color=_simRunning?'var(--green)':'var(--muted)';}
}

// ── Core engine ───────────────────────────────────────────────────────────────
function _simProcessFill(walletAddr, fill) {
  if (!_simRunning||!_sim) return;
  const wData=_simWalletData.find(x=>x.addr===walletAddr&&x.enabled); if(!wData) return;
  const minRating=_simMinRating();
  if (wData.rating<minRating) { _simLog('SKIP',`${fill.coin} from ${shortAddr(walletAddr)} (${wData.tier}/${wData.rating}) — rating below min (${minRating})`); return; }
  const dirStr=fill.dir||'';
  const isOpen=dirStr.includes('Open');
  const isClose=!isOpen&&(dirStr.includes('Close')||Math.abs(+(fill.closedPnl||0))>0.001);
  if (isClose)     _simHandleClose(walletAddr,wData,fill.coin,fill);
  else if (isOpen) _simHandleOpen(walletAddr,wData,fill.coin,fill);
}

function _simHandleClose(walletAddr, wData, coin, fill) {
  const pos = _sim.positions[coin];
  if (!pos || pos.traderAddr !== walletAddr) return;

  // Ignore close fills timestamped before our virtual position was opened (different cycle)
  const fillTime = +(fill.time || 0);
  if (fillTime && pos.traderOpenTime && fillTime <= pos.traderOpenTime) {
    _simLog('SKIP', `${coin} close from ${shortAddr(walletAddr)} — fill @ ${new Date(fillTime).toTimeString().slice(0,8)} is older than our open (different cycle)`, 'info');
    return;
  }

  // If we have live state and trader STILL holds a position in this coin → partial close, hold ours
  const tst = _traderStates[walletAddr];
  if (tst?.positions && tst.positions[coin]) {
    const ref = `ref: ${shortAddr(walletAddr)} closed ${Math.abs(+(fill.sz||0)).toFixed(4)} ${coin} @ ${fmtPx(+(fill.px||0))}, still holds sz=${tst.positions[coin].szi.toFixed(4)}`;
    _simLog('SKIP', `${coin} partial close from ${shortAddr(walletAddr)} — trader still holds position → holding virtual [${ref}]`, 'info');
    return;
  }

  const exitPx = +(S.prices[coin] || pos.entryPx);
  const ref = `trader closed ${Math.abs(+(fill.sz||0)).toFixed(4)} ${coin} @ ${fmtPx(+(fill.px||0))} (pnl ${+(fill.closedPnl||0) >= 0 ? '+' : ''}${fmt(+(fill.closedPnl||0),2)})`;
  _simClosePosition(coin, exitPx, 'CLOSE', ref);
}

function _simHandleOpen(walletAddr, wData, coin, fill) {
  const fillDir = (fill.dir||'').includes('Long') ? 'long' : (fill.dir||'').includes('Short') ? 'short' : (fill.side==='A' ? 'long' : 'short');
  const mark = +(S.prices[coin] || +(fill.px||0));
  if (!mark) { _simLog('SKIP', `${coin} from ${shortAddr(walletAddr)} — no price available`); return; }
  const entryPx = _simOffsetPct() ? mark*(1+(fillDir==='long'?_simOffsetPct():-_simOffsetPct())/100) : mark;

  // Conflict check
  const existing = _sim.positions[coin];
  if (existing) {
    if (existing.dir===fillDir) {
      _simLog('SKIP', `${coin} ${fillDir.toUpperCase()} from ${shortAddr(walletAddr)} (${wData.tier}/${wData.rating}) — already open from ${shortAddr(existing.traderAddr)}`);
      return;
    }
    const existR = _simWalletData.find(x=>x.addr===existing.traderAddr)?.rating || existing.traderRating || 0;
    if (wData.rating <= existR) {
      _simLog('SKIP', `${coin} ${fillDir.toUpperCase()} from ${shortAddr(walletAddr)} (${wData.tier}/${wData.rating}) — conflicts with ${existing.dir.toUpperCase()} from ${shortAddr(existing.traderAddr)} (${existR})`);
      return;
    }
    _simLog('CONFLICT', `${coin}: closing ${existing.dir.toUpperCase()} from ${shortAddr(existing.traderAddr)} (${existR}) — outrated by ${shortAddr(walletAddr)} (${wData.rating})`, 'conflict');
    _simClosePosition(coin, mark, 'CONFLICT', `outrated by ${shortAddr(walletAddr)} (${wData.rating})`);
  }

  // ── Proportional position sizing ──────────────────────────────────────────
  const fillNotional = +(fill.sz||0) * +(fill.px||0);
  const traderBal = wData.traderBalance || _traderStates[walletAddr]?.balance || 0;
  let notional;
  let sizeMethod;
  if (traderBal > 0 && fillNotional > 0) {
    // Mirror trader's position as % of their portfolio, scaled by our alloc%
    const traderPct = Math.min(fillNotional / traderBal, 1);
    notional = _sim.balance * (wData.alloc/100) * traderPct;
    sizeMethod = `${fmt(traderPct*100,1)}% of trader (${fmtPx(fillNotional)}/${fmtPx(traderBal)}) × alloc ${wData.alloc}%`;
  } else {
    // Fallback: fixed alloc% (trader balance unknown)
    notional = _sim.balance * ((wData.alloc||0)/100);
    sizeMethod = `fixed alloc ${wData.alloc}% (trader balance unknown)`;
  }
  if (notional < 1) { _simLog('SKIP', `${coin} from ${shortAddr(walletAddr)} — notional too small ($${fmt(notional,2)})`); return; }
  const fee = notional * SIM_FEE_RATE;
  if (notional + fee > _sim.balance) { _simLog('SKIP', `${coin} from ${shortAddr(walletAddr)} — insufficient balance ($${fmt(_sim.balance,2)} < $${fmt(notional+fee,2)})`); return; }

  const tpPct = wData.tp!=null ? wData.tp : _simUnivTp();
  const slPct = wData.sl!=null ? wData.sl : _simUnivSl();
  const tpPx = tpPct ? entryPx*(1+(fillDir==='long'?tpPct:-tpPct)/100) : null;
  const slPx = slPct ? entryPx*(1-(fillDir==='long'?slPct:-slPct)/100) : null;
  _sim.balance -= notional + fee; _sim.fees += fee;

  // Reference fill data for transparency
  const triggerRef = `trader fill: ${fillDir.toUpperCase()} ${fill.sz} ${coin} @ ${fmtPx(+(fill.px||0))} [${new Date(+(fill.time||Date.now())).toTimeString().slice(0,8)}]`;

  _sim.positions[coin] = {
    coin, dir:fillDir, entryPx, size:notional/entryPx, notional, tpPx, slPx,
    openedAt:_simNow(), traderAddr:walletAddr, traderRating:wData.rating, traderTier:wData.tier,
    unrealizedPnl:0,
    traderOpenTime: +(fill.time||0),   // timestamp of the fill that triggered us (ms)
    triggerRef,                         // human-readable reference
    sizeMethod                          // how we calculated size
  };
  const tpslStr = (tpPx||slPx) ? ` — TP ${tpPx?fmtPx(tpPx):'—'} SL ${slPx?fmtPx(slPx):'—'}` : '';
  _simLog('COPY', `${coin} ${fillDir.toUpperCase()} from ${shortAddr(walletAddr)} (${wData.tier}/${wData.rating}) — $${fmt(notional,0)} @ ${fmtPx(entryPx)}${tpslStr} | ${sizeMethod}`, 'copy');
  _saveSimState(); renderSimPositions(); renderSimStats();
}

function _simClosePosition(coin, exitPx, reason, closeRef) {
  const pos = _sim.positions[coin]; if (!pos) return;
  const rawPnl = pos.dir==='long' ? (exitPx-pos.entryPx)*pos.size : (pos.entryPx-exitPx)*pos.size;
  const fee = pos.notional*SIM_FEE_RATE, netPnl = rawPnl-fee, roePct = pos.notional>0 ? netPnl/pos.notional*100 : 0;
  _sim.balance += pos.notional + netPnl; _sim.realized += netPnl; _sim.fees += fee;
  if (netPnl > 0) _sim.winCount++;
  _sim.trades.unshift({
    coin, dir:pos.dir, entryPx:pos.entryPx, exitPx, size:pos.size, notional:pos.notional,
    netPnl, roePct, openedAt:pos.openedAt, closedAt:_simNow(), reason,
    traderAddr:pos.traderAddr, traderTier:pos.traderTier, traderRating:pos.traderRating,
    triggerRef: pos.triggerRef || '',   // open reference (what opened this position)
    closeRef:   closeRef || '',         // close reference (what closed it)
    sizeMethod: pos.sizeMethod || ''
  });
  if (_sim.trades.length > 500) _sim.trades = _sim.trades.slice(0, 500);
  delete _sim.positions[coin];
  const pStr = `PnL ${netPnl>=0?'+':''}${fmtPnl(netPnl)} (ROE ${roePct>=0?'+':''}${fmt(roePct,2)}%)`;
  const refPart = closeRef ? ` | ${closeRef}` : '';
  if      (reason==='TP')     _simLog('TP HIT', `${coin} ${pos.dir.toUpperCase()} from ${shortAddr(pos.traderAddr)} — mark ${fmtPx(exitPx)} → ${pStr}${refPart}`, 'tp');
  else if (reason==='SL')     _simLog('SL HIT', `${coin} ${pos.dir.toUpperCase()} from ${shortAddr(pos.traderAddr)} — mark ${fmtPx(exitPx)} → ${pStr}${refPart}`, 'sl');
  else if (reason==='CLOSE')  _simLog('CLOSE',  `${coin} ${pos.dir.toUpperCase()} from ${shortAddr(pos.traderAddr)} — trader closed → ${pStr}${refPart}`, 'close');
  else if (reason==='MANUAL') _simLog('CLOSE',  `${coin} ${pos.dir.toUpperCase()} — manual close @ ${fmtPx(exitPx)} → ${pStr}`, 'close');
  else if (reason==='CONFLICT') _simLog('CONFLICT', `${coin} ${pos.dir.toUpperCase()} force-closed → ${pStr}${refPart}`, 'conflict');
  _saveSimState(); renderSimPositions(); renderSimHistory(); renderSimStats();
}

// ── Live P&L + TP/SL ─────────────────────────────────────────────────────────
function updateCopySimPnl() {
  if (!_sim) return;
  let totalUnreal=0; const toClose=[];
  for (const [coin,pos] of Object.entries(_sim.positions)) {
    const mark=+(S.prices[coin]||pos.entryPx);
    const pnl=pos.dir==='long'?(mark-pos.entryPx)*pos.size:(pos.entryPx-mark)*pos.size;
    pos.unrealizedPnl=pnl; totalUnreal+=pnl;
    if(pos.tpPx&&((pos.dir==='long'&&mark>=pos.tpPx)||(pos.dir==='short'&&mark<=pos.tpPx))){toClose.push([coin,mark,'TP']);continue;}
    if(pos.slPx&&((pos.dir==='long'&&mark<=pos.slPx)||(pos.dir==='short'&&mark>=pos.slPx))){toClose.push([coin,mark,'SL']);continue;}
    const tr=document.querySelector(`#sim-pos-tbody tr[data-coin="${coin}"]`); if(!tr) continue;
    const mkEl=tr.querySelector('.spm'); if(mkEl) mkEl.textContent=fmtPx(mark);
    const pnlEl=tr.querySelector('.sppnl'); if(pnlEl){pnlEl.textContent=fmtPnl(pnl);pnlEl.className='sppnl mono '+pc(pnl);}
    const roeEl=tr.querySelector('.sproe'); if(roeEl){const roe=pos.notional>0?pnl/pos.notional*100:0;roeEl.textContent=(roe>=0?'+':'')+fmt(roe,2)+'%';roeEl.className='sproe mono '+pc(roe);}
  }
  toClose.forEach(([coin,mark,reason])=>_simClosePosition(coin,mark,reason));
  const totalMargin=Object.values(_sim.positions).reduce((s,p)=>s+p.notional,0);
  const eq=$('sim-equity'); if(eq) eq.textContent='$'+fmt(_sim.balance+totalUnreal+totalMargin,2);
  const un=$('sim-unreal'); if(un){un.textContent=fmtPnl(totalUnreal);un.className='mono bold '+(totalUnreal>=0?'g':'r');}
}

// ── Logging ───────────────────────────────────────────────────────────────────
function _simLog(action,msg,type) {
  if(!_sim) return;
  const entry={ts:_simTs(),action,msg,type:type||'info'};
  _sim.log.unshift(entry); if(_sim.log.length>300) _sim.log=_sim.log.slice(0,300);
  const logEl=$('sim-log'); if(!logEl) return;
  logEl.querySelector('.sim-log-empty')?.remove();
  logEl.insertBefore(_buildLogEntry(entry),logEl.firstChild);
  while(logEl.children.length>100) logEl.removeChild(logEl.lastChild);
}
function _buildLogEntry(e) {
  const colors={copy:'var(--green)',skip:'var(--muted)',close:'var(--blue)',tp:'var(--green)',sl:'var(--red)',info:'var(--yellow)',conflict:'var(--purple)'};
  const d=document.createElement('div');
  d.style.cssText='padding:2px 0;border-bottom:1px solid var(--border2);white-space:nowrap;overflow:hidden;text-overflow:ellipsis';
  d.title=`[${e.ts}] ${e.action}: ${e.msg}`;
  d.innerHTML=`<span style="color:var(--muted)">[${e.ts}]</span> <span style="color:${colors[e.type]||'var(--text)'};font-weight:600;display:inline-block;min-width:56px">${e.action}</span> ${e.msg}`;
  return d;
}

// ── Render ────────────────────────────────────────────────────────────────────
function renderCopySimUI() {
  _updateSimEngineStatus(); renderSimStats(); renderSimPositions(); renderSimHistory(); renderSimLog();
}
function renderSimLog() {
  const logEl=$('sim-log'); if(!logEl||!_sim) return;
  if(!_sim.log.length){logEl.innerHTML='<div class="sim-log-empty dim" style="text-align:center;padding:20px;font-size:11px">Engine stopped. Click Start to begin.</div>';return;}
  logEl.innerHTML=''; _sim.log.slice(0,100).forEach(e=>logEl.appendChild(_buildLogEntry(e)));
}
function renderSimStats() {
  if(!_sim) return;
  const totalUnreal=Object.values(_sim.positions).reduce((s,p)=>s+(p.unrealizedPnl||0),0);
  const totalMargin=Object.values(_sim.positions).reduce((s,p)=>s+p.notional,0);
  const equity=_sim.balance+totalUnreal+totalMargin, tc=_sim.trades.length;
  const wr=tc?Math.round(_sim.winCount/tc*100):null;
  const set=(id,v,cls)=>{const el=$(id);if(!el)return;el.textContent=v;if(cls!==undefined)el.className=cls;};
  set('sim-balance','$'+fmt(_sim.balance,2));
  set('sim-equity','$'+fmt(equity,2));
  set('sim-unreal',fmtPnl(totalUnreal),'mono bold '+(totalUnreal>=0?'g':'r'));
  set('sim-realized',fmtPnl(_sim.realized),'mono bold '+(_sim.realized>=0?'g':'r'));
  set('sim-fees',_sim.fees?'-$'+fmt(Math.abs(_sim.fees),2):'—');
  set('sim-winrate',wr!==null?wr+'%':'—');
  set('sim-trade-cnt',tc); set('sim-pos-cnt',Object.keys(_sim.positions).length);
  $('sim-hist-cnt')&&($('sim-hist-cnt').textContent=tc);
}
function renderSimPositions() {
  const tbody=$('sim-pos-tbody'); if(!tbody||!_sim) return;
  tbody.innerHTML=''; const positions=Object.values(_sim.positions);
  $('sim-pos-cnt')&&($('sim-pos-cnt').textContent=positions.length);
  if(!positions.length){tbody.innerHTML='<tr class="empty-row"><td colspan="9">No open virtual positions</td></tr>';return;}
  for (const pos of positions) {
    const mark=+(S.prices[pos.coin]||pos.entryPx);
    const pnl=pos.dir==='long'?(mark-pos.entryPx)*pos.size:(pos.entryPx-mark)*pos.size;
    const roe=pos.notional>0?pnl/pos.notional*100:0;
    const tpsl=(pos.tpPx||pos.slPx)?`<div style="font-size:9px;color:var(--muted);margin-top:1px">${pos.tpPx?'<span class="g">TP '+fmtPx(pos.tpPx)+'</span>':''} ${pos.slPx?'<span class="r">SL '+fmtPx(pos.slPx)+'</span>':''}</div>`:'';
    const tr=document.createElement('tr');
    tr.dataset.coin=pos.coin;
    tr.innerHTML=`<td class="bold">${pos.coin}${tpsl}</td><td><span class="badge ${pos.dir==='long'?'b-long':'b-short'}">${pos.dir.toUpperCase()}</span></td><td class="mono dim" style="font-size:10px" title="${pos.traderAddr}"><span class="rating-badge rb-${pos.traderTier}" style="font-size:8px;padding:0 3px;line-height:13px">${pos.traderTier}</span> ${shortAddr(pos.traderAddr)}</td><td class="mono">${fmtPx(pos.entryPx)}</td><td class="spm mono">${fmtPx(mark)}</td><td class="mono dim">$${fmt(pos.notional,0)}</td><td class="sppnl mono ${pc(pnl)}">${fmtPnl(pnl)}</td><td class="sproe mono ${pc(roe)}">${(roe>=0?'+':'')+fmt(roe,2)}%</td><td><button class="btn btn-sm" onclick="_simManualClose('${pos.coin}')" style="background:rgba(248,81,73,.12);color:var(--red);border:1px solid rgba(248,81,73,.3);padding:1px 8px">×</button></td>`;
    tbody.appendChild(tr);
  }
}
function _simManualClose(coin) {
  const pos=_sim?.positions[coin]; if(!pos) return;
  _simClosePosition(coin,+(S.prices[pos.coin]||pos.entryPx),'MANUAL');
}
function renderSimHistory() {
  const tbody=$('sim-hist-tbody'); if(!tbody||!_sim) return;
  tbody.innerHTML=''; $('sim-hist-cnt')&&($('sim-hist-cnt').textContent=_sim.trades.length);
  if(!_sim.trades.length){tbody.innerHTML='<tr class="empty-row"><td colspan="10">No closed trades yet</td></tr>';return;}
  for (const t of _sim.trades.slice(0,100)) {
    const dur=tradeDur(t.openedAt,t.closedAt); const tr=document.createElement('tr');
    // Tooltip showing full open+close reference
    const refTitle = [t.triggerRef && `OPEN: ${t.triggerRef}`, t.sizeMethod && `SIZE: ${t.sizeMethod}`, t.closeRef && `CLOSE: ${t.closeRef}`].filter(Boolean).join('\n');
    const refIcon = refTitle ? `<span title="${refTitle}" style="cursor:help;color:var(--blue);font-size:10px;margin-left:3px">ⓘ</span>` : '';
    tr.innerHTML=`
      <td class="bold">${t.coin}</td>
      <td><span class="badge ${t.dir==='long'?'b-long':'b-short'}">${t.dir.toUpperCase()}</span></td>
      <td class="mono dim" style="font-size:10px" title="${t.traderAddr}"><span class="rating-badge rb-${t.traderTier}" style="font-size:8px;padding:0 3px;line-height:13px">${t.traderTier}</span> ${shortAddr(t.traderAddr)}</td>
      <td class="mono">${fmtPx(t.entryPx)}</td>
      <td class="mono">${fmtPx(t.exitPx)}</td>
      <td><span class="badge" style="font-size:9px;background:rgba(88,166,255,.1);color:var(--blue);border:1px solid rgba(88,166,255,.25)">${t.reason||'—'}</span>${refIcon}</td>
      <td class="mono dim" style="font-size:10px;max-width:120px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap" title="${t.triggerRef||''}">${t.triggerRef ? t.triggerRef.replace('trader fill: ','') : '—'}</td>
      <td class="mono ${pc(t.netPnl)}">${fmtPnl(t.netPnl)}</td>
      <td class="mono ${pc(t.roePct)}">${(t.roePct>=0?'+':'')+fmt(t.roePct,2)}%</td>
      <td class="dim" style="font-size:10px">${(t.closedAt||'').slice(5,16)} <span class="mono">${dur||''}</span></td>`;
    tbody.appendChild(tr);
  }
}


// ─── Init ─────────────────────────────────────────────────────────────────────
$('addr-input').addEventListener('keydown',e=>{if(e.key==='Enter')doAnalyze();});
$('wallet-add-input')?.addEventListener('keydown',e=>{if(e.key==='Enter')addWallet();});
connectSSE();
loadSubs();
loadDashboard();
scheduleSlowRefresh();
