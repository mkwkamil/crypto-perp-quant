import { ApiClient } from './api.js';
import { ChartController } from './chart.js';
import { NewsManager } from './news.js';
import { formatTimeUTC } from './format.js';

class App {
  constructor() {
    this.api = new ApiClient();
    this.state = {
      inst: 'BTC',
      interval: '5m',
      range: 'all',
      walls: true,
      heatmap: true,
      news: true,
      divergences: true,
      venues_cvd: false,
      spot_cvd: false,
      coinbase_premium: true,
      heatmap_venue: 'okx',
      autorefresh: false,
    };

    this.instruments = [];
    this.autoRefreshTimer = null;
    this.intervalSeconds = 300;

    this._cacheDom();
    this._readHash();
    this._initChart();
    this._wireEvents();
    this._wireShortcuts();
    this._bootstrap();
  }

  _cacheDom() {
    this.dom = {
      instSelect: document.getElementById('select-inst'),
      intervalGroup: document.getElementById('group-interval'),
      rangeGroup: document.getElementById('group-range'),
      toggleWalls: document.getElementById('toggle-walls'),
      toggleHeatmap: document.getElementById('toggle-heatmap'),
      toggleNews: document.getElementById('toggle-news'),
      toggleDivergences: document.getElementById('toggle-divergences'),
      toggleVenuesCvd: document.getElementById('toggle-venues-cvd'),
      toggleSpotCvd: document.getElementById('toggle-spot-cvd'),
      toggleCoinbasePremium: document.getElementById('toggle-coinbase-premium'),
      groupHeatmapVenue: document.getElementById('group-heatmap-venue'),
      posOkx: document.getElementById('pos-okx'),
      posBinanceGlobal: document.getElementById('pos-binance-global'),
      posBinanceTop: document.getElementById('pos-binance-top'),
      posBybit: document.getElementById('pos-bybit'),
      posBarOkx: document.getElementById('pos-bar-okx'),
      posBarBinanceGlobal: document.getElementById('pos-bar-binance-global'),
      posBarBinanceTop: document.getElementById('pos-bar-binance-top'),
      posBarBybit: document.getElementById('pos-bar-bybit'),
      positioningBoxHeader: document.getElementById('positioning-box-header'),
      positioningContent: document.getElementById('positioning-content'),
      posCollapseIcon: document.getElementById('pos-collapse-icon'),
      toggleAutorefresh: document.getElementById('toggle-autorefresh'),
      btnRefresh: document.getElementById('btn-refresh'),
      btnTogglePanel: document.getElementById('btn-toggle-panel'),
      btnCloseSidePanel: document.getElementById('btn-close-side-panel'),
      statusIndicator: document.getElementById('status-indicator'),
      dataClock: document.getElementById('data-clock'),
      legendBar: document.getElementById('legend-bar'),
      chartContainer: document.getElementById('chart-container'),
      sidePanel: document.getElementById('side-panel'),
      wallsSummary: document.getElementById('walls-summary-box'),
      tooltip: document.getElementById('floating-tooltip'),
      toastContainer: document.getElementById('toast-container'),
    };
  }

  _readHash() {
    const hash = window.location.hash.replace(/^#/, '');
    if (!hash) return;
    const params = new URLSearchParams(hash);
    if (params.has('inst')) this.state.inst = params.get('inst');
    if (params.has('interval')) this.state.interval = params.get('interval');
    if (params.has('walls')) this.state.walls = params.get('walls') === '1';
    if (params.has('heatmap')) this.state.heatmap = params.get('heatmap') === '1';
    if (params.has('news')) this.state.news = params.get('news') === '1';
    if (params.has('divs')) this.state.divergences = params.get('divs') === '1';
    if (params.has('venues_cvd')) this.state.venues_cvd = params.get('venues_cvd') === '1';
    if (params.has('spot_cvd')) this.state.spot_cvd = params.get('spot_cvd') === '1';
    if (params.has('cb_prem')) this.state.coinbase_premium = params.get('cb_prem') === '1';
    if (params.has('heatmap_venue')) this.state.heatmap_venue = params.get('heatmap_venue');
    if (params.has('auto')) this.state.autorefresh = params.get('auto') === '1';
  }

  _syncHash() {
    const params = new URLSearchParams({
      inst: this.state.inst,
      interval: this.state.interval,
      walls: this.state.walls ? '1' : '0',
      heatmap: this.state.heatmap ? '1' : '0',
      news: this.state.news ? '1' : '0',
      divs: this.state.divergences ? '1' : '0',
      venues_cvd: this.state.venues_cvd ? '1' : '0',
      spot_cvd: this.state.spot_cvd ? '1' : '0',
      cb_prem: this.state.coinbase_premium ? '1' : '0',
      heatmap_venue: this.state.heatmap_venue,
      auto: this.state.autorefresh ? '1' : '0',
    });
    window.history.replaceState(null, '', `#${params.toString()}`);
  }

  _initChart() {
    this.newsManager = new NewsManager(
      this.dom.sidePanel,
      this.dom.wallsSummary,
      (time) => {
        this.chart.scrollToTime(time);
      }
    );

    this.chart = new ChartController(
      this.dom.chartContainer,
      this.dom.legendBar,
      this.dom.tooltip,
      (barTime) => {
        this.newsManager.filterByBarTime(barTime);
        this._syncDockButton();
      }
    );

    this.chart.toggleLayer('walls', this.state.walls);
    this.chart.toggleLayer('heatmap', this.state.heatmap);
    this.chart.toggleLayer('news', this.state.news);
    this.chart.toggleLayer('divergences', this.state.divergences);
    this.chart.toggleLayer('venues_cvd', this.state.venues_cvd);
    this.chart.toggleLayer('spot_cvd', this.state.spot_cvd);
    this.chart.toggleLayer('coinbase_premium', this.state.coinbase_premium);

    if (this.dom.toggleSpotCvd) this.dom.toggleSpotCvd.checked = this.state.spot_cvd;
    if (this.dom.toggleCoinbasePremium) this.dom.toggleCoinbasePremium.checked = this.state.coinbase_premium;
    if (this.dom.groupHeatmapVenue) {
      this.dom.groupHeatmapVenue.querySelectorAll('.btn-tab').forEach(b => {
        b.classList.toggle('active', b.getAttribute('data-venue') === this.state.heatmap_venue);
      });
    }
    this._syncDockButton();
  }

  _syncDockButton() {
    if (this.dom.btnTogglePanel && this.dom.sidePanel) {
      this.dom.btnTogglePanel.classList.toggle('active', !this.dom.sidePanel.classList.contains('collapsed'));
    }
  }

  _wireEvents() {
    this.dom.instSelect.addEventListener('change', (e) => {
      this.state.inst = e.target.value;
      this._syncHash();
      this.loadData();
    });

    this.dom.intervalGroup.querySelectorAll('.btn-tab').forEach(btn => {
      btn.addEventListener('click', () => {
        this.dom.intervalGroup.querySelectorAll('.btn-tab').forEach(b => b.classList.remove('active'));
        btn.classList.add('active');
        this.state.interval = btn.getAttribute('data-val');
        this._syncHash();
        this.loadData();
      });
    });

    if (this.dom.rangeGroup) {
      this.dom.rangeGroup.querySelectorAll('.btn-tab').forEach(btn => {
        btn.addEventListener('click', () => {
          this.dom.rangeGroup.querySelectorAll('.btn-tab').forEach(b => b.classList.remove('active'));
          btn.classList.add('active');
          this.state.range = btn.getAttribute('data-val');
          this._syncHash();
          this.loadData();
        });
      });
    }

    this.dom.toggleWalls.addEventListener('change', (e) => {
      this.state.walls = e.target.checked;
      this.chart.toggleLayer('walls', this.state.walls);
      this._syncHash();
    });

    this.dom.toggleHeatmap.addEventListener('change', (e) => {
      this.state.heatmap = e.target.checked;
      this.chart.toggleLayer('heatmap', this.state.heatmap);
      this._syncHash();
      if (this.state.heatmap) {
        this.loadData();
      }
    });

    this.dom.toggleNews.addEventListener('change', (e) => {
      this.state.news = e.target.checked;
      this.chart.toggleLayer('news', this.state.news);
      this._syncHash();
    });

    this.dom.toggleDivergences.addEventListener('change', (e) => {
      this.state.divergences = e.target.checked;
      this.chart.toggleLayer('divergences', this.state.divergences);
      this._syncHash();
    });

    this.dom.toggleVenuesCvd.addEventListener('change', (e) => {
      this.state.venues_cvd = e.target.checked;
      this.chart.toggleLayer('venues_cvd', this.state.venues_cvd);
      this._syncHash();
    });

    if (this.dom.toggleSpotCvd) {
      this.dom.toggleSpotCvd.addEventListener('change', (e) => {
        this.state.spot_cvd = e.target.checked;
        this.chart.toggleLayer('spot_cvd', this.state.spot_cvd);
        this._syncHash();
      });
    }

    if (this.dom.toggleCoinbasePremium) {
      this.dom.toggleCoinbasePremium.addEventListener('change', (e) => {
        this.state.coinbase_premium = e.target.checked;
        this.chart.toggleLayer('coinbase_premium', this.state.coinbase_premium);
        this._syncHash();
      });
    }

    if (this.dom.groupHeatmapVenue) {
      this.dom.groupHeatmapVenue.querySelectorAll('.btn-tab').forEach(btn => {
        btn.addEventListener('click', () => {
          this.dom.groupHeatmapVenue.querySelectorAll('.btn-tab').forEach(b => b.classList.remove('active'));
          btn.classList.add('active');
          this.state.heatmap_venue = btn.getAttribute('data-venue');
          this._syncHash();
          this.loadData();
        });
      });
    }

    if (this.dom.positioningBoxHeader) {
      this.dom.positioningBoxHeader.addEventListener('click', () => {
        if (this.dom.positioningContent) {
          this.dom.positioningContent.classList.toggle('collapsed');
          if (this.dom.posCollapseIcon) {
            this.dom.posCollapseIcon.textContent = this.dom.positioningContent.classList.contains('collapsed') ? '▸' : '▾';
          }
        }
      });
    }

    this.dom.toggleAutorefresh.addEventListener('change', (e) => {
      this.state.autorefresh = e.target.checked;
      this._syncHash();
      this._setupAutoRefresh();
    });

    this.dom.btnRefresh.addEventListener('click', () => {
      this.loadData();
    });

    this.dom.btnTogglePanel.addEventListener('click', (e) => {
      e.preventDefault();
      e.stopPropagation();
      this.dom.sidePanel.classList.toggle('collapsed');
      this._syncDockButton();
    });

    this.dom.btnCloseSidePanel.addEventListener('click', (e) => {
      e.preventDefault();
      e.stopPropagation();
      this.dom.sidePanel.classList.add('collapsed');
      this._syncDockButton();
    });
  }

  _wireShortcuts() {
    window.addEventListener('keydown', (e) => {
      if (e.target.tagName === 'INPUT' || e.target.tagName === 'SELECT' || e.target.tagName === 'BUTTON') return;
      if (e.repeat) return;

      const key = e.key.toUpperCase();
      if (key === '1') this._setInterval('1m');
      else if (key === '2') this._setInterval('5m');
      else if (key === '3') this._setInterval('15m');
      else if (key === '4') this._setInterval('1h');
      else if (key === '5') this._setInterval('4h');
      else if (key === 'R') {
        e.preventDefault();
        this.loadData();
      } else if (key === 'H') {
        this.dom.toggleHeatmap.checked = !this.dom.toggleHeatmap.checked;
        this.dom.toggleHeatmap.dispatchEvent(new Event('change'));
      } else if (key === 'W') {
        this.dom.toggleWalls.checked = !this.dom.toggleWalls.checked;
        this.dom.toggleWalls.dispatchEvent(new Event('change'));
      } else if (key === 'N') {
        e.preventDefault();
        this.dom.sidePanel.classList.toggle('collapsed');
        this._syncDockButton();
      }
    });
  }

  _setInterval(interval) {
    const btn = this.dom.intervalGroup.querySelector(`[data-val="${interval}"]`);
    if (btn) btn.click();
  }

  _setupAutoRefresh() {
    if (this.autoRefreshTimer) {
      clearInterval(this.autoRefreshTimer);
      this.autoRefreshTimer = null;
    }
    if (this.state.autorefresh) {
      this.autoRefreshTimer = setInterval(() => {
        this.loadData(true);
      }, 60000);
    }
  }

  async _bootstrap() {
    this._syncControlsWithState();
    try {
      const instData = await this.api.getInstruments();
      this._populateInstruments(instData);
    } catch (err) {
      this.showToast(`Błąd ładowania instrumentów: ${err.message}`, 'error');
    }
    await this.loadData();
    this._setupAutoRefresh();
  }

  _syncControlsWithState() {
    this.dom.toggleWalls.checked = this.state.walls;
    this.dom.toggleHeatmap.checked = this.state.heatmap;
    this.dom.toggleNews.checked = this.state.news;
    this.dom.toggleDivergences.checked = this.state.divergences;
    this.dom.toggleVenuesCvd.checked = this.state.venues_cvd;
    this.dom.toggleAutorefresh.checked = this.state.autorefresh;

    this.dom.intervalGroup.querySelectorAll('.btn-tab').forEach(btn => {
      btn.classList.toggle('active', btn.getAttribute('data-val') === this.state.interval);
    });

    if (this.dom.rangeGroup) {
      this.dom.rangeGroup.querySelectorAll('.btn-tab').forEach(btn => {
        btn.classList.toggle('active', btn.getAttribute('data-val') === this.state.range);
      });
    }
  }

  _populateInstruments(instData) {
    const sel = this.dom.instSelect;
    sel.innerHTML = '';

    const swaps = instData.swaps || ['BTC-USDT-SWAP', 'ETH-USDT-SWAP', 'SOL-USDT-SWAP'];
    const spot = instData.spot || ['BTC-USDC', 'ETH-USDC', 'SOL-USDC'];

    const swapGroup = document.createElement('optgroup');
    swapGroup.label = 'SWAPS (OKX + Binance + Bybit)';
    for (const s of swaps) {
      const opt = document.createElement('option');
      const base = s.split('-')[0];
      opt.value = base;
      opt.textContent = `${base} (Swaps Unified)`;
      swapGroup.appendChild(opt);
    }
    sel.appendChild(swapGroup);

    const spotGroup = document.createElement('optgroup');
    spotGroup.label = 'SPOT (OKX only)';
    for (const sp of spot) {
      const opt = document.createElement('option');
      opt.value = sp;
      opt.textContent = `${sp} [OKX only]`;
      spotGroup.appendChild(opt);
    }
    sel.appendChild(spotGroup);

    if (this.state.inst) {
      sel.value = this.state.inst;
    }
    if (!sel.value && sel.options.length > 0) {
      sel.value = sel.options[0].value;
      this.state.inst = sel.value;
    }
  }

  async loadData(isAuto = false) {
    const started = performance.now();
    this.dom.statusIndicator.className = 'status-indicator loading';

    const intervalMap = { '1m': 60, '5m': 300, '15m': 900, '1h': 3600, '4h': 14400 };
    this.intervalSeconds = intervalMap[this.state.interval] || 300;

    const params = {
      inst: this.state.inst,
      interval: this.state.interval,
      range: this.state.range,
      include_heatmap: this.state.heatmap,
      venue: this.state.heatmap_venue,
    };

    let barTimes = [];

    const { results, errors, aborted } = await this.api.loadAll(params, (key, val, err) => {
      if (err) {
        if (!isAuto) {
          this.showToast(`Endpoint ${key}: ${err.message}`, 'error');
        }
        return;
      }
      switch (key) {
        case 'bars':
          barTimes = (val.rows || []).map(r => r.time);
          this.chart.setBars(val.data, val.rows, !isAuto);
          if (val.data && val.data.meta && val.data.meta.latest_data_ms) {
            this.dom.dataClock.textContent = `Dane do: ${formatTimeUTC(Math.floor(val.data.meta.latest_data_ms / 1000))}`;
          }
          break;
        case 'liquidations':
          this.chart.setLiquidations(val.rows);
          break;
        case 'walls':
          this.chart.setWalls(val.rows);
          this.newsManager.setWallsSummary(val.rows, this.state.heatmap_venue);
          break;
        case 'news':
          this.newsManager.setData(val.rows, barTimes, this.intervalSeconds);
          this.chart.setNewsMarkers(this.newsManager.barMap);
          break;
        case 'divergences':
          this.chart.setDivergences(val.rows);
          break;
        case 'heatmap':
          this.chart.setHeatmap(val);
          break;
        case 'positioning':
          this._updatePositioning(val.rows);
          break;
      }
    });

    if (aborted) return;

    if (results.bars && results.news) {
      const times = (results.bars.rows || []).map(row => row.time);
      this.newsManager.setData(results.news.rows, times, this.intervalSeconds);
      this.chart.setNewsMarkers(this.newsManager.barMap);
    }
    if (results.positioning) {
      this._updatePositioning(results.positioning.rows);
    }

    const elapsed = Math.round(performance.now() - started);
    const hasFatal = errors.bars !== undefined;

    if (hasFatal) {
      this.dom.statusIndicator.className = 'status-indicator error';
      this.showToast(`Błąd ładowania świec: ${errors.bars.message}`, 'error');
    } else {
      this.dom.statusIndicator.className = 'status-indicator';
      const count = results.bars ? (results.bars.rows || []).length : 0;
      console.log(`[Dashboard] View refreshed (${this.state.inst} ${this.state.interval} ${this.state.range}) -> ${count} bars in ${elapsed} ms`);
    }
  }

  _updatePositioning(rows) {
    const resetBar = (barEl) => {
      if (barEl) barEl.style.width = '50%';
    };
    if (!rows || !rows.length) {
      if (this.dom.posOkx) this.dom.posOkx.textContent = '—';
      if (this.dom.posBinanceGlobal) this.dom.posBinanceGlobal.textContent = '—';
      if (this.dom.posBinanceTop) this.dom.posBinanceTop.textContent = '—';
      if (this.dom.posBybit) this.dom.posBybit.textContent = '—';
      resetBar(this.dom.posBarOkx);
      resetBar(this.dom.posBarBinanceGlobal);
      resetBar(this.dom.posBarBinanceTop);
      resetBar(this.dom.posBarBybit);
      return;
    }
    const latest = rows[rows.length - 1];
    const fmt = (v) => (v !== null && v !== undefined ? Number(v).toFixed(2) : '—');
    const fmtPct = (v) => (v !== null && v !== undefined ? `${(Number(v) * 100).toFixed(1)}%` : '—');
    const setRatioBar = (barEl, val) => {
      if (!barEl) return;
      if (val === null || val === undefined || Number(val) <= 0) {
        barEl.style.width = '50%';
        return;
      }
      const r = Number(val);
      const pct = Math.min(100, Math.max(0, (r / (1 + r)) * 100));
      barEl.style.width = `${pct.toFixed(1)}%`;
    };
    const setBuyBar = (barEl, val) => {
      if (!barEl) return;
      if (val === null || val === undefined) {
        barEl.style.width = '50%';
        return;
      }
      const pct = Math.min(100, Math.max(0, Number(val) * 100));
      barEl.style.width = `${pct.toFixed(1)}%`;
    };

    if (this.dom.posOkx) this.dom.posOkx.textContent = fmt(latest.okx_account_ratio);
    if (this.dom.posBinanceGlobal) this.dom.posBinanceGlobal.textContent = fmt(latest.binance_global_account_ratio);
    if (this.dom.posBinanceTop) this.dom.posBinanceTop.textContent = fmt(latest.binance_top_trader_position_ratio);
    if (this.dom.posBybit) this.dom.posBybit.textContent = fmtPct(latest.bybit_buy_ratio);

    setRatioBar(this.dom.posBarOkx, latest.okx_account_ratio);
    setRatioBar(this.dom.posBarBinanceGlobal, latest.binance_global_account_ratio);
    setRatioBar(this.dom.posBarBinanceTop, latest.binance_top_trader_position_ratio);
    setBuyBar(this.dom.posBarBybit, latest.bybit_buy_ratio);
  }

  showToast(message, type = 'info') {
    if (!this.dom.toastContainer) return;
    const toast = document.createElement('div');
    toast.className = `toast toast-${type}`;
    toast.innerHTML = `<span>${message}</span><button class="btn-icon">✕</button>`;

    const close = () => {
      if (toast.parentNode) {
        toast.parentNode.removeChild(toast);
      }
    };

    toast.querySelector('button').addEventListener('click', close);
    setTimeout(close, 6000);
    this.dom.toastContainer.appendChild(toast);
  }
}

document.addEventListener('DOMContentLoaded', () => {
  window.app = new App();
});
