import { formatUSD, formatDeltaUSD, formatBps, formatPercent, formatTimeUTC } from './format.js';
import { HeatmapPrimitive } from './primitives/heatmap.js';
import { WallsPrimitive } from './primitives/walls.js';
import { DivergencesPrimitive } from './primitives/divergences.js';
import { buildSeriesMarkers } from './news.js';
import { barAnchor } from './timecoord.js';

export class ChartController {
  constructor(containerElement, legendElement, tooltipElement, onNewsMarkerClick = null) {
    this.container = containerElement;
    this.legendElement = legendElement;
    this.tooltipElement = tooltipElement;
    this.onNewsMarkerClick = onNewsMarkerClick;

    this.chart = null;
    this.candleSeries = null;
    this.deltaSeries = null;
    this.cvdGlobalSeries = null;
    this.cvdOkxSeries = null;
    this.cvdBinanceSeries = null;
    this.cvdBybitSeries = null;
    this.liqShortSeries = null;
    this.liqLongSeries = null;
    this.oiSeries = null;

    this.heatmapPlugin = null;
    this.wallsPlugin = null;
    this.divergencesPlugin = null;
    this.markersPlugin = null;

    this.currentBars = [];
    this.currentBarsMap = new Map();
    this.currentLiqMap = new Map();
    this.latestBar = null;
    this.anchor = null;
    this._newsBarMap = null;

    this.showHeatmap = true;
    this.showWalls = true;
    this.showNews = true;
    this.showDivergences = true;
    this.showVenuesCvd = false;
    this.showSpotCvd = false;
    this.showCoinbasePremium = true;
    this._lastLegendBar = null;
    this._lastLegendLiq = null;
    this._lastWidth = 0;
    this._lastHeight = 0;

    this._initChart();
  }

  _initChart() {
    if (!window.LightweightCharts) {
      throw new Error('LightweightCharts library not loaded. Check vendor files.');
    }

    const { createChart, CandlestickSeries, LineSeries, HistogramSeries, CrosshairMode } = window.LightweightCharts;

    const width = this.container.clientWidth || 1200;
    const height = this.container.clientHeight || 750;

    this.chart = createChart(this.container, {
      width,
      height,
      layout: {
        background: { type: 'solid', color: '#06080d' },
        textColor: '#94a3b8',
        fontFamily: "'JetBrains Mono', 'SF Mono', 'Fira Code', Menlo, Consolas, monospace",
        fontSize: 11,
        panes: {
          separatorColor: '#1b2333',
          enableResize: true,
        },
      },
      grid: {
        vertLines: { color: '#0f141f', style: 1 },
        horzLines: { color: '#0f141f', style: 1 },
      },
      crosshair: {
        mode: CrosshairMode.Normal,
        vertLine: {
          color: '#f59e0b',
          width: 1,
          style: 2,
          labelBackgroundColor: '#1b2333',
        },
        horzLine: {
          color: '#f59e0b',
          width: 1,
          style: 2,
          labelBackgroundColor: '#1b2333',
        },
      },
      timeScale: {
        borderColor: '#1b2333',
        timeVisible: true,
        secondsVisible: false,
        rightOffset: 8,
        barSpacing: 8,
      },
      rightPriceScale: {
        borderColor: '#1b2333',
        scaleMargins: { top: 0.1, bottom: 0.1 },
      },
      leftPriceScale: {
        borderColor: '#1b2333',
        visible: false,
      },
    });

    this.candleSeries = this.chart.addSeries(CandlestickSeries, {
      upColor: '#10b981',
      downColor: '#f43f5e',
      borderVisible: true,
      borderUpColor: '#10b981',
      borderDownColor: '#f43f5e',
      wickUpColor: '#10b981',
      wickDownColor: '#f43f5e',
      priceFormat: { type: 'price', precision: 1, minMove: 0.1 },
    }, 0);

    this.deltaSeries = this.chart.addSeries(HistogramSeries, {
      priceFormat: { type: 'volume' },
      priceScaleId: 'right',
    }, 1);

    this.cvdGlobalSeries = this.chart.addSeries(LineSeries, {
      color: '#38bdf8',
      lineWidth: 2,
      priceFormat: { type: 'volume' },
      priceScaleId: 'right',
    }, 1);

    this.cvdOkxSeries = this.chart.addSeries(LineSeries, {
      color: '#38bdf8',
      lineStyle: 2,
      lineWidth: 1,
      visible: false,
      priceScaleId: 'right',
    }, 1);

    this.cvdBinanceSeries = this.chart.addSeries(LineSeries, {
      color: '#f0b90b',
      lineWidth: 1,
      visible: false,
      priceScaleId: 'right',
    }, 1);

    this.cvdBybitSeries = this.chart.addSeries(LineSeries, {
      color: '#ff7a00',
      lineWidth: 1,
      visible: false,
      priceScaleId: 'right',
    }, 1);

    this.cvdSpotBinanceSeries = this.chart.addSeries(LineSeries, {
      color: '#f0b90b',
      lineStyle: 2,
      lineWidth: 1,
      visible: false,
      priceScaleId: 'right',
    }, 1);

    this.cvdSpotCoinbaseSeries = this.chart.addSeries(LineSeries, {
      color: '#0052ff',
      lineStyle: 2,
      lineWidth: 1,
      visible: false,
      priceScaleId: 'right',
    }, 1);

    this.liqShortSeries = this.chart.addSeries(HistogramSeries, {
      color: '#10b981',
      priceFormat: { type: 'volume' },
      priceScaleId: 'right',
    }, 2);

    this.liqLongSeries = this.chart.addSeries(HistogramSeries, {
      color: '#f43f5e',
      priceFormat: { type: 'volume' },
      priceScaleId: 'right',
    }, 2);

    this.oiSeries = this.chart.addSeries(LineSeries, {
      color: '#22d3ee',
      lineWidth: 2,
      priceScaleId: 'left',
      priceFormat: { type: 'volume' },
    }, 2);

    this.coinbasePremiumSeries = this.chart.addSeries(LineSeries, {
      color: '#a855f7',
      lineWidth: 1,
      visible: true,
      priceScaleId: '',
    }, 2);

    const leftScalePane2 = this.chart.priceScale('left', 2);
    if (leftScalePane2 && leftScalePane2.applyOptions) {
      leftScalePane2.applyOptions({
        visible: true,
        borderColor: '#1b2333',
        scaleMargins: { top: 0.15, bottom: 0.15 },
      });
    }

    this._applyPaneHeights();

    this.heatmapPlugin = new HeatmapPrimitive();
    this.candleSeries.attachPrimitive(this.heatmapPlugin);

    this.wallsPlugin = new WallsPrimitive(this.tooltipElement);
    this.candleSeries.attachPrimitive(this.wallsPlugin);

    this.divergencesPlugin = new DivergencesPrimitive(this.tooltipElement);
    this.candleSeries.attachPrimitive(this.divergencesPlugin);

    this._setupCrosshair();
    this._setupNewsClick();
    this._setupResizeObserver();
  }

  _applyPaneHeights() {
    const panes = this.chart.panes ? this.chart.panes() : [];
    const factors = [54, 22, 24];
    panes.slice(0, 3).forEach((pane, i) => pane.setStretchFactor(factors[i]));
  }

  _setupResizeObserver() {
    const ro = new ResizeObserver(entries => {
      if (!entries || entries.length === 0) return;
      const { width, height } = entries[0].contentRect;
      const w = Math.round(width);
      const h = Math.round(height);
      if (w > 0 && h > 0 && (w !== this._lastWidth || h !== this._lastHeight)) {
        this._lastWidth = w;
        this._lastHeight = h;
        this.chart.applyOptions({ width: w, height: h });
      }
    });
    ro.observe(this.container);
  }

  _setupCrosshair() {
    this.chart.subscribeCrosshairMove(param => {
      const targetBar = (param && param.time)
        ? (this.currentBarsMap.get(typeof param.time === 'object' ? param.time.timestamp : param.time) || this.latestBar)
        : this.latestBar;
      const targetLiq = (param && param.time && targetBar)
        ? (this.currentLiqMap.get(targetBar.time) || null)
        : (this.latestBar ? (this.currentLiqMap.get(this.latestBar.time) || null) : null);

      if (targetBar === this._lastLegendBar && targetLiq === this._lastLegendLiq) {
        return;
      }
      this._lastLegendBar = targetBar;
      this._lastLegendLiq = targetLiq;
      this._renderLegend(targetBar, targetLiq);
    });
  }

  _setupNewsClick() {
    this.chart.subscribeClick(param => {
      if (!this.showNews || !this.onNewsMarkerClick || !param || param.time == null) return;
      const t = typeof param.time === 'object' ? param.time.timestamp : param.time;
      const items = this._newsBarMap && this._newsBarMap.get(t);
      if (items && items.length) this.onNewsMarkerClick(t);
    });
  }

  _renderLegend(bar, liq = null) {
    if (!this.legendElement) return;
    if (!bar) {
      this.legendElement.innerHTML = '<span class="text-muted">Brak danych dla wybranego punktu</span>';
      return;
    }

    const o = formatUSD(bar.open);
    const h = formatUSD(bar.high);
    const l = formatUSD(bar.low);
    const c = formatUSD(bar.close);
    const vol = formatUSD(bar.volume_usd);
    const delta = formatDeltaUSD(bar.delta_usd);
    const cvd = formatDeltaUSD(bar.cvd_usd);
    const leader = bar.leader ? `<span class="badge badge-leader">${bar.leader.toUpperCase()}</span>` : '';
    const oi = formatUSD(bar.oi_usd);
    const funding = bar.funding_rate_oiw !== null && bar.funding_rate_oiw !== undefined
      ? formatBps(bar.funding_rate_oiw * 1e4)
      : '—';

    const longLiq = liq ? formatUSD(liq.liq_long_usd) : '—';
    const shortLiq = liq ? formatUSD(liq.liq_short_usd) : '—';

    const isClosed = bar.closed !== false;
    const closedBadge = !isClosed ? '<span class="badge badge-warn">UNCLOSED</span>' : '';
    const dataOkBadge = bar.data_ok === false ? '<span class="badge badge-warn">PARTIAL</span>' : '';

    const cbBadge = (bar.coinbase_premium_bps !== null && bar.coinbase_premium_bps !== undefined && this.showCoinbasePremium !== false)
      ? `<span class="badge badge-cb ${bar.coinbase_premium_bps >= 0 ? 'badge-cb-pos' : 'badge-cb-neg'}" title="Coinbase Spot VWAP vs OKX Index">CB ${bar.coinbase_premium_bps >= 0 ? '+' : ''}${bar.coinbase_premium_bps.toFixed(1)} bps</span>`
      : '';
    const spotCvdItem = (bar.spot_cvd_usd !== null && bar.spot_cvd_usd !== undefined && this.showSpotCvd)
      ? `<span class="kpi-label">SPOT CVD</span><strong class="${bar.spot_cvd_usd >= 0 ? 'text-green' : 'text-red'}">${formatDeltaUSD(bar.spot_cvd_usd)}</strong>`
      : '';

    this.legendElement.innerHTML = `
      <div class="legend-row">
        <div class="kpi-cell">
          <span class="legend-time">${formatTimeUTC(bar.time, true)}</span>
          ${closedBadge}
          ${dataOkBadge}
        </div>
        <div class="kpi-cell">
          <span class="kpi-label">O</span><strong>${o}</strong>
          <span class="kpi-label">H</span><strong>${h}</strong>
          <span class="kpi-label">L</span><strong>${l}</strong>
          <span class="kpi-label">C</span><strong>${c}</strong>
        </div>
        <div class="kpi-cell">
          <span class="kpi-label">VOL</span><strong>${vol}</strong>
          <span class="kpi-label">Δ</span><strong class="${bar.delta_usd >= 0 ? 'text-green' : 'text-red'}">${delta}</strong>
        </div>
        <div class="kpi-cell">
          <span class="kpi-label">GLOBAL CVD</span><strong class="${bar.cvd_usd >= 0 ? 'text-green' : 'text-red'}">${cvd}</strong>
          ${spotCvdItem}
          ${leader}
        </div>
        <div class="kpi-cell">
          <span class="kpi-label">OI</span><strong>${oi}</strong>
          <span class="kpi-label">FUND</span><strong>${funding}</strong>
        </div>
        <div class="kpi-cell">
          ${cbBadge}
          <span class="kpi-label">LIQ L/S</span>
          <strong class="text-red">${longLiq}</strong>
          <span class="text-muted">/</span>
          <strong class="text-green">${shortLiq}</strong>
        </div>
      </div>
    `;
  }

  _updatePaneLegends() {
    const p1 = document.getElementById('pane-1-legend');
    if (p1) {
      let html = `
        <span class="pane-dot" style="background:#38bdf8;"></span><span>Global CVD</span>
        <span class="pane-dot" style="background:#10b981;"></span><span>+Delta</span>
        <span class="pane-dot" style="background:#f43f5e;"></span><span>-Delta</span>
      `;
      if (this.showVenuesCvd) {
        html += `
          <span class="pane-dot" style="background:#38bdf8;"></span><span>OKX</span>
          <span class="pane-dot" style="background:#f0b90b;"></span><span>BIN</span>
          <span class="pane-dot" style="background:#ff7a00;"></span><span>BYB</span>
        `;
      }
      if (this.showSpotCvd) {
        html += `
          <span class="pane-dot" style="background:#f0b90b;"></span><span>Spot BIN</span>
          <span class="pane-dot" style="background:#0052ff;"></span><span>Spot CB</span>
        `;
      }
      p1.innerHTML = html;
    }

    const p2 = document.getElementById('pane-2-legend');
    if (p2) {
      let html = `<span class="pane-dot" style="background:#22d3ee;"></span><span>Open Interest</span>`;
      if (this.showCoinbasePremium) {
        html += `<span class="pane-dot" style="background:#a855f7;"></span><span>CB Premia</span>`;
      }
      html += `
        <span class="pane-dot" style="background:#10b981;"></span><span>Short Liq</span>
        <span class="pane-dot" style="background:#f43f5e;"></span><span>Long Liq</span>
      `;
      p2.innerHTML = html;
    }
  }

  setBars(barsData, rows, resetViewport = true) {
    this.currentBars = rows || [];
    this.currentBarsMap.clear();

    const candlePoints = [];
    const deltaPoints = [];
    const cvdGlobalPoints = [];
    const cvdOkxPoints = [];
    const cvdBinancePoints = [];
    const cvdBybitPoints = [];
    const cvdSpotBinancePoints = [];
    const cvdSpotCoinbasePoints = [];
    const coinbasePremiumPoints = [];

    for (let i = 0; i < this.currentBars.length; i++) {
      const b = this.currentBars[i];
      const t = b.time;
      this.currentBarsMap.set(t, b);

      if (b.open !== null && b.open !== undefined) {
        let upCol = '#10b981';
        let downCol = '#f43f5e';
        let wickCol = b.close >= b.open ? '#10b981' : '#f43f5e';
        let borderCol = wickCol;

        if (b.closed === false) {
          upCol = 'rgba(16, 185, 129, 0.45)';
          downCol = 'rgba(244, 63, 94, 0.45)';
          wickCol = 'rgba(148, 163, 184, 0.7)';
        }

        if (b.data_ok === false) {
          wickCol = '#64748b';
        }

        candlePoints.push({
          time: t,
          open: b.open,
          high: b.high,
          low: b.low,
          close: b.close,
          color: b.close >= b.open ? upCol : downCol,
          borderColor: borderCol,
          wickColor: wickCol,
        });
      } else {
        candlePoints.push({ time: t });
      }

      if (b.delta_usd !== null && b.delta_usd !== undefined) {
        deltaPoints.push({
          time: t,
          value: b.delta_usd,
          color: b.delta_usd >= 0 ? 'rgba(16, 185, 129, 0.38)' : 'rgba(244, 63, 94, 0.38)',
        });
      }

      if (b.cvd_usd !== null && b.cvd_usd !== undefined) {
        cvdGlobalPoints.push({ time: t, value: b.cvd_usd });
      }
      if (b.cvd_usd_okx !== null && b.cvd_usd_okx !== undefined) {
        cvdOkxPoints.push({ time: t, value: b.cvd_usd_okx });
      }
      if (b.cvd_usd_binance !== null && b.cvd_usd_binance !== undefined) {
        cvdBinancePoints.push({ time: t, value: b.cvd_usd_binance });
      }
      if (b.cvd_usd_bybit !== null && b.cvd_usd_bybit !== undefined) {
        cvdBybitPoints.push({ time: t, value: b.cvd_usd_bybit });
      }
      if (b.spot_cvd_usd_binance !== null && b.spot_cvd_usd_binance !== undefined) {
        cvdSpotBinancePoints.push({ time: t, value: b.spot_cvd_usd_binance });
      }
      if (b.spot_cvd_usd_coinbase !== null && b.spot_cvd_usd_coinbase !== undefined) {
        cvdSpotCoinbasePoints.push({ time: t, value: b.spot_cvd_usd_coinbase });
      }
      if (b.coinbase_premium_bps !== null && b.coinbase_premium_bps !== undefined) {
        coinbasePremiumPoints.push({ time: t, value: b.coinbase_premium_bps });
      }
    }

    this.anchor = barAnchor(this.currentBars);
    this.heatmapPlugin.setAnchor(this.anchor);
    this.wallsPlugin.setAnchor(this.anchor);
    this.divergencesPlugin.setAnchor(this.anchor);
    this.candleSeries.setData(candlePoints);
    this.deltaSeries.setData(deltaPoints);
    this.cvdGlobalSeries.setData(cvdGlobalPoints);
    this.cvdOkxSeries.setData(cvdOkxPoints);
    this.cvdBinanceSeries.setData(cvdBinancePoints);
    this.cvdBybitSeries.setData(cvdBybitPoints);
    this.cvdSpotBinanceSeries.setData(cvdSpotBinancePoints);
    this.cvdSpotCoinbaseSeries.setData(cvdSpotCoinbasePoints);
    this.coinbasePremiumSeries.setData(coinbasePremiumPoints);

    if (resetViewport && this.currentBars.length > 0) {
      const total = this.currentBars.length;
      const defaultVisible = Math.min(total, 150);
      this.chart.timeScale().setVisibleLogicalRange({
        from: Math.max(0, total - defaultVisible),
        to: total + 4,
      });
    }

    this._lastLegendBar = null;
    if (this.currentBars.length > 0) {
      this.latestBar = this.currentBars[this.currentBars.length - 1];
      this._renderLegend(this.latestBar);
    }
  }

  setLiquidations(rows) {
    this.currentLiqMap.clear();
    this._lastLegendBar = null;
    const shortPoints = [];
    const longPoints = [];
    const oiPoints = [];

    const list = rows || [];
    for (let i = 0; i < list.length; i++) {
      const item = list[i];
      const t = item.time;
      this.currentLiqMap.set(t, item);

      if (item.liq_short_usd > 0) {
        shortPoints.push({ time: t, value: item.liq_short_usd, color: '#10b981' });
      } else {
        shortPoints.push({ time: t, value: 0 });
      }

      if (item.liq_long_usd > 0) {
        longPoints.push({ time: t, value: -Math.abs(item.liq_long_usd), color: '#f43f5e' });
      } else {
        longPoints.push({ time: t, value: 0 });
      }
    }

    for (let i = 0; i < this.currentBars.length; i++) {
      const b = this.currentBars[i];
      if (b.oi_usd !== null && b.oi_usd !== undefined) {
        oiPoints.push({ time: b.time, value: b.oi_usd });
      }
    }

    this.liqShortSeries.setData(shortPoints);
    this.liqLongSeries.setData(longPoints);
    this.oiSeries.setData(oiPoints);
  }

  setWalls(rows) {
    if (this.wallsPlugin) {
      this.wallsPlugin.setWalls(rows);
    }
  }

  setHeatmap(heatmapData) {
    if (this.heatmapPlugin) {
      this.heatmapPlugin.setData(heatmapData);
    }
  }

  setDivergences(rows) {
    if (this.divergencesPlugin) {
      this.divergencesPlugin.setDivergences(rows);
    }
  }

  setNewsMarkers(barMap) {
    this._newsBarMap = barMap || null;
    const markers = this.showNews ? buildSeriesMarkers(barMap) : [];
    if (!this.markersPlugin) {
      if (window.LightweightCharts.createSeriesMarkers) {
        this.markersPlugin = window.LightweightCharts.createSeriesMarkers(this.candleSeries, markers);
      }
    } else {
      this.markersPlugin.setMarkers(markers);
    }
  }

  toggleLayer(layerName, enabled) {
    switch (layerName) {
      case 'walls':
        this.showWalls = enabled;
        if (this.wallsPlugin) this.wallsPlugin.setVisible(enabled);
        break;
      case 'heatmap':
        this.showHeatmap = enabled;
        if (this.heatmapPlugin) this.heatmapPlugin.setVisible(enabled);
        break;
      case 'news':
        this.showNews = enabled;
        if (this.markersPlugin) {
          this.markersPlugin.setMarkers(enabled ? buildSeriesMarkers(this._newsBarMap) : []);
        }
        break;
      case 'divergences':
        this.showDivergences = enabled;
        if (this.divergencesPlugin) this.divergencesPlugin.setVisible(enabled);
        break;
      case 'venues_cvd':
        this.showVenuesCvd = enabled;
        this.cvdOkxSeries.applyOptions({ visible: enabled });
        this.cvdBinanceSeries.applyOptions({ visible: enabled });
        this.cvdBybitSeries.applyOptions({ visible: enabled });
        this._updatePaneLegends();
        break;
      case 'spot_cvd':
        this.showSpotCvd = enabled;
        this.cvdSpotBinanceSeries.applyOptions({ visible: enabled });
        this.cvdSpotCoinbaseSeries.applyOptions({ visible: enabled });
        this._updatePaneLegends();
        this._lastLegendBar = null;
        if (this.currentBars && this.currentBars.length) {
          const last = this.currentBars[this.currentBars.length - 1];
          this._renderLegend(last, this.currentLiqMap.get(last.time));
        }
        break;
      case 'coinbase_premium':
        this.showCoinbasePremium = enabled;
        this.coinbasePremiumSeries.applyOptions({ visible: enabled });
        this._updatePaneLegends();
        this._lastLegendBar = null;
        if (this.currentBars && this.currentBars.length) {
          const last = this.currentBars[this.currentBars.length - 1];
          this._renderLegend(last, this.currentLiqMap.get(last.time));
        }
        break;
    }
  }

  scrollToTime(epochSec) {
    if (!this.chart || !epochSec) return;
    if (!this.anchor) return;
    const timeScale = this.chart.timeScale();
    const range = timeScale.getVisibleLogicalRange();
    const half = range ? (range.to - range.from) / 2 : 60;
    const center = (epochSec - this.anchor.first) / this.anchor.step;
    timeScale.setVisibleLogicalRange({ from: center - half, to: center + half });
  }
}
