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
        background: { type: 'solid', color: '#0b0e11' },
        textColor: '#c9d1d9',
        fontFamily: "'JetBrains Mono', -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, monospace",
        fontSize: 11,
        panes: {
          separatorColor: '#1e242c',
          enableResize: true,
        },
      },
      grid: {
        vertLines: { color: '#161b22', style: 1 },
        horzLines: { color: '#161b22', style: 1 },
      },
      crosshair: {
        mode: CrosshairMode.Normal,
        vertLine: {
          color: '#4c9aff',
          width: 1,
          style: 2,
          labelBackgroundColor: '#1e242c',
        },
        horzLine: {
          color: '#4c9aff',
          width: 1,
          style: 2,
          labelBackgroundColor: '#1e242c',
        },
      },
      timeScale: {
        borderColor: '#1e242c',
        timeVisible: true,
        secondsVisible: false,
        rightOffset: 8,
        barSpacing: 8,
      },
      rightPriceScale: {
        borderColor: '#1e242c',
        scaleMargins: { top: 0.1, bottom: 0.1 },
      },
      leftPriceScale: {
        borderColor: '#1e242c',
        visible: false,
      },
    });

    this.candleSeries = this.chart.addSeries(CandlestickSeries, {
      upColor: '#26a69a',
      downColor: '#ef5350',
      borderVisible: true,
      borderUpColor: '#26a69a',
      borderDownColor: '#ef5350',
      wickUpColor: '#26a69a',
      wickDownColor: '#ef5350',
      priceFormat: { type: 'price', precision: 1, minMove: 0.1 },
    }, 0);

    this.deltaSeries = this.chart.addSeries(HistogramSeries, {
      priceFormat: { type: 'volume' },
      priceScaleId: 'right',
    }, 1);

    this.cvdGlobalSeries = this.chart.addSeries(LineSeries, {
      color: '#4c9aff',
      lineWidth: 2,
      priceFormat: { type: 'volume' },
      priceScaleId: 'right',
    }, 1);

    this.cvdOkxSeries = this.chart.addSeries(LineSeries, {
      color: '#4c9aff',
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
      color: '#26a69a',
      priceFormat: { type: 'volume' },
      priceScaleId: 'right',
    }, 2);

    this.liqLongSeries = this.chart.addSeries(HistogramSeries, {
      color: '#ef5350',
      priceFormat: { type: 'volume' },
      priceScaleId: 'right',
    }, 2);

    this.oiSeries = this.chart.addSeries(LineSeries, {
      color: '#00e5ff',
      lineWidth: 2,
      priceScaleId: 'left',
      priceFormat: { type: 'volume' },
    }, 2);

    this.coinbasePremiumSeries = this.chart.addSeries(LineSeries, {
      color: '#ba68c8',
      lineWidth: 1,
      visible: true,
      priceScaleId: '',
    }, 2);

    const leftScalePane2 = this.chart.priceScale('left', 2);
    if (leftScalePane2 && leftScalePane2.applyOptions) {
      leftScalePane2.applyOptions({
        visible: true,
        borderColor: '#1e242c',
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
      if (width > 0 && height > 0) {
        this.chart.applyOptions({ width, height });
      }
    });
    ro.observe(this.container);
  }

  _setupCrosshair() {
    this.chart.subscribeCrosshairMove(param => {
      if (!param || !param.time) {
        this._renderLegend(this.latestBar);
        return;
      }
      const t = typeof param.time === 'object' ? param.time.timestamp : param.time;
      const bar = this.currentBarsMap.get(t);
      const liq = this.currentLiqMap.get(t);
      this._renderLegend(bar || this.latestBar, liq);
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
    const dataOkBadge = bar.data_ok === false ? '<span class="badge badge-warn">PARTIAL DATA</span>' : '';

    const cbBadge = (bar.coinbase_premium_bps !== null && bar.coinbase_premium_bps !== undefined && this.showCoinbasePremium !== false)
      ? `<span class="badge badge-cb ${bar.coinbase_premium_bps >= 0 ? 'badge-cb-pos' : 'badge-cb-neg'}" title="Coinbase Spot VWAP vs OKX Index">CB: ${bar.coinbase_premium_bps >= 0 ? '+' : ''}${bar.coinbase_premium_bps.toFixed(1)} bps</span>`
      : '';
    const spotCvdItem = (bar.spot_cvd_usd !== null && bar.spot_cvd_usd !== undefined && this.showSpotCvd)
      ? `<span class="legend-item">Spot CVD: <strong class="${bar.spot_cvd_usd >= 0 ? 'text-green' : 'text-red'}">${formatDeltaUSD(bar.spot_cvd_usd)}</strong></span>`
      : '';

    this.legendElement.innerHTML = `
      <div class="legend-row">
        <span class="legend-time">${formatTimeUTC(bar.time, true)}</span>
        ${closedBadge}
        ${dataOkBadge}
        <span class="legend-item">O: <strong>${o}</strong></span>
        <span class="legend-item">H: <strong>${h}</strong></span>
        <span class="legend-item">L: <strong>${l}</strong></span>
        <span class="legend-item">C: <strong>${c}</strong></span>
        <span class="legend-item">Vol: <strong>${vol}</strong></span>
        <span class="legend-item">Delta: <strong class="${bar.delta_usd >= 0 ? 'text-green' : 'text-red'}">${delta}</strong></span>
        <span class="legend-item">Global CVD: <strong class="${bar.cvd_usd >= 0 ? 'text-green' : 'text-red'}">${cvd}</strong></span>
        ${spotCvdItem}
        ${leader}
        <span class="legend-item">OI: <strong>${oi}</strong></span>
        <span class="legend-item">Funding: <strong>${funding}</strong></span>
        ${cbBadge}
        <span class="legend-item">Liq L/S: <strong class="text-red">${longLiq}</strong> / <strong class="text-green">${shortLiq}</strong></span>
      </div>
    `;
  }

  setBars(barsData, rows) {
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
        let upCol = '#26a69a';
        let downCol = '#ef5350';
        let wickCol = b.close >= b.open ? '#26a69a' : '#ef5350';
        let borderCol = wickCol;

        if (b.closed === false) {
          upCol = 'rgba(38, 166, 154, 0.45)';
          downCol = 'rgba(239, 83, 80, 0.45)';
          wickCol = 'rgba(120, 144, 156, 0.7)';
        }

        if (b.data_ok === false) {
          wickCol = '#607d8b';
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
          color: b.delta_usd >= 0 ? 'rgba(38, 166, 154, 0.4)' : 'rgba(239, 83, 80, 0.4)',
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
    this.candleSeries.setData(candlePoints);
    this.deltaSeries.setData(deltaPoints);
    this.cvdGlobalSeries.setData(cvdGlobalPoints);
    this.cvdOkxSeries.setData(cvdOkxPoints);
    this.cvdBinanceSeries.setData(cvdBinancePoints);
    this.cvdBybitSeries.setData(cvdBybitPoints);
    this.cvdSpotBinanceSeries.setData(cvdSpotBinancePoints);
    this.cvdSpotCoinbaseSeries.setData(cvdSpotCoinbasePoints);
    this.coinbasePremiumSeries.setData(coinbasePremiumPoints);

    if (this.currentBars.length > 0) {
      this.latestBar = this.currentBars[this.currentBars.length - 1];
      this._renderLegend(this.latestBar);
    }
  }

  setLiquidations(rows) {
    this.currentLiqMap.clear();
    const shortPoints = [];
    const longPoints = [];
    const oiPoints = [];

    const list = rows || [];
    for (let i = 0; i < list.length; i++) {
      const item = list[i];
      const t = item.time;
      this.currentLiqMap.set(t, item);

      if (item.liq_short_usd > 0) {
        shortPoints.push({ time: t, value: item.liq_short_usd, color: '#26a69a' });
      } else {
        shortPoints.push({ time: t, value: 0 });
      }

      if (item.liq_long_usd > 0) {
        longPoints.push({ time: t, value: -Math.abs(item.liq_long_usd), color: '#ef5350' });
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
        break;
      case 'spot_cvd':
        this.showSpotCvd = enabled;
        this.cvdSpotBinanceSeries.applyOptions({ visible: enabled });
        this.cvdSpotCoinbaseSeries.applyOptions({ visible: enabled });
        if (this.currentBars && this.currentBars.length) {
          const last = this.currentBars[this.currentBars.length - 1];
          this._renderLegend(last, this.currentLiqMap.get(last.time));
        }
        break;
      case 'coinbase_premium':
        this.showCoinbasePremium = enabled;
        this.coinbasePremiumSeries.applyOptions({ visible: enabled });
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
