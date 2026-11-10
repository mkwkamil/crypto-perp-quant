import { timeToX } from '../timecoord.js';

class HeatmapPaneRenderer {
  constructor(cells) {
    this._cells = cells || [];
  }

  draw(target) {
    if (!this._cells || this._cells.length === 0) return;

    target.useBitmapCoordinateSpace(scope => {
      const ctx = scope.context;
      const hRatio = scope.horizontalPixelRatio;
      const vRatio = scope.verticalPixelRatio;

      for (let i = 0; i < this._cells.length; i++) {
        const c = this._cells[i];
        ctx.fillStyle = c.color;
        const x = Math.round(c.x * hRatio);
        const y = Math.round(c.y * vRatio);
        const w = Math.max(1, Math.round(c.w * hRatio));
        const h = Math.max(1, Math.round(c.h * vRatio));
        ctx.fillRect(x, y, w, h);
      }
    });
  }
}

class HeatmapPaneView {
  constructor(source) {
    this._source = source;
    this._cells = [];
  }

  zOrder() {
    return 'bottom';
  }

  update() {
    const chart = this._source.chart;
    const series = this._source.series;
    const data = this._source.data;

    this._cells = [];
    if (!chart || !series || !data || !data.axes) return;

    const timeScale = chart.timeScale();
    const visibleRange = timeScale.getVisibleRange();
    const axes = data.axes;
    const tStart = axes.time_start;
    const tStep = axes.time_step;
    const pMin = axes.price_min;
    const pStep = axes.price_step;

    if (!tStart || !tStep || !pStep) return;

    const visFrom = visibleRange ? visibleRange.from : -Infinity;
    const visTo = visibleRange ? visibleRange.to : Infinity;

    const allUsd = [];
    if (data.bids && Array.isArray(data.bids.usd)) {
      for (let i = 0; i < data.bids.usd.length; i += 2) allUsd.push(data.bids.usd[i]);
    }
    if (data.asks && Array.isArray(data.asks.usd)) {
      for (let i = 0; i < data.asks.usd.length; i += 2) allUsd.push(data.asks.usd[i]);
    }

    allUsd.sort((a, b) => a - b);
    const p95Idx = Math.floor(allUsd.length * 0.95);
    const p95Usd = allUsd.length > 0 ? (allUsd[p95Idx] || allUsd[allUsd.length - 1]) : 1e6;
    const logMax = Math.max(1, Math.log10(Math.max(10, p95Usd)));

    const processSide = (sideData, r, g, b) => {
      if (!sideData || !Array.isArray(sideData.t_idx)) return;
      const tIndices = sideData.t_idx;
      const pIndices = sideData.p_idx;
      const usdList = sideData.usd;
      const count = tIndices.length;

      for (let i = 0; i < count; i++) {
        const tIdx = tIndices[i];
        const pIdx = pIndices[i];
        const usd = usdList[i];

        const t0 = tStart + tIdx * tStep;
        const t1 = t0 + tStep;

        if (t1 < visFrom || t0 > visTo) continue;

        const p0 = pMin + pIdx * pStep;
        const p1 = p0 + pStep;

        const x0 = timeToX(timeScale, this._source.anchor, t0);
        const x1 = timeToX(timeScale, this._source.anchor, t1);

        if (x0 === null || x1 === null) continue;

        const y0 = series.priceToCoordinate(p0);
        const y1 = series.priceToCoordinate(p1);

        if (y0 === null && y1 === null) continue;

        const minX = Math.min(x0, x1);
        const cellW = Math.max(1, Math.abs(x1 - x0));

        const yTop = y1 !== null ? y1 : (y0 - 4);
        const yBottom = y0 !== null ? y0 : (y1 + 4);
        const minY = Math.min(yTop, yBottom);
        const cellH = Math.max(1, Math.abs(yBottom - yTop));

        const logVal = Math.log10(Math.max(1, usd));
        const norm = Math.min(1.0, Math.max(0.05, logVal / logMax));
        const alpha = Math.min(0.34, (0.04 + norm * 0.30)).toFixed(3);

        this._cells.push({
          x: minX,
          y: minY,
          w: cellW,
          h: cellH,
          color: `rgba(${r}, ${g}, ${b}, ${alpha})`,
        });
      }
    };

    processSide(data.bids, 38, 166, 154);
    processSide(data.asks, 239, 83, 80);
  }

  renderer() {
    return new HeatmapPaneRenderer(this._cells);
  }
}

export class HeatmapPrimitive {
  constructor() {
    this.chart = null;
    this.series = null;
    this.data = null;
    this.anchor = null;
    this.visible = true;
    this._paneView = new HeatmapPaneView(this);
    this._requestUpdate = null;
  }

  setData(data) {
    this.data = data;
    this.requestUpdate();
  }

  setAnchor(anchor) {
    this.anchor = anchor;
    this.requestUpdate();
  }

  setVisible(visible) {
    this.visible = visible;
    this.requestUpdate();
  }

  requestUpdate() {
    if (this._requestUpdate) {
      this._requestUpdate();
    }
  }

  attached(param) {
    this.chart = param.chart;
    this.series = param.series;
    this._requestUpdate = param.requestUpdate;
  }

  detached() {
    this.chart = null;
    this.series = null;
    this._requestUpdate = null;
  }

  updateAllViews() {
    if (!this.visible) {
      this._paneView._cells = [];
      return;
    }
    this._paneView.update();
  }

  paneViews() {
    return [this._paneView];
  }
}
