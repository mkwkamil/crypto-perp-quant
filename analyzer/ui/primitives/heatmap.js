import { timeToX } from '../timecoord.js';

const BUCKET_COUNT = 16;
const BID_COLORS = Array.from({ length: BUCKET_COUNT }, (_, i) => {
  const alpha = (0.05 + (i / (BUCKET_COUNT - 1)) * 0.29).toFixed(3);
  return `rgba(16, 185, 129, ${alpha})`;
});
const ASK_COLORS = Array.from({ length: BUCKET_COUNT }, (_, i) => {
  const alpha = (0.05 + (i / (BUCKET_COUNT - 1)) * 0.29).toFixed(3);
  return `rgba(244, 63, 94, ${alpha})`;
});

class HeatmapPaneRenderer {
  constructor(payload) {
    this._payload = payload || null;
  }

  draw(target) {
    const payload = this._payload;
    if (!payload || !payload.buckets || payload.buckets.length === 0) return;

    const { buckets, xCoords, yCoords, tIdxMin, tIdxMax } = payload;

    target.useBitmapCoordinateSpace(scope => {
      const ctx = scope.context;
      const hRatio = scope.horizontalPixelRatio;
      const vRatio = scope.verticalPixelRatio;

      for (let b = 0; b < buckets.length; b++) {
        const bucket = buckets[b];
        const tArr = bucket.tIdx;
        const pArr = bucket.pIdx;
        const count = bucket.count;
        if (count === 0) continue;

        ctx.fillStyle = bucket.color;
        ctx.beginPath();
        let hasRect = false;

        for (let i = 0; i < count; i++) {
          const t = tArr[i];
          if (t < tIdxMin || t >= tIdxMax) continue;

          const p = pArr[i];
          const x0 = xCoords[t];
          const x1 = xCoords[t + 1];
          if (Number.isNaN(x0) || Number.isNaN(x1)) continue;

          const y0 = yCoords[p];
          const y1 = yCoords[p + 1];
          if (Number.isNaN(y0) && Number.isNaN(y1)) continue;

          const minX = x0 < x1 ? x0 : x1;
          const cellW = x0 < x1 ? (x1 - x0) : (x0 - x1);
          const yTop = !Number.isNaN(y1) ? y1 : (y0 - 4);
          const yBot = !Number.isNaN(y0) ? y0 : (y1 + 4);
          const minY = yTop < yBot ? yTop : yBot;
          const cellH = yTop < yBot ? (yBot - yTop) : (yTop - yBot);

          const rx = Math.round(minX * hRatio);
          const ry = Math.round(minY * vRatio);
          const rw = Math.max(1, Math.round(cellW * hRatio));
          const rh = Math.max(1, Math.round(cellH * vRatio));
          ctx.rect(rx, ry, rw, rh);
          hasRect = true;
        }

        if (hasRect) {
          ctx.fill();
        }
      }
    });
  }
}

class HeatmapPaneView {
  constructor(source) {
    this._source = source;
    this._payload = null;
    this._lastSig = null;
  }

  zOrder() {
    return 'bottom';
  }

  invalidate() {
    this._lastSig = null;
  }

  update() {
    const chart = this._source.chart;
    const series = this._source.series;
    const prepared = this._source._prepared;
    const anchor = this._source.anchor;

    if (!chart || !series || !prepared || !anchor || !anchor.step) {
      this._payload = null;
      this._lastSig = null;
      return;
    }

    const { tStart, tStep, pMin, pStep, maxTIdx, maxPIdx, buckets } = prepared;
    if (buckets.length === 0) {
      this._payload = null;
      return;
    }

    const timeScale = chart.timeScale();
    const visibleRange = timeScale.getVisibleRange();
    const visFrom = visibleRange ? visibleRange.from : -Infinity;
    const visTo = visibleRange ? visibleRange.to : Infinity;

    const xRef0 = timeToX(timeScale, anchor, anchor.first);
    const xRef1 = timeToX(timeScale, anchor, anchor.first + anchor.step * 100);
    const yRef0 = series.priceToCoordinate(pMin);
    const yRef1 = series.priceToCoordinate(pMin + pStep * 100);
    const sig = `${this._source._version}|${anchor.first}|${anchor.step}|${visFrom}|${visTo}|${xRef0}|${xRef1}|${yRef0}|${yRef1}`;
    if (this._lastSig === sig && this._payload !== null) {
      return;
    }
    this._lastSig = sig;

    const tIdxMin = Number.isFinite(visFrom)
      ? Math.max(0, Math.floor((visFrom - tStart) / tStep) - 1)
      : 0;
    const tIdxMax = Number.isFinite(visTo)
      ? Math.min(maxTIdx + 1, Math.ceil((visTo - tStart) / tStep) + 1)
      : maxTIdx + 1;

    if (tIdxMin >= tIdxMax) {
      this._payload = null;
      return;
    }

    const xCoords = new Float32Array(maxTIdx + 2);
    xCoords.fill(NaN);
    for (let t = tIdxMin; t <= tIdxMax && t < xCoords.length; t++) {
      const x = timeToX(timeScale, anchor, tStart + t * tStep);
      if (x !== null) {
        xCoords[t] = x;
      }
    }

    const yCoords = new Float32Array(maxPIdx + 2);
    yCoords.fill(NaN);
    for (let p = 0; p < yCoords.length; p++) {
      const y = series.priceToCoordinate(pMin + p * pStep);
      if (y !== null) {
        yCoords[p] = y;
      }
    }

    this._payload = { buckets, xCoords, yCoords, tIdxMin, tIdxMax };
  }

  renderer() {
    return new HeatmapPaneRenderer(this._payload);
  }
}

export class HeatmapPrimitive {
  constructor() {
    this.chart = null;
    this.series = null;
    this.data = null;
    this.anchor = null;
    this.visible = true;
    this._version = 0;
    this._prepared = null;
    this._paneView = new HeatmapPaneView(this);
    this._requestUpdate = null;
  }

  _preprocess(data) {
    if (!data || !data.axes) return null;
    const axes = data.axes;
    const tStart = axes.time_start;
    const tStep = axes.time_step;
    const pMin = axes.price_min;
    const pStep = axes.price_step;
    if (!tStart || !tStep || !pStep) return null;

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

    let maxTIdx = 0;
    let maxPIdx = 0;

    const bidTempT = Array.from({ length: BUCKET_COUNT }, () => []);
    const bidTempP = Array.from({ length: BUCKET_COUNT }, () => []);
    const askTempT = Array.from({ length: BUCKET_COUNT }, () => []);
    const askTempP = Array.from({ length: BUCKET_COUNT }, () => []);

    const fillSide = (sideData, tempT, tempP) => {
      if (!sideData || !Array.isArray(sideData.t_idx)) return;
      const tIndices = sideData.t_idx;
      const pIndices = sideData.p_idx;
      const usdList = sideData.usd;
      const n = tIndices.length;

      for (let i = 0; i < n; i++) {
        const ti = tIndices[i];
        const pi = pIndices[i];
        if (ti < 0 || pi < 0) continue;
        if (ti > maxTIdx) maxTIdx = ti;
        if (pi > maxPIdx) maxPIdx = pi;

        const norm = Math.min(1.0, Math.max(0.05, Math.log10(Math.max(1, usdList[i])) / logMax));
        const b = Math.min(BUCKET_COUNT - 1, Math.max(0, Math.round(norm * (BUCKET_COUNT - 1))));
        tempT[b].push(ti);
        tempP[b].push(pi);
      }
    };

    fillSide(data.bids, bidTempT, bidTempP);
    fillSide(data.asks, askTempT, askTempP);

    const buckets = [];
    for (let b = 0; b < BUCKET_COUNT; b++) {
      if (bidTempT[b].length > 0) {
        buckets.push({
          color: BID_COLORS[b],
          tIdx: Int32Array.from(bidTempT[b]),
          pIdx: Int32Array.from(bidTempP[b]),
          count: bidTempT[b].length,
        });
      }
    }
    for (let b = 0; b < BUCKET_COUNT; b++) {
      if (askTempT[b].length > 0) {
        buckets.push({
          color: ASK_COLORS[b],
          tIdx: Int32Array.from(askTempT[b]),
          pIdx: Int32Array.from(askTempP[b]),
          count: askTempT[b].length,
        });
      }
    }

    return { tStart, tStep, pMin, pStep, maxTIdx, maxPIdx, buckets };
  }

  setData(data) {
    this.data = data;
    this._prepared = this._preprocess(data);
    this._version++;
    this._paneView.invalidate();
    this.requestUpdate();
  }

  setAnchor(anchor) {
    this.anchor = anchor;
    this._version++;
    this._paneView.invalidate();
    this.requestUpdate();
  }

  setVisible(visible) {
    this.visible = visible;
    this._paneView.invalidate();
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
      this._paneView._payload = null;
      this._paneView.invalidate();
      return;
    }
    this._paneView.update();
  }

  paneViews() {
    return [this._paneView];
  }
}
