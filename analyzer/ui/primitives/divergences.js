import { formatDeltaUSD, formatBps, formatTimeUTC } from '../format.js';

class DivergencesPaneRenderer {
  constructor(rendered) {
    this._rendered = rendered || [];
  }

  draw(target) {
    if (!this._rendered || this._rendered.length === 0) return;

    target.useBitmapCoordinateSpace(scope => {
      const ctx = scope.context;
      const hRatio = scope.horizontalPixelRatio;
      const vRatio = scope.verticalPixelRatio;

      for (let i = 0; i < this._rendered.length; i++) {
        const item = this._rendered[i];
        const { x1, y1, x2, y2, xc, yc, isBearish } = item;
        const color = isBearish ? '#ef5350' : '#26a69a';

        ctx.save();
        ctx.strokeStyle = color;
        ctx.fillStyle = color;
        ctx.lineWidth = 2.0 * vRatio;
        ctx.setLineDash([4 * hRatio, 4 * hRatio]);

        ctx.beginPath();
        ctx.moveTo(x1 * hRatio, y1 * vRatio);
        ctx.lineTo(x2 * hRatio, y2 * vRatio);
        ctx.stroke();

        if (xc !== null) {
          ctx.setLineDash([]);
          const markerX = xc * hRatio;
          const markerY = yc * vRatio;
          const size = 6 * hRatio;

          ctx.beginPath();
          if (isBearish) {
            ctx.moveTo(markerX - size, markerY - size * 1.5);
            ctx.lineTo(markerX + size, markerY - size * 1.5);
            ctx.lineTo(markerX, markerY);
          } else {
            ctx.moveTo(markerX - size, markerY + size * 1.5);
            ctx.lineTo(markerX + size, markerY + size * 1.5);
            ctx.lineTo(markerX, markerY);
          }
          ctx.closePath();
          ctx.fill();

          ctx.font = `${Math.round(10 * hRatio)}px monospace`;
          ctx.textAlign = 'center';
          ctx.fillText('DIV', markerX, isBearish ? markerY - size * 2 : markerY + size * 2.8);
        }

        ctx.restore();
      }
    });
  }
}

class DivergencesPaneView {
  constructor(source) {
    this._source = source;
    this._rendered = [];
  }

  zOrder() {
    return 'normal';
  }

  update() {
    const chart = this._source.chart;
    const series = this._source.series;
    const divs = this._source.divergences;

    this._rendered = [];
    if (!chart || !series || !divs || divs.length === 0) return;

    const timeScale = chart.timeScale();
    const visibleRange = timeScale.getVisibleRange();
    const visFrom = visibleRange ? visibleRange.from : -Infinity;
    const visTo = visibleRange ? visibleRange.to : Infinity;

    for (let i = 0; i < divs.length; i++) {
      const d = divs[i];
      const t1 = d.time_1;
      const t2 = d.time_2;
      const tc = d.confirm_time;

      if (Math.max(t1, t2, tc) < visFrom || Math.min(t1, t2) > visTo) continue;

      const x1 = timeScale.timeToCoordinate(t1);
      const x2 = timeScale.timeToCoordinate(t2);
      const y1 = series.priceToCoordinate(d.price_1);
      const y2 = series.priceToCoordinate(d.price_2);

      if (x1 === null || x2 === null || y1 === null || y2 === null) continue;

      const xc = timeScale.timeToCoordinate(tc);
      const isBearish = d.kind === 'BEARISH';
      const yc = isBearish ? Math.min(y1, y2) - 15 : Math.max(y1, y2) + 15;

      this._rendered.push({
        x1, y1, x2, y2, xc, yc,
        isBearish,
        div: d,
      });
    }
  }

  renderer() {
    return new DivergencesPaneRenderer(this._rendered);
  }
}

export class DivergencesPrimitive {
  constructor(tooltipElement) {
    this.chart = null;
    this.series = null;
    this.divergences = [];
    this.visible = true;
    this.tooltipElement = tooltipElement;
    this._paneView = new DivergencesPaneView(this);
    this._requestUpdate = null;
    this._mouseHandler = null;
  }

  setDivergences(divs) {
    this.divergences = divs || [];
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
    this._setupMouseTracking();
  }

  detached() {
    this._teardownMouseTracking();
    this.chart = null;
    this.series = null;
    this._requestUpdate = null;
  }

  updateAllViews() {
    if (!this.visible) {
      this._paneView._rendered = [];
      return;
    }
    this._paneView.update();
  }

  paneViews() {
    return [this._paneView];
  }

  _setupMouseTracking() {
    if (!this.tooltipElement || !this.chart) return;
    const container = this.chart.chartElement ? this.chart.chartElement() : null;
    if (!container) return;

    this._mouseHandler = (e) => {
      if (!this.visible || this._paneView._rendered.length === 0) {
        return;
      }
      const rect = container.getBoundingClientRect();
      const mouseX = e.clientX - rect.left;
      const mouseY = e.clientY - rect.top;

      let closest = null;
      let minDistance = 10;

      const rendered = this._paneView._rendered;
      for (let i = 0; i < rendered.length; i++) {
        const item = rendered[i];
        if (item.xc !== null) {
          const dMarker = Math.hypot(mouseX - item.xc, mouseY - item.yc);
          if (dMarker < minDistance) {
            minDistance = dMarker;
            closest = item;
          }
        }
      }

      if (closest) {
        this.showTooltip(closest.div, e.clientX, e.clientY);
      }
    };

    container.addEventListener('mousemove', this._mouseHandler);
  }

  _teardownMouseTracking() {
    if (!this._mouseHandler || !this.chart) return;
    const container = this.chart.chartElement ? this.chart.chartElement() : null;
    if (container) {
      container.removeEventListener('mousemove', this._mouseHandler);
    }
    this._mouseHandler = null;
  }

  showTooltip(div, clientX, clientY) {
    if (!this.tooltipElement) return;
    const isBearish = div.kind === 'BEARISH';
    const badge = isBearish
      ? '<span class="badge badge-sell">BEARISH CVD DIV (HH Price / LH CVD)</span>'
      : '<span class="badge badge-buy">BULLISH CVD DIV (LL Price / HL CVD)</span>';

    this.tooltipElement.innerHTML = `
      <div class="tooltip-header">
        ${badge}
      </div>
      <div class="tooltip-grid">
        <div>Price Change: <strong>${formatBps(div.price_change_bps)}</strong></div>
        <div>CVD Delta: <strong>${formatDeltaUSD(div.cvd_change_usd)}</strong></div>
        <div>Venues: <strong>${div.venues_diverging || 'all'}</strong></div>
        <div>Swing ATR: <strong>${Number(div.swing_atr || 0).toFixed(2)}</strong></div>
        <div>Confirm: <span>${formatTimeUTC(div.confirm_time)}</span></div>
        <div>Fwd 3-bar: <strong>${formatBps(div.fwd_3_bps)}</strong></div>
        <div>Fwd 12-bar: <strong>${formatBps(div.fwd_12_bps)}</strong></div>
      </div>
    `;

    this.tooltipElement.style.display = 'block';
    this.tooltipElement.style.left = `${clientX + 16}px`;
    this.tooltipElement.style.top = `${clientY - 40}px`;
  }
}
