import { formatDeltaUSD, formatBps, formatTimeUTC } from '../format.js';
import { timeToX } from '../timecoord.js';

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
        const { x1, y1, x2, y2, xc, yc, isBearish, showLabel } = item;
        const color = isBearish ? '#f43f5e' : '#10b981';

        ctx.save();
        ctx.strokeStyle = color;
        ctx.fillStyle = color;
        ctx.globalAlpha = 0.85;
        ctx.lineWidth = Math.max(1, 1.25 * vRatio);
        ctx.setLineDash([3 * hRatio, 3 * hRatio]);

        ctx.beginPath();
        ctx.moveTo(x1 * hRatio, y1 * vRatio);
        ctx.lineTo(x2 * hRatio, y2 * vRatio);
        ctx.stroke();

        if (xc !== null) {
          ctx.setLineDash([]);
          const markerX = xc * hRatio;
          const markerY = yc * vRatio;
          const size = 4.5 * hRatio;

          ctx.beginPath();
          if (isBearish) {
            ctx.moveTo(markerX - size, markerY - size * 1.4);
            ctx.lineTo(markerX + size, markerY - size * 1.4);
            ctx.lineTo(markerX, markerY);
          } else {
            ctx.moveTo(markerX - size, markerY + size * 1.4);
            ctx.lineTo(markerX + size, markerY + size * 1.4);
            ctx.lineTo(markerX, markerY);
          }
          ctx.closePath();
          ctx.fill();

          if (showLabel) {
            ctx.globalAlpha = 0.72;
            ctx.font = `600 ${Math.round(8.5 * hRatio)}px monospace`;
            ctx.textAlign = 'center';
            ctx.fillText('DIV', markerX, isBearish ? markerY - size * 1.9 : markerY + size * 2.6);
          }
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
    this._lastSig = null;
  }

  zOrder() {
    return 'normal';
  }

  invalidate() {
    this._lastSig = null;
  }

  update() {
    const chart = this._source.chart;
    const series = this._source.series;
    const divs = this._source.divergences;
    const anchor = this._source.anchor;

    if (!chart || !series || !divs || divs.length === 0) {
      this._rendered = [];
      this._lastSig = null;
      return;
    }

    const timeScale = chart.timeScale();
    const visibleRange = timeScale.getVisibleRange();
    const visFrom = visibleRange ? visibleRange.from : -Infinity;
    const visTo = visibleRange ? visibleRange.to : Infinity;
    const xRef0 = timeScale.logicalToCoordinate(0);
    const xRef1 = timeScale.logicalToCoordinate(100);
    const refPx = divs[0].price_1 || 1000;
    const yRef0 = series.priceToCoordinate(refPx);
    const yRef1 = series.priceToCoordinate(refPx * 1.1);
    const sig = `${this._source._version}|${anchor ? anchor.first : ''}|${anchor ? anchor.step : ''}|${visFrom}|${visTo}|${xRef0}|${xRef1}|${yRef0}|${yRef1}`;
    if (this._lastSig === sig) {
      return;
    }
    this._lastSig = sig;
    this._rendered = [];

    const toX = anchor
      ? (t) => timeToX(timeScale, anchor, t)
      : (t) => timeScale.timeToCoordinate(t);

    for (let i = 0; i < divs.length; i++) {
      const d = divs[i];
      const t1 = d.time_1;
      const t2 = d.time_2;
      const tc = d.confirm_time;

      if (Math.max(t1, t2, tc) < visFrom || Math.min(t1, t2) > visTo) continue;

      const x1 = toX(t1);
      const x2 = toX(t2);
      const y1 = series.priceToCoordinate(d.price_1);
      const y2 = series.priceToCoordinate(d.price_2);

      if (x1 === null || x2 === null || y1 === null || y2 === null) continue;

      const xc = toX(tc);
      const isBearish = d.kind === 'BEARISH';
      const yc = isBearish ? Math.min(y1, y2) - 10 : Math.max(y1, y2) + 10;
      const showLabel = Math.abs(x2 - x1) >= 24;

      this._rendered.push({
        x1, y1, x2, y2, xc, yc,
        isBearish,
        showLabel,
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
    this.anchor = null;
    this.visible = true;
    this.tooltipElement = tooltipElement;
    this._version = 0;
    this._paneView = new DivergencesPaneView(this);
    this._requestUpdate = null;
    this._mouseHandler = null;
    this._leaveHandler = null;
    this._showingTooltip = false;
  }

  setDivergences(divs) {
    this.divergences = divs || [];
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
      this._paneView.invalidate();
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
      if (e.buttons !== 0) {
        this.hideTooltip();
        return;
      }
      if (!this.visible || this._paneView._rendered.length === 0) {
        this.hideTooltip();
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
      } else {
        this.hideTooltip();
      }
    };

    this._leaveHandler = () => this.hideTooltip();
    container.addEventListener('mousemove', this._mouseHandler);
    container.addEventListener('mouseleave', this._leaveHandler);
  }

  _teardownMouseTracking() {
    if (!this.chart) return;
    const container = this.chart.chartElement ? this.chart.chartElement() : null;
    if (container) {
      if (this._mouseHandler) container.removeEventListener('mousemove', this._mouseHandler);
      if (this._leaveHandler) container.removeEventListener('mouseleave', this._leaveHandler);
    }
    this._mouseHandler = null;
    this._leaveHandler = null;
    this.hideTooltip();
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

    this._showingTooltip = true;
    this.tooltipElement.dataset.owner = 'div';
    this.tooltipElement.style.display = 'block';
    const tWidth = 260;
    const tHeight = 140;
    let left = clientX + 16;
    let top = clientY - 40;
    if (left + tWidth > window.innerWidth) {
      left = clientX - tWidth - 16;
    }
    if (top + tHeight > window.innerHeight) {
      top = window.innerHeight - tHeight - 10;
    }
    if (top < 10) top = 10;
    this.tooltipElement.style.left = `${left}px`;
    this.tooltipElement.style.top = `${top}px`;
  }

  hideTooltip() {
    if (this._showingTooltip && this.tooltipElement) {
      if (this.tooltipElement.dataset.owner === 'div') {
        this.tooltipElement.style.display = 'none';
        this.tooltipElement.dataset.owner = '';
      }
      this._showingTooltip = false;
    }
  }
}
