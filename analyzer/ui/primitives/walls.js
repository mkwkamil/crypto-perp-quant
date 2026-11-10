import { formatUSD, formatBps, formatPercent, formatDuration, formatTimeUTC } from '../format.js';
import { timeToX } from '../timecoord.js';

class WallsPaneRenderer {
  constructor(renderedWalls) {
    this._walls = renderedWalls || [];
  }

  draw(target) {
    if (!this._walls || this._walls.length === 0) return;

    target.useBitmapCoordinateSpace(scope => {
      const ctx = scope.context;
      const hRatio = scope.horizontalPixelRatio;
      const vRatio = scope.verticalPixelRatio;

      for (let i = 0; i < this._walls.length; i++) {
        const item = this._walls[i];
        const { x0, x1, y, role, status } = item;

        ctx.save();
        ctx.beginPath();

        let baseColor = role === 'support' ? '#26a69a' : '#ef5350';
        let lineWidth = 2.0;

        switch (status) {
          case 'ABSORBED':
            lineWidth = 3.5;
            ctx.shadowColor = baseColor;
            ctx.shadowBlur = 6 * hRatio;
            break;
          case 'ACTIVE':
            lineWidth = 2.5;
            ctx.shadowColor = baseColor;
            ctx.shadowBlur = 4 * hRatio;
            break;
          case 'BROKEN':
            lineWidth = 1.8;
            ctx.setLineDash([6 * hRatio, 4 * hRatio]);
            break;
          case 'SPOOFED':
          case 'FADED_AT_TOUCH':
            baseColor = '#ba68c8';
            lineWidth = 2.0;
            ctx.setLineDash([2 * hRatio, 3 * hRatio]);
            break;
          case 'MOVED':
            baseColor = '#78909c';
            lineWidth = 1.5;
            ctx.setLineDash([4 * hRatio, 4 * hRatio]);
            break;
          case 'OUT_OF_VIEW':
            lineWidth = 1.0;
            ctx.globalAlpha = 0.4;
            break;
          default:
            lineWidth = 1.5;
            break;
        }

        ctx.strokeStyle = baseColor;
        ctx.lineWidth = Math.max(1, lineWidth * vRatio);

        const sx0 = Math.round(x0 * hRatio);
        const sx1 = Math.round(x1 * hRatio);
        const sy = Math.round(y * vRatio) + 0.5;

        ctx.moveTo(sx0, sy);
        ctx.lineTo(sx1, sy);
        ctx.stroke();

        ctx.restore();
      }
    });
  }
}

class WallsPaneView {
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
    const walls = this._source.walls;

    this._rendered = [];
    if (!chart || !series || !walls || walls.length === 0) return;

    const timeScale = chart.timeScale();
    const visibleRange = timeScale.getVisibleRange();
    const visFrom = visibleRange ? visibleRange.from : -Infinity;
    const visTo = visibleRange ? visibleRange.to : Infinity;

    for (let i = 0; i < walls.length; i++) {
      const w = walls[i];
      if (this._source.filterStatuses && !this._source.filterStatuses.has(w.status)) {
        continue;
      }
      if (this._source.minUsd && w.peak_usd < this._source.minUsd) {
        continue;
      }

      const tStart = w.start_time;
      let tEnd = w.end_time;
      if (!tEnd || w.status === 'ACTIVE' || w.status === 'OUT_OF_VIEW') {
        tEnd = visTo !== Infinity ? visTo : (tStart + 3600);
      }

      if (tEnd < visFrom || tStart > visTo) continue;

      const y = series.priceToCoordinate(w.px);
      if (y === null) continue;

      let x0 = timeToX(timeScale, this._source.anchor, tStart);
      let x1 = timeToX(timeScale, this._source.anchor, tEnd);
      if (x0 === null || x1 === null) continue;
      if (x1 < x0) {
        const tmp = x0;
        x0 = x1;
        x1 = tmp;
      }
      if (x1 < -2 || x0 > 4000) continue;

      this._rendered.push({
        x0,
        x1: Math.max(x0 + 4, x1),
        y,
        role: w.role || (w.side === 'bid' ? 'support' : 'resistance'),
        status: w.status,
        wall: w,
      });
    }
  }

  renderer() {
    return new WallsPaneRenderer(this._rendered);
  }
}

export class WallsPrimitive {
  constructor(tooltipElement) {
    this.chart = null;
    this.series = null;
    this.walls = [];
    this.anchor = null;
    this.visible = true;
    this.minUsd = 1500000;
    this.filterStatuses = null;
    this.tooltipElement = tooltipElement;
    this._paneView = new WallsPaneView(this);
    this._requestUpdate = null;
    this._mouseHandler = null;
  }

  setWalls(walls) {
    this.walls = walls || [];
    this.requestUpdate();
  }

  setVisible(visible) {
    this.visible = visible;
    this.requestUpdate();
  }

  setAnchor(anchor) {
    this.anchor = anchor;
    this.requestUpdate();
  }

  setFilter(minUsd, statuses) {
    this.minUsd = minUsd;
    this.filterStatuses = statuses && statuses.length > 0 ? new Set(statuses) : null;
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
        this.hideTooltip();
        return;
      }
      const rect = container.getBoundingClientRect();
      const mouseX = e.clientX - rect.left;
      const mouseY = e.clientY - rect.top;

      let closest = null;
      let closestDist = 7;

      const rendered = this._paneView._rendered;
      for (let i = 0; i < rendered.length; i++) {
        const item = rendered[i];
        if (mouseX >= item.x0 - 4 && mouseX <= item.x1 + 4) {
          const dy = Math.abs(mouseY - item.y);
          if (dy <= closestDist) {
            closestDist = dy;
            closest = item;
          }
        }
      }

      if (closest) {
        this.showTooltip(closest.wall, e.clientX, e.clientY);
      } else {
        this.hideTooltip();
      }
    };

    container.addEventListener('mousemove', this._mouseHandler);
    container.addEventListener('mouseleave', () => this.hideTooltip());
  }

  _teardownMouseTracking() {
    if (!this._mouseHandler || !this.chart) return;
    const container = this.chart.chartElement ? this.chart.chartElement() : null;
    if (container) {
      container.removeEventListener('mousemove', this._mouseHandler);
    }
    this._mouseHandler = null;
    this.hideTooltip();
  }

  showTooltip(wall, clientX, clientY) {
    if (!this.tooltipElement) return;
    const sideBadge = wall.side === 'bid'
      ? '<span class="badge badge-buy">BID (SUPPORT)</span>'
      : '<span class="badge badge-sell">ASK (RESISTANCE)</span>';

    const statusBadge = `<span class="badge status-${wall.status.toLowerCase()}">${wall.status}</span>`;
    const duration = wall.end_time && wall.start_time
      ? formatDuration(wall.end_time - wall.start_time)
      : 'ACTIVE';

    this.tooltipElement.innerHTML = `
      <div class="tooltip-header">
        <strong>$${Number(wall.px).toLocaleString()}</strong>
        ${sideBadge}
        ${statusBadge}
      </div>
      <div class="tooltip-grid">
        <div>Peak USD: <strong>${formatUSD(wall.peak_usd)}</strong></div>
        <div>Executed: <strong>${formatUSD(wall.executed_usd)}</strong></div>
        <div>Fill Ratio: <strong>${formatPercent(wall.fill_ratio)}</strong></div>
        <div>Min Distance: <strong>${formatBps(wall.min_distance_bps)}</strong></div>
        <div>Start: <span>${formatTimeUTC(wall.start_time)}</span></div>
        <div>Duration: <strong>${duration}</strong></div>
      </div>
    `;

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
    if (this.tooltipElement) {
      this.tooltipElement.style.display = 'none';
    }
  }
}
