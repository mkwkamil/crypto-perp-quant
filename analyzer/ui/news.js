import { formatUSD, formatPercent, formatBps, formatDeltaUSD, formatTimeUTC, escapeHtml } from './format.js';

export function mapNewsToBars(newsList, barTimes, intervalSeconds) {
  if (!newsList || newsList.length === 0 || !barTimes || barTimes.length === 0) {
    return new Map();
  }

  const step = intervalSeconds || (barTimes.length > 1 ? barTimes[1] - barTimes[0] : 300);
  const barMap = new Map();

  for (const barTime of barTimes) {
    barMap.set(barTime, []);
  }

  for (const item of newsList) {
    const t = Number(item.time);
    let matchedBar = null;

    let low = 0;
    let high = barTimes.length - 1;
    let bestIdx = -1;

    while (low <= high) {
      const mid = Math.floor((low + high) / 2);
      if (barTimes[mid] <= t) {
        bestIdx = mid;
        low = mid + 1;
      } else {
        high = mid - 1;
      }
    }

    if (bestIdx >= 0) {
      const candidate = barTimes[bestIdx];
      if (t < candidate + step) {
        matchedBar = candidate;
      } else if (bestIdx === barTimes.length - 1) {
        matchedBar = candidate;
      }
    }

    if (matchedBar !== null) {
      const group = barMap.get(matchedBar);
      if (group) group.push(item);
    }
  }

  return barMap;
}

export function buildSeriesMarkers(barMap) {
  const markers = [];

  for (const [barTime, items] of barMap.entries()) {
    if (!items || items.length === 0) continue;

    if (items.length === 1) {
      const n = items[0];
      const sent = (n.sentiment || 'NEUTRAL').toUpperCase();
      const impact = (n.impact || 'MEDIUM').toUpperCase();

      let color = '#38bdf8';
      let shape = 'circle';
      if (sent === 'BULLISH') {
        color = '#10b981';
        shape = 'arrowUp';
      } else if (sent === 'BEARISH') {
        color = '#f43f5e';
        shape = 'arrowDown';
      }

      markers.push({
        time: barTime,
        position: 'aboveBar',
        color,
        shape,
        text: impact === 'HIGH' ? 'N' : '',
        id: `news_${barTime}`,
        size: impact === 'HIGH' ? 1 : 0.5,
      });
    } else {
      let bull = 0;
      let bear = 0;
      let hasHigh = false;
      for (const item of items) {
        const s = (item.sentiment || '').toUpperCase();
        if (s === 'BULLISH') bull++;
        else if (s === 'BEARISH') bear++;
        if ((item.impact || '').toUpperCase() === 'HIGH') hasHigh = true;
      }

      let color = '#38bdf8';
      if (bull > bear) color = '#10b981';
      else if (bear > bull) color = '#f43f5e';

      markers.push({
        time: barTime,
        position: 'aboveBar',
        color,
        shape: 'circle',
        text: hasHigh ? String(items.length) : '',
        id: `news_${barTime}`,
        size: hasHigh ? 1 : 0.5,
      });
    }
  }

  markers.sort((a, b) => a.time - b.time);
  return markers;
}

export class NewsManager {
  constructor(panelElement, wallsSummaryElement, onSelectTime = null) {
    this.panelElement = panelElement;
    this.wallsSummaryElement = wallsSummaryElement;
    this.onSelectTime = onSelectTime;
    this.newsList = [];
    this.barMap = new Map();
    this.activeFilterBar = null;
  }

  setData(newsList, barTimes, intervalSeconds) {
    this.newsList = newsList || [];
    this.barMap = mapNewsToBars(this.newsList, barTimes, intervalSeconds);
    this.render();
  }

  setWallsSummary(walls, venue = 'okx') {
    if (!this.wallsSummaryElement) return;
    const totalCount = walls ? walls.length : 0;
    const venueLabel = escapeHtml(String(venue || 'okx').toUpperCase());
    const headerHtml = `
      <div class="side-sec-header">
        <span class="sec-tag">02 // L2 LIQUIDITY WALLS (${venueLabel})</span>
        <span class="sec-count">${totalCount}</span>
      </div>
    `;

    if (!walls || walls.length === 0) {
      this.wallsSummaryElement.innerHTML = `${headerHtml}<span class="text-muted">Brak ścian L2 w zadanym zakresie</span>`;
      return;
    }

    const counts = {};
    for (const w of walls) {
      counts[w.status] = (counts[w.status] || 0) + 1;
    }

    const order = ['ACTIVE', 'ABSORBED', 'BROKEN', 'SPOOFED', 'FADED_AT_TOUCH', 'MOVED', 'OUT_OF_VIEW'];
    let pillsHtml = '<div class="walls-summary-pills">';
    for (const st of order) {
      if (counts[st]) {
        const cls = `status-${st.toLowerCase()}`;
        pillsHtml += `<span class="wall-pill ${cls}"><strong>${counts[st]}</strong> ${st}</span>`;
      }
    }
    pillsHtml += '</div>';

    const topWalls = [...walls]
      .sort((a, b) => Number(b.peak_usd || 0) - Number(a.peak_usd || 0))
      .slice(0, 6);

    let tableHtml = `
      <table class="walls-mini-table">
        <thead>
          <tr>
            <th>Side</th>
            <th>Price</th>
            <th>Peak</th>
            <th>Fill</th>
            <th>Status</th>
          </tr>
        </thead>
        <tbody>
    `;

    for (const w of topWalls) {
      const isBid = w.side === 'bid' || w.role === 'support';
      const sideLabel = isBid ? '<span class="text-green">BID</span>' : '<span class="text-red">ASK</span>';
      const statusCls = `status-${(w.status || 'active').toLowerCase()}`;
      const shortStatus = w.status === 'FADED_AT_TOUCH' ? 'FADED' : w.status === 'OUT_OF_VIEW' ? 'OOV' : w.status;
      tableHtml += `
        <tr class="wall-row" data-time="${w.start_time}" title="Kliknij, aby wyśrodkować wykres na ścianie">
          <td>${sideLabel}</td>
          <td>$${Number(w.px).toLocaleString()}</td>
          <td>${formatUSD(w.peak_usd)}</td>
          <td>${formatPercent(w.fill_ratio, 0)}</td>
          <td><span class="badge ${statusCls}">${escapeHtml(shortStatus)}</span></td>
        </tr>
      `;
    }

    tableHtml += '</tbody></table>';
    this.wallsSummaryElement.innerHTML = headerHtml + pillsHtml + tableHtml;

    this.wallsSummaryElement.querySelectorAll('.wall-row').forEach(row => {
      row.addEventListener('click', () => {
        const t = Number(row.getAttribute('data-time'));
        if (t && this.onSelectTime) {
          this.onSelectTime(t);
        }
      });
    });
  }

  filterByBarTime(barTime) {
    this.activeFilterBar = barTime;
    this.render();
    if (this.panelElement) {
      this.panelElement.classList.remove('collapsed');
    }
  }

  clearFilter() {
    this.activeFilterBar = null;
    this.render();
  }

  render() {
    if (!this.panelElement) return;

    let items = this.newsList;
    let filterBanner = '';

    if (this.activeFilterBar !== null) {
      items = this.barMap.get(this.activeFilterBar) || [];
      filterBanner = `
        <div class="news-filter-banner">
          <span>Świeca: <strong>${formatTimeUTC(this.activeFilterBar)}</strong> (${items.length} newsów)</span>
          <button id="btn-clear-news-filter" type="button" class="btn-sm">Pokaż wszystkie</button>
        </div>
      `;
    }

    const badge = this.panelElement.querySelector('#news-count-badge');
    if (badge) {
      badge.textContent = String(items.length);
    }

    if (items.length === 0) {
      this.panelElement.querySelector('.news-items-container').innerHTML = `
        ${filterBanner}
        <div class="news-empty">Brak nagłówków w wybranym oknie</div>
      `;
      this._wireClearFilter();
      return;
    }

    const sorted = [...items].sort((a, b) => Number(b.time || 0) - Number(a.time || 0));

    let html = filterBanner + '<div class="news-list">';
    for (const n of sorted) {
      const sent = (n.sentiment || 'NEUTRAL').toUpperCase();
      const impact = (n.impact || 'MEDIUM').toUpperCase();
      const sentClass = sent === 'BULLISH' ? 'badge-buy' : sent === 'BEARISH' ? 'badge-sell' : 'badge-neutral';
      const cardSentClass = sent === 'BULLISH' ? 'news-bullish' : sent === 'BEARISH' ? 'news-bearish' : 'news-neutral';
      const impactClass = impact === 'HIGH' ? 'impact-high' : 'impact-med';
      const backfillTag = n.backfilled ? '<span class="tag-backfill" title="Archiwalny wpis z historii feedu">z historii feedu</span>' : '';

      let driftMetrics = '';
      if (n.drift_15m_bps !== undefined && n.drift_15m_bps !== null) {
        const reactionClass = n.reaction === 'WITH_SENTIMENT' ? 'text-green' : n.reaction === 'AGAINST_SENTIMENT' ? 'text-red' : 'text-muted';
        driftMetrics = `
          <div class="news-quant-row">
            <span>Drift 15m: <strong>${formatBps(n.drift_15m_bps)}</strong></span>
            <span>Drift 1h: <strong>${formatBps(n.drift_1h_bps)}</strong></span>
            <span>CVD 15m: <strong>${formatDeltaUSD(n.cvd_15m_usd)}</strong></span>
            <span class="${reactionClass}"><strong>${n.reaction || '—'}</strong></span>
          </div>
        `;
      }

      const linkHtml = n.link
        ? `<a href="${escapeHtml(n.link)}" target="_blank" rel="noopener" class="news-title-link">${escapeHtml(n.title)}</a>`
        : `<span class="news-title-text">${escapeHtml(n.title)}</span>`;

      html += `
        <div class="news-card ${cardSentClass}" data-time="${n.time}">
          <div class="news-meta">
            <span class="news-source">${escapeHtml(n.source || 'News')}</span>
            <span class="news-time">${formatTimeUTC(n.time)}</span>
            <span class="badge ${sentClass}">${sent}</span>
            <span class="badge ${impactClass}">${impact}</span>
            ${backfillTag}
          </div>
          <div class="news-title">${linkHtml}</div>
          ${driftMetrics}
        </div>
      `;
    }
    html += '</div>';

    this.panelElement.querySelector('.news-items-container').innerHTML = html;
    this._wireClearFilter();
    this._wireCardClicks();
  }

  _wireClearFilter() {
    const btn = this.panelElement.querySelector('#btn-clear-news-filter');
    if (btn) {
      btn.addEventListener('click', () => this.clearFilter());
    }
  }

  _wireCardClicks() {
    const cards = this.panelElement.querySelectorAll('.news-card');
    cards.forEach(card => {
      card.addEventListener('click', (e) => {
        if (e.target.tagName.toLowerCase() === 'a') return;
        const t = Number(card.getAttribute('data-time'));
        if (t && this.onSelectTime) {
          this.onSelectTime(t);
        }
      });
    });
  }
}
