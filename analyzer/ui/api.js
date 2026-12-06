export function columnarToRows(colData) {
  if (!colData || typeof colData !== 'object') return [];
  const keys = Object.keys(colData).filter(k => k !== 'meta' && Array.isArray(colData[k]));
  if (keys.length === 0) return [];

  const len = colData[keys[0]].length;
  const rows = new Array(len);
  for (let i = 0; i < len; i++) {
    const row = {};
    for (let j = 0; j < keys.length; j++) {
      row[keys[j]] = colData[keys[j]][i];
    }
    rows[i] = row;
  }
  return rows;
}

export class ApiError extends Error {
  constructor(message, status = 500, details = null) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.details = details;
  }
}

async function requestJson(url, signal) {
  let res;
  try {
    res = await fetch(url, {
      signal,
      headers: {
        'Accept': 'application/json',
      },
    });
  } catch (err) {
    if (err.name === 'AbortError') {
      throw err;
    }
    throw new ApiError(`Network error while connecting to ${url}: ${err.message}`, 0);
  }

  let data = null;
  const text = await res.text();
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = { raw: text };
    }
  }

  if (!res.ok) {
    const errMsg = data?.error || res.statusText || 'Unknown server error';
    throw new ApiError(errMsg, res.status, data);
  }

  return data;
}

export class ApiClient {
  constructor(baseUrl = '') {
    this.baseUrl = baseUrl;
    this.activeController = null;
  }

  abortActive() {
    if (this.activeController) {
      this.activeController.abort();
      this.activeController = null;
    }
  }

  getSignal() {
    this.abortActive();
    this.activeController = new AbortController();
    return this.activeController.signal;
  }

  buildUrl(endpoint, params = {}) {
    const search = new URLSearchParams();
    for (const [k, v] of Object.entries(params)) {
      if (v !== undefined && v !== null && v !== '') {
        search.set(k, String(v));
      }
    }
    const qs = search.toString();
    return `${this.baseUrl}/api/${endpoint}${qs ? '?' + qs : ''}`;
  }

  async getHealth(signal) {
    return requestJson(this.buildUrl('health'), signal);
  }

  async getInstruments(signal) {
    return requestJson(this.buildUrl('instruments'), signal);
  }

  async getCoverage(signal) {
    const data = await requestJson(this.buildUrl('coverage'), signal);
    return { ...data, rows: columnarToRows(data) };
  }

  async getBars(params, signal) {
    const data = await requestJson(this.buildUrl('bars', params), signal);
    const rows = columnarToRows(data);
    return { data, rows };
  }

  async getLiquidations(params, signal) {
    const data = await requestJson(this.buildUrl('liquidations', params), signal);
    const rows = columnarToRows(data);
    return { data, rows };
  }

  async getWalls(params, signal) {
    const query = {
      inst: params.inst,
      range: params.range,
      end: params.end,
      min_usd: params.min_usd ?? 1500000,
      min_life_s: params.min_life_s ?? 60,
      statuses: params.statuses,
      limit: params.limit ?? 500,
      venue: params.venue || 'okx',
    };
    const data = await requestJson(this.buildUrl('walls', query), signal);
    const rows = columnarToRows(data);
    return { data, rows };
  }

  async getNews(params, signal) {
    const newsPromise = requestJson(this.buildUrl('news', {
      inst: params.inst,
      range: params.range,
      end: params.end,
    }), signal);

    const eventsPromise = requestJson(this.buildUrl('news', {
      inst: params.inst,
      range: params.range,
      end: params.end,
      events: 1,
    }), signal).catch(() => ({}));

    const [newsData, eventsData] = await Promise.all([newsPromise, eventsPromise]);
    const newsRows = columnarToRows(newsData);
    const eventRows = columnarToRows(eventsData);

    const eventMap = new Map();
    for (const ev of eventRows) {
      const key = `${ev.ts || ev.ts_ms}_${ev.title}`;
      eventMap.set(key, ev);
      if (ev.title) eventMap.set(ev.title, ev);
    }

    const merged = newsRows.map(item => {
      const match = eventMap.get(`${item.ts_ms}_${item.title}`) || eventMap.get(item.title);
      if (!match) return item;
      return {
        ...item,
        drift_5m_bps: match.drift_5m_bps,
        drift_15m_bps: match.drift_15m_bps,
        drift_1h_bps: match.drift_1h_bps,
        drift_4h_bps: match.drift_4h_bps,
        aligned_5m_bps: match.aligned_5m_bps,
        aligned_15m_bps: match.aligned_15m_bps,
        aligned_1h_bps: match.aligned_1h_bps,
        aligned_4h_bps: match.aligned_4h_bps,
        cvd_5m_usd: match.cvd_5m_usd,
        cvd_15m_usd: match.cvd_15m_usd,
        cvd_1h_usd: match.cvd_1h_usd,
        cvd_4h_usd: match.cvd_4h_usd,
        reaction: match.reaction,
        direction: match.direction,
      };
    });

    return { data: newsData, rows: merged, eventRows };
  }

  async getDivergences(params, signal) {
    const data = await requestJson(this.buildUrl('divergences', {
      inst: params.inst,
      interval: params.interval,
      range: params.range,
      end: params.end,
    }), signal);
    const rows = columnarToRows(data);
    return { data, rows };
  }

  async getHeatmap(params, signal) {
    const query = {
      inst: params.inst,
      range: params.range,
      end: params.end,
      source: params.source || 'book_full',
      min_usd: params.min_usd ?? 250000,
      venue: params.venue || 'okx',
    };
    return requestJson(this.buildUrl('heatmap', query), signal);
  }

  async getPositioning(params, signal) {
    const data = await requestJson(this.buildUrl('positioning', {
      inst: params.inst,
      interval: params.interval,
      range: params.range,
      end: params.end,
    }), signal);
    const rows = columnarToRows(data);
    return { data, rows };
  }

  async loadAll(params, onPartial = null) {
    const signal = this.getSignal();
    const results = {};
    const errors = {};

    const tasks = [
      {
        key: 'bars',
        fn: () => this.getBars({
          inst: params.inst,
          interval: params.interval,
          range: params.range,
          end: params.end,
        }, signal),
      },
      {
        key: 'liquidations',
        fn: () => this.getLiquidations({
          inst: params.inst,
          interval: params.interval,
          range: params.range,
          end: params.end,
        }, signal),
      },
      {
        key: 'walls',
        fn: () => this.getWalls({
          inst: params.inst,
          range: params.range,
          end: params.end,
          min_usd: params.min_wall_usd,
          statuses: params.wall_statuses,
          venue: params.venue || 'okx',
        }, signal),
      },
      {
        key: 'news',
        fn: () => this.getNews({
          inst: params.inst,
          range: params.range,
          end: params.end,
        }, signal),
      },
      {
        key: 'divergences',
        fn: () => this.getDivergences({
          inst: params.inst,
          interval: params.interval,
          range: params.range,
          end: params.end,
        }, signal),
      },
      {
        key: 'positioning',
        fn: () => this.getPositioning({
          inst: params.inst,
          interval: params.interval,
          range: params.range,
          end: params.end,
        }, signal),
      },
    ];

    if (params.include_heatmap) {
      tasks.push({
        key: 'heatmap',
        fn: () => this.getHeatmap({
          inst: params.inst,
          range: params.range,
          end: params.end,
          source: params.heatmap_source || 'book_full',
          min_usd: params.min_heatmap_usd || 250000,
          venue: params.venue || 'okx',
        }, signal),
      });
    }

    const promises = tasks.map(async ({ key, fn }) => {
      try {
        const val = await fn();
        if (signal.aborted) return;
        results[key] = val;
        if (onPartial) {
          onPartial(key, val, null);
        }
      } catch (err) {
        if (signal.aborted || err.name === 'AbortError') return;
        errors[key] = err;
        if (onPartial) {
          onPartial(key, null, err);
        }
      }
    });

    await Promise.allSettled(promises);
    return { results, errors, aborted: signal.aborted };
  }
}
