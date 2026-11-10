export function formatNumber(val, decimals = 2) {
  if (val === null || val === undefined || Number.isNaN(val)) return '—';
  return Number(val).toLocaleString('en-US', {
    minimumFractionDigits: decimals,
    maximumFractionDigits: decimals,
  });
}

export function formatUSD(val, showSign = false) {
  if (val === null || val === undefined || Number.isNaN(val)) return '—';
  const num = Number(val);
  const sign = num > 0 && showSign ? '+' : num < 0 ? '-' : '';
  const abs = Math.abs(num);

  if (abs >= 1e9) {
    return `${sign}$${(abs / 1e9).toFixed(2)}B`;
  }
  if (abs >= 1e6) {
    return `${sign}$${(abs / 1e6).toFixed(2)}M`;
  }
  if (abs >= 1e3) {
    return `${sign}$${(abs / 1e3).toFixed(1)}k`;
  }
  if (abs >= 1) {
    return `${sign}$${abs.toFixed(2)}`;
  }
  return `${sign}$${abs.toFixed(4)}`;
}

export function formatDeltaUSD(val) {
  return formatUSD(val, true);
}

export function formatBps(val, decimals = 1) {
  if (val === null || val === undefined || Number.isNaN(val)) return '—';
  const num = Number(val);
  const sign = num > 0 ? '+' : '';
  return `${sign}${num.toFixed(decimals)} bps`;
}

export function formatPercent(val, decimals = 1) {
  if (val === null || val === undefined || Number.isNaN(val)) return '—';
  return `${(Number(val) * 100).toFixed(decimals)}%`;
}

export function formatTimeUTC(epochSec, includeDate = true) {
  if (!epochSec || Number.isNaN(epochSec)) return '—';
  const d = new Date(Number(epochSec) * 1000);
  const pad = n => String(n).padStart(2, '0');
  const hh = pad(d.getUTCHours());
  const mm = pad(d.getUTCMinutes());
  const ss = pad(d.getUTCSeconds());
  if (!includeDate) {
    return `${hh}:${mm}:${ss} UTC`;
  }
  const year = d.getUTCFullYear();
  const month = pad(d.getUTCMonth() + 1);
  const day = pad(d.getUTCDate());
  return `${year}-${month}-${day} ${hh}:${mm}:${ss} UTC`;
}

export function formatDuration(seconds) {
  if (seconds === null || seconds === undefined || Number.isNaN(seconds)) return '—';
  const s = Math.round(Number(seconds));
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  const remSec = s % 60;
  if (m < 60) return `${m}m ${remSec}s`;
  const h = Math.floor(m / 60);
  const remMin = m % 60;
  return `${h}h ${remMin}m`;
}

export function escapeHtml(str) {
  if (!str) return '';
  return String(str)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#039;');
}
