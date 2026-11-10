export function timeToX(timeScale, anchor, epochSec) {
  if (!anchor || !anchor.step || epochSec === null || epochSec === undefined) return null;
  return timeScale.logicalToCoordinate((epochSec - anchor.first) / anchor.step);
}

export function barAnchor(rows) {
  if (!rows || rows.length < 2) return null;
  return { first: rows[0].time, step: rows[1].time - rows[0].time };
}
