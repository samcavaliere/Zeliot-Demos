'use strict';
// Parse the FAA NAS status XML without an XML library (the feed is small and regular).
// Returns a Map of ICAO code (K + ARPT) to a state object.

const tag = (s, name) => {
  const m = new RegExp(`<${name}(?:\\s[^>]*)?>([\\s\\S]*?)</${name}>`).exec(s);
  return m ? decode(m[1].trim()) : null;
};
const all = (s, name) => {
  const re = new RegExp(`<${name}(?:\\s[^>]*)?>([\\s\\S]*?)</${name}>`, 'g');
  const out = [];
  let m;
  while ((m = re.exec(s))) out.push(m[1]);
  return out;
};
const decode = (t) => t.replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&amp;/g, '&');

// "16 minutes", "1 hour", "1 hour 5 minutes", "1 hour and 40 minutes", "4 hours and 2 minutes" -> minutes
function parseMinutes(text) {
  if (text == null) return null;
  const h = /(\d+)\s*h(?:ou)?rs?/i.exec(text);
  const m = /(\d+)\s*min/i.exec(text);
  if (!h && !m) return null;
  return (h ? Number(h[1]) * 60 : 0) + (m ? Number(m[1]) : 0);
}

const blank = () => ({
  ground_stop: false,
  ground_delay_avg_min: null,
  ground_delay_max_min: null,
  delay_type: null,
  delay_min: null,
  delay_max: null,
  trend: null,
  closed: false,
  reasons: [],
});

function parseFaaXml(xml) {
  const airports = new Map();
  const get = (arpt) => {
    const code = 'K' + arpt.trim().toUpperCase();
    if (!airports.has(code)) airports.set(code, blank());
    return airports.get(code);
  };
  const addReason = (st, r) => { if (r && !st.reasons.includes(r)) st.reasons.push(r); };
  const updated = tag(xml, 'Update_Time');

  for (const block of all(xml, 'Delay_type')) {
    const name = tag(block, 'Name') || '';
    if (/Ground Stop/i.test(name)) {
      for (const e of all(block, 'Program')) {
        const arpt = tag(e, 'ARPT'); if (!arpt) continue;
        const st = get(arpt);
        st.ground_stop = true;
        addReason(st, tag(e, 'Reason'));
      }
    } else if (/Ground Delay/i.test(name)) {
      for (const e of all(block, 'Ground_Delay')) {
        const arpt = tag(e, 'ARPT'); if (!arpt) continue;
        const st = get(arpt);
        st.ground_delay_avg_min = parseMinutes(tag(e, 'Avg'));
        st.ground_delay_max_min = parseMinutes(tag(e, 'Max'));
        addReason(st, tag(e, 'Reason'));
      }
    } else if (/Arrival\/Departure Delay/i.test(name)) {
      for (const e of all(block, 'Delay')) {
        const arpt = tag(e, 'ARPT'); if (!arpt) continue;
        const st = get(arpt);
        addReason(st, tag(e, 'Reason'));
        const ad = /<Arrival_Departure\s+Type="([^"]*)"/.exec(e);
        const min = parseMinutes(tag(e, 'Min'));
        const max = parseMinutes(tag(e, 'Max'));
        // Keep the worst entry when an airport has both arrival and departure delays.
        if (st.delay_max == null || (max != null && max > st.delay_max)) {
          st.delay_type = ad ? ad[1] : null;
          st.delay_min = min;
          st.delay_max = max;
          st.trend = tag(e, 'Trend');
        }
      }
    } else if (/Airport Closure/i.test(name)) {
      for (const e of all(block, 'Airport')) {
        const arpt = tag(e, 'ARPT'); if (!arpt) continue;
        const reason = tag(e, 'Reason') || '';
        if (/CLSD TO/i.test(reason)) continue; // partial restriction (non-scheduled GA, VTOL), not a closure
        const st = get(arpt);
        st.closed = true;
        addReason(st, reason);
      }
    }
  }
  return { updated, airports };
}

// Priority matches page/score.py: closed, ground_stop, ground_delay, delay.
function statusOf(st) {
  if (st.closed) return 'closed';
  if (st.ground_stop) return 'ground_stop';
  if (st.ground_delay_avg_min) return 'ground_delay';
  if (st.delay_max) return 'delay';
  return 'normal';
}

module.exports = { parseFaaXml, parseMinutes, statusOf, blank };
