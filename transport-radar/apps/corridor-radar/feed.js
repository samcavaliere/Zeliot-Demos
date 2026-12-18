'use strict';
// Builds the /feed body from the latest scoring result and the state counters.

// corridors are sorted by score, highest first, like the recorded snapshot. The sort is stable.
function buildFeed(result, stats, takenIso) {
  return {
    taken: takenIso,
    stats: {
      started: stats.started,
      last_scored: stats.last_scored,
      scores_out: stats.scores_out,
      events_in: { ...stats.events_in },
      last_seen: { ...stats.last_seen },
    },
    corridors: [...result.corridors].sort((a, b) => b.score - a.score),
    alerts: result.alerts,
    airports: result.airports,
    trains: result.trains,
    roads: result.roads,
    traffic: result.traffic,
  };
}

// Corridors that should be published to the scores topic: score moved by 3 or more, or the level changed.
// `lastPub` maps corridor id -> { score, level } and is updated here. A corridor never published before is
// compared with a score of 0 at level Normal, so quiet corridors stay quiet.
function changedScores(corridors, lastPub, decidedAt) {
  const out = [];
  for (const c of corridors) {
    const prev = lastPub.get(c.id) || { score: 0, level: 'Normal' };
    if (Math.abs(c.score - prev.score) < 3 && c.level === prev.level) continue;
    lastPub.set(c.id, { score: c.score, level: c.level });
    out.push({
      type: 'corridor.score', corridor: c.id, name: c.name, score: c.score, previous_score: prev.score, level: c.level,
      compound: c.compound, modes: c.modes, drivers: c.drivers, decided_at: decidedAt,
    });
  }
  return out;
}

module.exports = { buildFeed, changedScores };
