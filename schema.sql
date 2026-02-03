CREATE TABLE IF NOT EXISTS octopus_30m_data (
  fuel TEXT NOT NULL,          -- 'electricity' or 'gas'
  start TEXT NOT NULL,         -- ISO8601 string (e.g., '2026-02-03T00:00:00Z')
  inserted TEXT DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
  consumption REAL NOT NULL,
  PRIMARY KEY (fuel, start)
);
