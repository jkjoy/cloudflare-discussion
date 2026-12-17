CREATE TABLE IF NOT EXISTS lotteries (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  lid TEXT NOT NULL UNIQUE,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  pid TEXT NOT NULL,
  operator_uid TEXT NOT NULL,
  title TEXT NOT NULL,
  winner_count INTEGER NOT NULL,
  actual_winner_count INTEGER NOT NULL DEFAULT 0,
  exclude_author INTEGER NOT NULL DEFAULT 1,
  dedupe_by_user INTEGER NOT NULL DEFAULT 1,
  exclude_previous_winners INTEGER NOT NULL DEFAULT 0,
  total_comment_count INTEGER NOT NULL DEFAULT 0,
  participant_count INTEGER NOT NULL DEFAULT 0,
  announcement_cid TEXT,
  note TEXT,
  FOREIGN KEY (pid) REFERENCES posts(pid) ON DELETE CASCADE,
  FOREIGN KEY (operator_uid) REFERENCES users(uid) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS lottery_winners (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  lid TEXT NOT NULL,
  pid TEXT NOT NULL,
  cid TEXT NOT NULL,
  floor INTEGER NOT NULL,
  uid TEXT NOT NULL,
  username TEXT NOT NULL,
  rank INTEGER NOT NULL DEFAULT 1,
  FOREIGN KEY (lid) REFERENCES lotteries(lid) ON DELETE CASCADE,
  FOREIGN KEY (pid) REFERENCES posts(pid) ON DELETE CASCADE,
  FOREIGN KEY (uid) REFERENCES users(uid) ON DELETE CASCADE,
  UNIQUE (lid, uid)
);

CREATE INDEX IF NOT EXISTS idx_lotteries_pid_created_at ON lotteries(pid, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_lotteries_created_at ON lotteries(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_lottery_winners_lid ON lottery_winners(lid, rank ASC);
CREATE INDEX IF NOT EXISTS idx_lottery_winners_pid ON lottery_winners(pid);
CREATE INDEX IF NOT EXISTS idx_lottery_winners_uid ON lottery_winners(uid);
