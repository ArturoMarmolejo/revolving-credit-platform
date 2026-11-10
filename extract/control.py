"""Per-source watermark control table: last watermark, run id, status, quarantine flag."""
import sqlite3
from datetime import datetime, timezone

DEFAULT_WM = "1970-01-01T00:00:00Z"
now = lambda: datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class SqliteControl:
    ph = "?"

    def __init__(self, path):
        self.con = sqlite3.connect(path)
        self.con.execute("""CREATE TABLE IF NOT EXISTS extract_control(
          source TEXT, resource TEXT, watermark TEXT, run_id TEXT, status TEXT, rows INTEGER, pages INTEGER,
          retries INTEGER, quarantine INTEGER DEFAULT 0, started_at TEXT, finished_at TEXT,
          PRIMARY KEY(source, resource))""")

    def _q(self, sql):
        return sql.replace("%s", self.ph)

    def get(self, source, resource):
        cur = self.con.cursor()
        cur.execute(self._q("SELECT watermark, quarantine FROM extract_control WHERE source=%s AND resource=%s"), (source, resource))
        row = cur.fetchone()
        return (row[0], bool(row[1])) if row else (DEFAULT_WM, False)

    def start(self, source, resource, run_id):
        cur = self.con.cursor()
        cur.execute(self._q("""INSERT INTO extract_control(source,resource,watermark,run_id,status,started_at)
          VALUES(%s,%s,%s,%s,'RUNNING',%s)
          ON CONFLICT(source,resource) DO UPDATE SET run_id=excluded.run_id, status='RUNNING', started_at=excluded.started_at"""),
            (source, resource, DEFAULT_WM, run_id, now()))
        self.con.commit()

    def finish(self, source, resource, status, watermark, rows, pages, retries):
        cur = self.con.cursor()
        cur.execute(self._q("""UPDATE extract_control SET status=%s, watermark=%s, rows=%s, pages=%s, retries=%s, finished_at=%s
          WHERE source=%s AND resource=%s"""), (status, watermark, rows, pages, retries, now(), source, resource))
        self.con.commit()
        
    def quarantine(self, source, resource, watermark):
        """Pause a source and roll its watermark back so the data is re-pulled after the fix."""
        cur = self.con.cursor()
        cur.execute(self._q("UPDATE extract_control SET quarantine=1, watermark=%s, status='QUARANTINED' WHERE source=%s AND resource=%s"),
                (watermark, source, resource))
        self.con.commit()

    def release(self, source, resource):
        cur = self.con.cursor()
        cur.execute(self._q("UPDATE extract_control SET quarantine=0, status='READY' WHERE source=%s AND resource=%s"), (source, resource))
        self.con.commit()


class PostgresControl(SqliteControl):
    ph = "%s"

    def __init__(self, dsn):
        import psycopg2
        self.con = psycopg2.connect(dsn)
        cur = self.con.cursor()
        cur.execute("CREATE SCHEMA IF NOT EXISTS control")
        cur.execute("""CREATE TABLE IF NOT EXISTS control.extract_control(
          source TEXT, resource TEXT, watermark TEXT, run_id TEXT, status TEXT, rows BIGINT, pages INT,
          retries INT, quarantine INT DEFAULT 0, started_at TEXT, finished_at TEXT,
          PRIMARY KEY(source, resource))""")
        self.con.commit()

    def _q(self, sql):
        return sql.replace("extract_control", "control.extract_control")


def make_control(dsn):
    return PostgresControl(dsn) if dsn.startswith("postgres") else SqliteControl(dsn)
