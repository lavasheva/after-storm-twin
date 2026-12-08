"""Educational twin: authenticated ingestion, SQLite history and calculations."""
import csv
import hmac
import io
import json
import math
import os
import re
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

ROOT = Path(__file__).parent
TOKEN = os.environ.get('TWIN_TOKEN', '')
SERVER_ID = str(uuid.uuid4())
DB_PATH = Path(os.environ.get('TWIN_DB', str(ROOT / 'data' / 'history.sqlite3')))
DB_PATH.parent.mkdir(parents=True, exist_ok=True)
KINDS = {'Excavator', 'Truck', 'Bulldozer', 'Crane'}


def connect():
    db = sqlite3.connect(str(DB_PATH), timeout=10)
    db.row_factory = sqlite3.Row
    return db


with connect() as db:
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('CREATE TABLE IF NOT EXISTS samples(session TEXT,seq INTEGER,source_time REAL,received REAL,payload TEXT,PRIMARY KEY(session,seq))')
    db.execute('CREATE INDEX IF NOT EXISTS sample_time ON samples(source_time)')


def number(value, low=-100000, high=100000):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or not low <= value <= high:
        raise ValueError('Invalid number')
    return value


def validate(data):
    if not isinstance(data, dict) or not isinstance(data.get('machines'), list) or len(data['machines']) > 16:
        raise ValueError('Invalid state')
    session = data.get('sessionId', 'legacy')
    if not isinstance(session, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,80}', session):
        raise ValueError('Invalid session')
    seq = data.get('sequence', 0)
    if type(seq) is not int or not 0 <= seq <= 10000000 or (session != 'legacy' and seq == 0):
        raise ValueError('Invalid sequence')
    stamp = data.get('timestamp', datetime.now(timezone.utc).isoformat())
    if not isinstance(stamp, str) or len(stamp) > 50:
        raise ValueError('Invalid timestamp')
    parsed = datetime.fromisoformat(stamp.replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('Timestamp requires timezone')
    result = dict(schemaVersion=2, sessionId=session, sequence=seq, timestamp=parsed.isoformat(), machines=[], city='Северная бухта')
    for key in ('completedTasks', 'supplies', 'soil'):
        if type(data.get(key)) is not int or not 0 <= data[key] <= 10000:
            raise ValueError('Invalid progress')
        result[key] = data[key]
    identifiers = set()
    for machine in data['machines']:
        if not isinstance(machine, dict) or not isinstance(machine.get('name'), str) or not 1 <= len(machine['name']) <= 100 or machine.get('kind') not in KINDS or type(machine.get('occupied')) is not bool:
            raise ValueError('Invalid machine')
        key = machine.get('id', machine['kind'])
        if not isinstance(key, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,80}', key) or key in identifiers:
            raise ValueError('Invalid machine identifier')
        identifiers.add(key)
        clean = dict(id=key, name=machine['name'], kind=machine['kind'], occupied=machine['occupied'])
        for field in ('x', 'y', 'z', 'speed'):
            clean[field] = number(machine.get(field))
        for field in ('yaw', 'boomAngle', 'stickAngle', 'bucketAngle', 'tipperAngle', 'turntableAngle'):
            clean[field] = number(machine.get(field, 0), -360, 360)
        for field in ('hookHeight', 'cableLength', 'trolleyDistance'):
            clean[field] = number(machine.get(field, 0))
        if type(machine.get('loadAttached', False)) is not bool:
            raise ValueError('Invalid load attachment')
        clean['loadAttached'] = machine.get('loadAttached', False)
        for field, cap in (('bucketLitres', 651), ('truckLitres', 4001), ('loadMassKg', 100000), ('loadedTotalLitres', 10000000), ('unloadedTotalLitres', 10000000)):
            clean[field] = number(machine.get(field, 0), 0, cap)
        result['machines'].append(clean)
    return result


def session_id(requested=None):
    if requested:
        return requested
    with connect() as db:
        row = db.execute('SELECT session FROM samples ORDER BY source_time DESC,seq DESC LIMIT 1').fetchone()
    return row[0] if row else None


def history(session=None, limit=None):
    sql = 'SELECT payload FROM samples WHERE session=? ORDER BY seq DESC'
    args = [session_id(session)]
    if limit is not None:
        sql += ' LIMIT ?'
        args.append(limit)
    with connect() as db:
        rows = db.execute(sql, args).fetchall()
    return [json.loads(row[0]) for row in reversed(rows)]


def append(snapshots):
    with connect() as db:
        for sample in snapshots:
            if sample['sequence'] == 0:
                sample['sequence'] = db.execute('SELECT COALESCE(MAX(seq),0)+1 FROM samples WHERE session=?', (sample['sessionId'],)).fetchone()[0]
            source = datetime.fromisoformat(sample['timestamp']).timestamp()
            db.execute('INSERT OR IGNORE INTO samples VALUES(?,?,?,?,?)', (sample['sessionId'], sample['sequence'], source, time.time(), json.dumps(sample, ensure_ascii=False, allow_nan=False)))
        key = snapshots[-1]['sessionId']
        sequences = [r[0] for r in db.execute('SELECT seq FROM samples WHERE session=? ORDER BY seq', (key,))]
    contiguous = 0
    for seq in sequences:
        if seq != contiguous + 1:
            break
        contiguous = seq
    return dict(ok=True, serverId=SERVER_ID, sessionId=key, storedCount=len(sequences), contiguousSequence=contiguous)


def metrics(session=None):
    records = history(session)
    machines, previous, observed = {}, None, 0
    for sample in records:
        current = {m['id']: m for m in sample['machines']}
        for key, machine in current.items():
            item = machines.setdefault(key, dict(id=key, name=machine['name'], kind=machine['kind'], operatorSeconds=0., activeSeconds=0., distanceMetres=0., loadedLitres=0., unloadedLitres=0.))
            item['loadedLitres'] = max(item['loadedLitres'], machine['loadedTotalLitres'])
            item['unloadedLitres'] = max(item['unloadedLitres'], machine['unloadedTotalLitres'])
        if previous:
            dt = (datetime.fromisoformat(sample['timestamp']) - datetime.fromisoformat(previous['timestamp'])).total_seconds()
            if 0 < dt <= 30 and sample['sequence'] == previous['sequence'] + 1:
                observed += dt
                for old in previous['machines']:
                    if old['id'] not in current:
                        continue
                    new, item = current[old['id']], machines[old['id']]
                    distance = math.sqrt(sum((new[k] - old[k]) ** 2 for k in ('x', 'y', 'z')))
                    if distance <= 15 * dt + 2:
                        item['distanceMetres'] += distance
                    if old['occupied']:
                        item['operatorSeconds'] += dt
                        changed = any(abs(new.get(k, 0) - old.get(k, 0)) > .2 for k in ('boomAngle', 'stickAngle', 'bucketAngle', 'tipperAngle', 'turntableAngle', 'bucketLitres', 'truckLitres', 'hookHeight', 'cableLength', 'trolleyDistance')) or new.get('loadAttached', False) != old.get('loadAttached', False)
                        if abs(old['speed']) > .05 or changed:
                            item['activeSeconds'] += dt
        previous = sample
    for item in machines.values():
        item['utilizationPercent'] = round(100 * item['activeSeconds'] / observed, 1) if observed else 0
        for key in ('operatorSeconds', 'activeSeconds', 'distanceMetres', 'loadedLitres', 'unloadedLitres'):
            item[key] = round(item[key], 2)
    return dict(sessionId=session_id(session), sampleCount=len(records), observedSeconds=round(observed, 2), loadedLitres=round(sum(m['loadedLitres'] for m in machines.values()), 2), unloadedLitres=round(sum(m['unloadedLitres'] for m in machines.values()), 2), machines=list(machines.values()))


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body, mime='application/json; charset=utf-8', download=False):
        if not isinstance(body, bytes):
            body = json.dumps(body, ensure_ascii=False, allow_nan=False).encode('utf-8')
        self.send_response(status)
        self.send_header('Content-Type', mime)
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-store')
        self.send_header('X-Content-Type-Options', 'nosniff')
        if download:
            self.send_header('Content-Disposition', 'attachment; filename="twin-history.csv"')
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self):
        url = urlsplit(self.path)
        query = parse_qs(url.query)
        session = query.get('sessionId', [None])[0]
        if url.path == '/':
            return self.reply(200, (ROOT / 'dashboard.html').read_bytes(), 'text/html; charset=utf-8')
        if url.path == '/api/health':
            return self.reply(200, dict(ok=True, serverId=SERVER_ID))
        if url.path == '/api/sessions':
            with connect() as db:
                rows = db.execute('SELECT session,MIN(source_time) first,MAX(source_time) last,COUNT(*) n FROM samples GROUP BY session ORDER BY last DESC LIMIT 30').fetchall()
            return self.reply(200, {'sessions': [dict(sessionId=r['session'], firstTimestamp=datetime.fromtimestamp(r['first'], timezone.utc).isoformat(), samples=r['n']) for r in rows]})
        if url.path == '/api/state':
            with connect() as db:
                row = db.execute('SELECT payload,received FROM samples WHERE session=? ORDER BY seq DESC LIMIT 1', (session_id(session),)).fetchone()
            state = json.loads(row[0]) if row else dict(city='Северная бухта', machines=[], completedTasks=0, supplies=0, soil=0)
            state.update(ageSeconds=round(max(0, time.time() - row[1]), 1) if row else None, serverId=SERVER_ID)
            return self.reply(200, state)
        if url.path == '/api/metrics':
            return self.reply(200, metrics(session))
        if url.path == '/api/history':
            try:
                limit = int(query.get('limit', ['600'])[0])
                if not 1 <= limit <= 5000:
                    raise ValueError()
            except ValueError:
                return self.reply(400, {'error': 'Invalid history limit'})
            return self.reply(200, dict(sessionId=session_id(session), samples=history(session, limit)))
        if url.path == '/api/export.csv':
            output = io.StringIO(newline='')
            columns = ['sessionId', 'sequence', 'timestamp', 'id', 'name', 'kind', 'x', 'y', 'z', 'speed', 'occupied', 'boomAngle', 'stickAngle', 'bucketAngle', 'tipperAngle', 'bucketLitres', 'truckLitres', 'loadMassKg', 'loadedTotalLitres', 'unloadedTotalLitres', 'hookHeight', 'cableLength', 'trolleyDistance', 'loadAttached']
            writer = csv.DictWriter(output, fieldnames=columns, extrasaction='ignore')
            writer.writeheader()
            for sample in history(session):
                for machine in sample['machines']:
                    row = dict(machine, sessionId=sample['sessionId'], sequence=sample['sequence'], timestamp=sample['timestamp'])
                    for key, value in row.items():
                        if isinstance(value, str) and value.startswith(('=', '+', '-', '@')):
                            row[key] = "'" + value
                    writer.writerow(row)
            return self.reply(200, output.getvalue().encode('utf-8-sig'), 'text/csv; charset=utf-8', True)
        return self.reply(404, {'error': 'Not found'})

    def do_POST(self):
        if self.path not in ('/api/state', '/api/batch'):
            return self.reply(404, {'error': 'Not found'})
        if TOKEN and not hmac.compare_digest(self.headers.get('Authorization', ''), 'Bearer ' + TOKEN):
            return self.reply(401, {'error': 'Unauthorized'})
        try:
            length = int(self.headers.get('Content-Length', '0'))
            maximum = 524288 if self.path == '/api/batch' else 65536
            if not 0 < length <= maximum:
                return self.reply(413, {'error': 'Payload size'})
            data = json.loads(self.rfile.read(length))
            if self.path == '/api/batch':
                if not isinstance(data, dict) or not isinstance(data.get('snapshots'), list) or not 1 <= len(data['snapshots']) <= 100:
                    raise ValueError('Invalid batch')
                snapshots = [validate(item) for item in data['snapshots']]
            else:
                snapshots = [validate(data)]
        except (ValueError, TypeError, OverflowError, UnicodeError):
            return self.reply(400, {'error': 'Invalid state'})
        return self.reply(200, append(snapshots))


if __name__ == '__main__':
    host = os.environ.get('TWIN_HOST', '127.0.0.1')
    if host not in ('127.0.0.1', 'localhost') and not TOKEN:
        raise SystemExit('Set TWIN_TOKEN before binding an external interface')
    print('Twin dashboard starting', flush=True)
    ThreadingHTTPServer((host, int(os.environ.get('PORT', '8790'))), Handler).serve_forever()
