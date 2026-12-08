"""Isolated integration tests: history, calculations, replay, restart and CSV."""
import copy
import csv
import io
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

with socket.socket() as probe:
    probe.bind(('127.0.0.1', 0))
    port = probe.getsockname()[1]
client = urllib.request.build_opener(urllib.request.ProxyHandler({}))
url = f'http://127.0.0.1:{port}'
process = None

def request(path, data=None, token='integration-test-only'):
    body = json.dumps(data).encode() if data is not None else None
    req = urllib.request.Request(url + path, data=body, headers={'Content-Type':'application/json', 'Authorization':'Bearer '+token})
    try:
        with client.open(req, timeout=5) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()

def get(path):
    code, body = request(path)
    assert code == 200, (path, code, body)
    return json.loads(body)

def start(database):
    global process
    env = dict(os.environ, PORT=str(port), TWIN_TOKEN='integration-test-only', TWIN_HOST='127.0.0.1', TWIN_DB=str(database))
    process = subprocess.Popen([sys.executable, str(Path(__file__).with_name('server.py'))], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    last_error=None
    for _ in range(120):
        if process.poll() is not None:
            raise AssertionError(process.stderr.read().decode())
        try:
            return get('/api/health')['serverId']
        except OSError as error:
            last_error=error
            time.sleep(.1)
    process.terminate();process.wait(timeout=5)
    raise AssertionError('Server did not start: '+str(last_error)+' '+process.stderr.read().decode())

def stop():
    process.terminate()
    process.wait(timeout=5)
    process.stderr.close()

with tempfile.TemporaryDirectory() as temporary:
    database = Path(temporary)/'history.sqlite3'
    try:
        server_id = start(database)
        assert request('/')[0] == 200
        assert get('/api/state')['ageSeconds'] is None
        base = dict(schemaVersion=2, sessionId='test-session', sequence=1, timestamp='2026-12-08T10:00:00+00:00', completedTasks=2, supplies=3, soil=8,
                    machines=[dict(id='Truck', name='Самосвал', kind='Truck', x=0, y=.23, z=-80, speed=1, occupied=True, truckLitres=650, loadMassKg=780, loadedTotalLitres=650, unloadedTotalLitres=0)])
        assert request('/api/state', base, token='wrong')[0] == 401
        assert request('/api/batch', {'snapshots':[base]}, token='wrong')[0] == 401
        assert request('/api/state', {'machines':[]})[0] == 400
        for value in (float('nan'), float('inf'), True):
            bad=copy.deepcopy(base);bad['machines'][0]['x']=value
            assert request('/api/state', bad)[0] == 400
        bad=copy.deepcopy(base);bad['machines'].append(bad['machines'][0])
        assert request('/api/state', bad)[0] == 400
        samples=[]
        for i in range(3):
            sample=copy.deepcopy(base);sample.update(sequence=i+1,timestamp=f'2026-12-08T10:00:{i*5:02d}+00:00')
            sample['machines'][0].update(x=i*5,loadedTotalLitres=(i+1)*650,truckLitres=min((i+1)*650,1300),loadMassKg=min((i+1)*650,1300)*1.2,unloadedTotalLitres=650 if i==2 else 0)
            samples.append(sample)
        code, reply=request('/api/state',samples[2]);assert code==200 and json.loads(reply)['contiguousSequence']==0
        code, reply=request('/api/batch',{'snapshots':samples[:2]});assert code==200 and json.loads(reply)['contiguousSequence']==3
        assert request('/api/batch',{'snapshots':samples})[0]==200
        query='?sessionId=test-session'
        stats=get('/api/metrics'+query)
        assert stats['sampleCount']==3 and stats['loadedLitres']==1950 and stats['unloadedLitres']==650,stats
        m=stats['machines'][0]
        assert m['operatorSeconds']==10 and m['activeSeconds']==10 and m['distanceMetres']==10 and m['utilizationPercent']==100,m
        state=get('/api/state'+query)
        assert state['sequence']==3 and state['machines'][0]['truckLitres']==1300
        assert get('/api/sessions')['sessions'][0]['samples']==3
        assert len(get('/api/history'+query+'&limit=2')['samples'])==2
        assert request('/api/history?limit=0')[0]==400
        assert request('/api/batch',{'snapshots':[base,{}]})[0]==400
        assert get('/api/metrics'+query)['sampleCount']==3
        code, body=request('/api/export.csv'+query)
        rows=list(csv.DictReader(io.StringIO(body.decode('utf-8-sig'))))
        assert code==200 and len(rows)==3 and float(rows[-1]['loadedTotalLitres'])==1950
        assert request('/missing')[0]==404
        stop();new_id=start(database)
        assert new_id!=server_id and get('/api/metrics'+query)['sampleCount']==3
        assert get('/api/state'+query)['sequence']==3
        print('PASS authenticated ingestion, strict validation, atomic batch, gap replay, duplicate suppression')
        print('PASS 1950 L loaded / 650 L unloaded, 10 seconds work, 10 metres distance, history selection and CSV')
        print('PASS SQLite history survives server restart, latest state preserved, server identity changes')
    finally:
        if process and process.poll() is None:
            stop()
