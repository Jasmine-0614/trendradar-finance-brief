"""One Cloud Run execution. All durable data are in a private bucket."""
import json
import os
import re
import sys
import time
from pathlib import Path
from urllib.parse import quote
import requests
import markets as m

STATE = 'runtime/state.json'
CACHE = ('finance-sent.cache', 'fred-sent.cache')
OUTPUT = Path('output')

def encode(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(',', ':')).encode()

def require(ok, label):
    if not ok:
        raise RuntimeError(label)

class Bucket:
    """Authenticated JSON API. The attached identity has access to this bucket only."""
    def __init__(self, name):
        require(re.fullmatch(r'[a-z0-9-]{3,63}', name), 'bucket name')
        self.path = '/storage/v1/b/' + name + '/o'
        self.session = requests.Session()
        self.session.trust_env = False
        token = self.session.get(
            'http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token',
            headers={'Metadata-Flavor': 'Google'}, timeout=8, allow_redirects=False)
        require(token.status_code == 200 and token.headers.get('Metadata-Flavor') == 'Google', 'identity')
        self.session.headers['Authorization'] = 'Bearer ' + token.json()['access_token']

    def call(self, method, path, **kw):
        for n in range(4):
            try:
                response = self.session.request(method, 'https://storage.googleapis.com'+path,
                    allow_redirects=False, timeout=(8, 50), **kw)
                if response.status_code not in (408,429,500,502,503,504) or n == 3:
                    return response
            except (requests.Timeout, requests.ConnectionError):
                if n == 3:
                    raise
            time.sleep(2**n)

    def get(self, name, optional=False):
        r = self.call('GET', self.path+'/'+quote(name,safe=''), params={'alt':'media'})
        if r.status_code == 404 and optional:
            return None
        require(r.status_code == 200, 'read '+name+' '+str(r.status_code))
        return r.content

    def put(self, name, body, create=False):
        p = {'uploadType':'media', 'name':name}
        if create:
            p['ifGenerationMatch'] = '0'
        r = self.call('POST','/upload'+self.path,params=p, data=body,
                      headers={'Content-Type':'application/octet-stream'})
        if create and r.status_code == 412:
            return False
        require(r.status_code in (200,201), 'write '+name+' '+str(r.status_code))
        return True

def verify(bucket):
    targets = m.bark_targets()
    key = m.read_private(m.ai_keyfile)
    m.read_private(m.fred_keyfile)
    probe = os.urandom(24)
    bucket.put('checks/storage.bin', probe)
    require(bucket.get('checks/storage.bin') == probe, 'storage roundtrip')
    print('Storage OK. Checking FRED, news and AI.', flush=True)
    rows, status = m._tr_fred_api_fetch('PAYEMS')
    require(rows and status=='ok', 'FRED API '+status)
    audit = m.collect()
    require(audit['items'] and audit['coverage'], 'no usable market channels')
    sample = dict(rows[0],topic='美国宏观')
    with m.quiet():
        ai = m.make_ai(key,1)
    notes = m.partition(ai.client,[sample],m.review,1)
    require(len(notes)==1 and notes[0].get('path'), 'DeepSeek')
    stamp = m.stamp().isoformat(timespec='seconds')
    count = len(audit['coverage'])
    text = (f"云端连通性验证 · {stamp}\nGoogle Cloud 公网出口，FRED 和 DeepSeek 已响应。"
            f"\n覆盖 {count}/11 类，切换 {len(audit['switched'])} 个通道，缺失 {len(audit['gaps'])} 个通道。"
            "\n本消息只用于验证，未切换定时任务。")
    sent = {name:bool(m._send_bark(url,text,'TrendRadar · 云端验证').get('success'))
            for name,url in targets.items()}
    receipt = dict(time=stamp,version=m.VERSION,coverage=audit['coverage'],
                   switched=audit['switched'],gaps=audit['gaps'],bark=sent,
                   execution=os.getenv('CLOUD_RUN_EXECUTION','test'))
    bucket.put('checks/latest.json',encode(receipt))
    require(len(sent)==2 and all(sent.values()),'Bark')
    print('VERIFIED',stamp,'coverage',count,'accepted 2/2',flush=True)
    return 0

def scheduled(bucket, now):
    # A delayed trigger may start at any minute inside its scheduled Beijing hour.
    if now.hour not in (8,20):
        print('Skipped outside scheduled hours')
        return 0
    initial = json.loads(bucket.get(STATE))
    require(initial['schema']==1, 'state format')
    if initial['active'] is not True:
        print('Cloud schedule is not armed')
        return 0
    slot = now.strftime('%Y-%m-%d/%H')
    run_id = os.environ['CLOUD_RUN_EXECUTION']
    lock = 'slots/'+slot+'.json'
    if not bucket.put(lock,encode({'execution':run_id}),create=True):
        print('Duplicate slot skipped',slot)
        return 0
    m.folder.mkdir(mode=0o700,parents=True,exist_ok=True)
    for name in CACHE:
        data = initial[name]
        require(isinstance(data,dict),'state file')
        (m.folder/name).write_bytes(encode(data))
    db = OUTPUT/'news'/(now.strftime('%Y-%m-%d')+'.db')
    db_object = 'archive/'+db.relative_to(OUTPUT).as_posix()
    previous = bucket.get(db_object,optional=True)
    if previous is not None:
        db.parent.mkdir(parents=True,exist_ok=True)
        db.write_bytes(previous)

    def save_report(path):
        bucket.put('archive/ai-bark/'+path.name,path.read_bytes())

    # Keep a pre-send report and final receipts even on partial delivery.
    result = 4
    try:
        result = m.run(before_send=save_report)
    finally:
        new_state = {name:json.loads((m.folder/name).read_bytes()) for name in CACHE}
        bucket.put(STATE,encode(dict(new_state,schema=1,active=True,last_slot=slot)))
        for path in sorted(OUTPUT.rglob('*')):
            if path.is_file() and not path.is_symlink() and path.suffix in ('.json','.html','.txt','.db','.cache'):
                if path.name not in CACHE:
                    bucket.put('archive/'+path.relative_to(OUTPUT).as_posix(),path.read_bytes())
        bucket.put('results/'+slot+'.json',encode(dict(execution=run_id,code=result,
                   time=m.stamp().isoformat())))
    return result

def main(args):
    os.umask(0o077)
    if args not in (['verify'], ['scheduled']):
        raise ValueError('Choose verify or scheduled')
    bucket = Bucket(os.environ['TR_BUCKET'])
    if args == ['verify']:
        return verify(bucket)
    return scheduled(bucket,m.stamp())

if __name__ == '__main__':
    try:
        sys.exit(main(sys.argv[1:]))
    except Exception as exc:
        # Do not print request URLs, credential values or provider responses.
        error = str(exc) if type(exc) is RuntimeError and re.fullmatch(
            r'(identity|bucket name|storage roundtrip|FRED API [\w ]{1,30}|no usable market channels|DeepSeek|Bark|state file|state format|(read|write) [\w./-]+ \d{3})',str(exc)) else ''
        print('Cloud job failed',type(exc).__name__,error, file=sys.stderr)
        sys.exit(4)
