#!/usr/bin/env python3
"""Bounded, private differential fault campaign; no production files or shared servers touched."""
import argparse, contextlib, hashlib, io, json, os, random, re, shutil, socket, struct, subprocess, tarfile, threading, time
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
OUT=ROOT/'audit/faults/results'
ZREV='163f8ab28d63da9767444f39f3b7cdcd98d4a2a7'
RREV='cb32876970b63e55710cc3871e37e48df8eb1f06'

def port():
    with socket.socket() as s:s.bind(('127.0.0.1',0));return s.getsockname()[1]

def until(fn, seconds=5):
    end=time.monotonic()+seconds
    while time.monotonic()<end:
        v=fn()
        if v:return v
        time.sleep(.015)
    raise TimeoutError('condition did not become true')

def frame(buf):
    end=buf.find(b'\r\n')
    if end<0:return None
    line=bytes(buf[:end]); parts=line.split(); n=end+2
    if parts and parts[0] in (b'PUB',b'HPUB',b'MSG',b'HMSG'):
        length=int(parts[-1]); n+=length+2
        if len(buf)<n:return None
        payload=bytes(buf[end+2:n-2])
    else:payload=b''
    packet=bytes(buf[:n]);del buf[:n]
    return packet,parts,payload

class Wire:
    def __init__(self,p):
        self.s=socket.create_connection(('127.0.0.1',p),timeout=2); self.s.settimeout(2);self.buf=bytearray();self.rid=0
        self.recv();self.send(b'CONNECT {"verbose":false,"pedantic":true,"headers":true,"no_responders":true}\r\nPING\r\n'); self.barrier(sent=True)
    def close(self):self.s.close()
    def send(self,b):self.s.sendall(b)
    def recv(self):
        while True:
            f=frame(self.buf)
            if f:
                if f[1] and f[1][0]==b'PING': self.send(b'PONG\r\n');continue
                return f
            b=self.s.recv(65536)
            if not b:raise EOFError('wire EOF')
            self.buf.extend(b)
    def barrier(self,sent=False):
        if not sent:self.send(b'PING\r\n')
        while self.recv()[1][0]!=b'PONG':pass
    def pub(self,subject,payload=b'',reply=None):
        self.send(b'PUB '+subject.encode()+(b' '+reply.encode() if reply else b'')+b' '+str(len(payload)).encode()+b'\r\n'+payload+b'\r\n')
    def request(self,subject,payload=b''):
        self.rid+=1;inbox=f'_INBOX.audit.control.{self.rid}'
        self.send(f'SUB {inbox} {self.rid}\r\n'.encode());self.pub(subject,payload,inbox)
        while True:
            f=self.recv()
            if f[1][0]==b'-ERR':raise RuntimeError(f[0].decode())
            if f[1][0] in (b'MSG',b'HMSG') and f[1][1].decode()==inbox:
                self.send(f'UNSUB {self.rid}\r\n'.encode())
                return f[2]
    def api(self,tail,obj=None):
        result=json.loads(self.request('$JS.API.'+tail,json.dumps(obj).encode() if obj is not None else b''))
        return result
    def __enter__(self):return self
    def __exit__(self,*_):self.close()

class Server:
    def __init__(self,d,scenario):
        self.port=port();self.d=d;self.proc=None
        self.config=f'listen: 127.0.0.1:{self.port}\nmax_payload: 2097152\njetstream {{ store_dir: "{d}/store" }}\n'
        if scenario=='auth_wrong':self.config+='authorization { token: "audit-good-token" }\n'
        self.ca=None
        if scenario.startswith('tls_'):
            def openssl(*cmd): subprocess.run(['openssl',*cmd],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,check=True,timeout=10)
            openssl('req','-x509','-newkey','rsa:2048','-nodes','-keyout',str(d/'ca-key.pem'),'-out',str(d/'ca.pem'),'-days','2','-subj','/CN=Audit CA','-addext','basicConstraints=critical,CA:TRUE','-addext','keyUsage=critical,keyCertSign,cRLSign')
            openssl('req','-new','-newkey','rsa:2048','-nodes','-keyout',str(d/'key.pem'),'-out',str(d/'server.csr'),'-subj','/CN=localhost')
            (d/'server.ext').write_text('basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost\n')
            openssl('x509','-req','-in',str(d/'server.csr'),'-CA',str(d/'ca.pem'),'-CAkey',str(d/'ca-key.pem'),'-CAcreateserial','-out',str(d/'cert.pem'),'-days','2','-extfile',str(d/'server.ext'))
            self.ca=str(d/'ca.pem');self.config+=f'tls {{ cert_file: "{d}/cert.pem", key_file: "{d}/key.pem" }}\n'
        (d/'server.conf').write_text(self.config);self.start()
    def start(self):
        self.log=(self.d/'server.log').open('ab');self.proc=subprocess.Popen(['nats-server','-c',str(self.d/'server.conf')],stdout=self.log,stderr=subprocess.STDOUT)
        def ready():
            if self.proc.poll() is not None:raise RuntimeError('private server exited')
            try:
                with socket.create_connection(('127.0.0.1',self.port),timeout=.1):return True
            except OSError:return False
        until(ready)
    def stop(self):
        if self.proc is not None:
            self.proc.terminate()
            try:self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:self.proc.kill();self.proc.wait(timeout=2)
            self.log.close();self.proc=None
    def restart(self):self.stop();time.sleep(.12);self.start()

class Proxy:
    def __init__(self,backend,scenario):
        self.port=port();self.backend=backend;self.scenario=scenario;self.stop=threading.Event();self.events=[];self.sockets=[];self.threads=[];self.lock=threading.Lock();self.confirm=None
        self.listener=socket.socket();self.listener.bind(('127.0.0.1',self.port));self.listener.listen();self.listener.settimeout(.1)
        self.thread(self.accept)
    def thread(self,fn,*args):
        t=threading.Thread(target=fn,args=args,daemon=True);self.threads.append(t);t.start()
    def accept(self):
        while not self.stop.is_set():
            try:c,_=self.listener.accept()
            except socket.timeout:continue
            except OSError:return
            try:b=socket.create_connection(('127.0.0.1',self.backend),timeout=1)
            except OSError:c.close();continue
            with self.lock:self.sockets.extend([c,b])
            c.settimeout(.1);b.settimeout(.1);self.thread(self.pump,c,b,'out');self.thread(self.pump,b,c,'in')
    def pump(self,src,dst,direction):
        buf=bytearray()
        try:
            while not self.stop.is_set():
                try:data=src.recv(65536)
                except socket.timeout:continue
                if not data:break
                buf.extend(data)
                while True:
                    f=frame(buf)
                    if f is None:break
                    packet,parts,payload=f;drop=False
                    if self.scenario=='ack_loss' and direction=='out' and parts[0] in (b'PUB',b'HPUB') and parts[1].startswith(b'$JS.ACK.') and not self.events:
                        drop=True;self.events.append({'fault':'drop_consumer_ack','subject':parts[1].decode()})
                    if self.scenario=='ack_confirmation_loss':
                        if direction=='out' and parts[0]==b'PUB' and parts[1].startswith(b'$JS.ACK.') and len(parts)==4:self.confirm=parts[2]
                        if direction=='in' and parts[0] in (b'MSG',b'HMSG') and parts[1]==self.confirm and not self.events:drop=True;self.events.append({'fault':'drop_ack_confirmation'})
                    if self.scenario=='publish_ack_loss' and direction=='in' and parts[0] in (b'MSG',b'HMSG') and not self.events:
                        try:obj=json.loads(payload)
                        except (ValueError,UnicodeDecodeError):obj={}
                        if obj.get('stream')=='AUDIT' and obj.get('seq')==1:drop=True;self.events.append({'fault':'drop_publish_ack','seq':1})
                    if not drop:dst.sendall(packet)
        except (OSError,ValueError):pass
        finally:
            for s in (src,dst):
                with contextlib.suppress(OSError):s.shutdown(socket.SHUT_RDWR)
                s.close()
    def cut(self):
        self.events.append({'fault':'reset_connections'})
        with self.lock:
            for s in self.sockets:
                with contextlib.suppress(OSError):s.setsockopt(socket.SOL_SOCKET,socket.SO_LINGER,struct.pack('ii',1,0));s.close()
    def close(self):
        self.stop.set();self.listener.close();self.cut()
        for t in self.threads:t.join(timeout=1)

class Fake:
    def __init__(self,scenario):
        self.port=port();self.scenario=scenario;self.stop=threading.Event();self.active=threading.Event();self.subscribed=threading.Event();self.unsub=threading.Event();self.lock=threading.Lock();self.events=[];self.conn=None;self.sid=None
        self.listener=socket.socket();self.listener.bind(('127.0.0.1',self.port));self.listener.listen();self.listener.settimeout(.1)
        self.t=threading.Thread(target=self.run,daemon=True);self.t.start()
    def send(self,b):
        with self.lock:
            if self.conn:self.conn.sendall(b)
    def message(self,payload=b'x',headers=None):
        if headers is None:return f'MSG audit.data {self.sid} {len(payload)}\r\n'.encode()+payload+b'\r\n'
        return f'HMSG audit.data {self.sid} {len(headers)} {len(headers)+len(payload)}\r\n'.encode()+headers+payload+b'\r\n'
    def run(self):
        try:
            while not self.stop.is_set():
                try:self.conn,_=self.listener.accept();break
                except socket.timeout:continue
            if self.stop.is_set():return
            self.conn.settimeout(.1)
            if self.scenario!='stalled_info':self.send(b'INFO {"server_id":"audit","version":"2.15.4","go":"go1","host":"127.0.0.1","port":4222,"headers":true,"max_payload":2097152,"proto":1}\r\n')
            buf=bytearray()
            while not self.stop.is_set():
                if self.scenario=='backpressure' and self.active.is_set():time.sleep(.02);continue
                try:data=self.conn.recv(65536)
                except socket.timeout:continue
                if not data:return
                buf.extend(data)
                while True:
                    f=frame(buf)
                    if f is None:break
                    _,parts,_=f
                    if not parts:continue
                    if parts[0]==b'SUB' and parts[1]==b'audit.data':self.sid=parts[-1].decode();self.subscribed.set()
                    if parts[0]==b'UNSUB' and self.scenario=='drain' and not self.unsub.is_set():
                        self.unsub.set();self.events.append({'fault':'late_delivery_scheduled_after_unsub','delay_ms':150});threading.Thread(target=self.late,daemon=True).start()
                    if parts[0]==b'PING':
                        if self.scenario=='backpressure':self.send(b'PONG\r\n');self.active.set()
                        elif self.scenario in ('stalled_info','stalled_pong'):pass
                        elif self.scenario=='blackhole' and self.active.is_set():self.events.append({'fault':'withheld_pong'})
                        elif self.active.is_set() and self.scenario in ('fragmented','early_delivery','truncated','unterminated'):pass
                        elif self.scenario=='drain' and self.unsub.is_set():pass
                        else:self.send(b'PONG\r\n')
        except (OSError,ValueError):pass
    def late(self):
        time.sleep(.15)
        try:self.send(self.message()+b'PONG\r\nPONG\r\n');self.events.append({'fault':'delayed_pre_unsub_delivery','delay_ms':150})
        except OSError:self.events.append({'observation':'connection_closed_before_late_delivery'})
    def inject(self):
        self.active.set();s=self.scenario
        if s in ('blackhole','drain','backpressure','stalled_info','stalled_pong'):return
        until(self.subscribed.is_set)
        sid=self.sid
        if s=='fragmented':
            packets=[self.message(str(i).encode(),b'NATS/1.0\r\nX-Audit: yes\r\n\r\n' if i%2 else None) for i in range(20)]
            data=b''.join(packets);rng=random.Random(163)
            while data:
                n=rng.choice([1,1,2,3,7,31]);self.send(data[:n]);data=data[n:];time.sleep(.0002)
            self.events.append({'fault':'seeded_fragmentation','seed':163,'messages':20});self.active.clear()
        elif s=='empty':self.send(self.message(b''))
        elif s=='early_delivery':self.send(f'MSG audit.data {sid} 1\r\nx'.encode());time.sleep(.15);self.events.append({'fault':'EOF_before_trailer'});self.conn.shutdown(socket.SHUT_RDWR)
        elif s=='truncated':self.send(f'MSG audit.data {sid} 20\r\nshort'.encode());time.sleep(.1);self.conn.shutdown(socket.SHUT_RDWR);self.events.append({'fault':'EOF_in_body'})
        elif s=='malformed_trailer':self.send(f'MSG audit.data {sid} 1\r\nxZZ\r\n'.encode());self.events.append({'fault':'invalid_trailer'})
        elif s=='surplus':self.send(f'MSG audit.data {sid} reply 1 extra\r\nx\r\n'.encode())
        elif s=='tabs':self.send(f'MSG audit.data\t{sid}\t1\r\nx\r\n'.encode())
        elif s=='lowercase':self.send(b'ping\r\n'+self.message())
        elif s=='header_length':self.send(f'HMSG audit.data {sid} 10 1\r\nx\r\n'.encode())
        elif s=='overflow':self.send(f'MSG audit.data {sid} 184467440737095516160\r\n'.encode())
        elif s=='unterminated':self.send(b'INFO {'+b' '*8192);time.sleep(.1);self.conn.shutdown(socket.SHUT_RDWR)
    def close(self):
        self.stop.set();self.listener.close()
        if self.conn:
            with contextlib.suppress(OSError):self.conn.shutdown(socket.SHUT_RDWR)
            self.conn.close()
        self.t.join(timeout=1)

class Echo:
    def __init__(self,p):
        self.w=Wire(p);self.w.send(b'SUB audit.echo 1\r\nSUB audit.silent 2\r\n');self.w.barrier();self.stop=threading.Event();self.w.s.settimeout(.1);self.count=0
        self.t=threading.Thread(target=self.run,daemon=True);self.t.start()
    def run(self):
        while not self.stop.is_set():
            try:f=self.w.recv()
            except socket.timeout:continue
            except (OSError,EOFError):return
            if f[1][0]==b'MSG' and f[1][1]==b'audit.echo':self.w.pub(f[1][3].decode(),f[2]);self.count+=1
    def close(self):self.stop.set();self.w.close();self.t.join(timeout=1)

FAKE=['fragmented','empty','early_delivery','truncated','malformed_trailer','surplus','tabs','lowercase','header_length','overflow','unterminated','drain','blackhole','backpressure','stalled_info','stalled_pong']
REAL=['concurrent','cancel','slow','restart_core','restart_proxy','restart_pull','mem_restart','ack_control','ack_loss','publish_ack_loss','ack_confirmation_loss','auth_wrong','tls_valid','tls_unknown','tls_mismatch']

def build(args, transform_zig=None):
    zig=args.zig_work;zig.mkdir(exist_ok=True,parents=True)
    archive=subprocess.check_output(['git','archive','HEAD' if args.zig_worktree else ZREV],cwd=ROOT)
    with tarfile.open(fileobj=io.BytesIO(archive)) as t:t.extractall(zig,filter='data')
    if args.zig_worktree:
        for path in subprocess.check_output(['git','diff','HEAD','--name-only','--diff-filter=ACMRT','--','src','tests','build.zig','build.zig.zon'],cwd=ROOT,text=True).splitlines():
            (zig/path).parent.mkdir(exist_ok=True,parents=True)
            shutil.copyfile(ROOT/path,zig/path)
    if transform_zig is not None:transform_zig(zig)
    f=zig/'src/connection.zig';f.write_bytes(f.read_bytes()+b'\n'+(ROOT/'audit/faults/worker.zig.inc').read_bytes())
    env=os.environ.copy();env['TEST_FILTER']='doesnotexist'
    with (OUT/'zig-build.log').open('w') as log:subprocess.run(['zig','build','test-unit'],cwd=zig,env=env,stdout=log,stderr=subprocess.STDOUT,check=True,timeout=180)
    # Capture the executable from the build cache; subsequent cases run it directly.
    candidates=[f for f in (zig/'.zig-cache/o').glob('*/test') if f.is_file()]
    args.zig_binary=max(candidates,key=lambda f:f.stat().st_mtime)
    if 'rust' not in args.clients:return
    assert subprocess.check_output(['git','rev-parse','HEAD'],cwd=args.rust_repo,text=True).strip()==RREV
    assert (args.rust_repo/'Cargo.lock').read_bytes()==(ROOT/'audit/rust-Cargo.lock').read_bytes()
    f=args.rust_repo/'async-nats/examples/audit_fault.rs'
    if f.exists() and f.read_bytes()!=(ROOT/'audit/faults/worker.rs').read_bytes():raise RuntimeError('existing reference example differs')
    f.write_bytes((ROOT/'audit/faults/worker.rs').read_bytes())
    env=os.environ.copy();env['RUSTUP_HOME']=str(args.rustup_home)
    with (OUT/'rust-build.log').open('w') as log:subprocess.run(['cargo','+1.89.0','build','-p','async-nats','--locked','--example','audit_fault'],cwd=args.rust_repo,env=env,stdout=log,stderr=subprocess.STDOUT,check=True,timeout=180)

def run_one(args,client,scenario,iteration):
    d=OUT/f'{scenario}-{client}-{iteration}'
    if d.exists():shutil.rmtree(d)
    d.mkdir(parents=True,exist_ok=True)
    result={'scenario':scenario,'client':client,'iteration':iteration,'revision':ZREV if client=='zig' else RREV,'server_version':'2.15.4','observations':[]}
    server=proxy=fake=echo=proc=None;log=None;t0=time.monotonic()
    try:
        if scenario in FAKE:fake=Fake(scenario);p=fake.port
        else:
            server=Server(d,scenario);p=server.port
            if scenario not in ('auth_wrong','tls_valid','tls_unknown','tls_mismatch'):
                if scenario in ('concurrent','cancel'):echo=Echo(p)
                if scenario in ('ack_control','ack_loss','publish_ack_loss','ack_confirmation_loss','restart_pull','mem_restart'):
                    with Wire(p) as w:
                        stream=w.api('STREAM.CREATE.AUDIT',{'name':'AUDIT','subjects':['audit.data'],'storage':'file','num_replicas':1,'duplicate_window':60_000_000_000})
                        assert 'error' not in stream,stream
                        consumer=w.api('CONSUMER.DURABLE.CREATE.AUDIT.D',{'stream_name':'AUDIT','config':{'durable_name':'D','ack_policy':'explicit','ack_wait':300_000_000,'max_deliver':5,'mem_storage':scenario=='mem_restart'}})
                        assert 'error' not in consumer,consumer
                        if scenario not in ('publish_ack_loss','restart_pull','mem_restart'):assert json.loads(w.request('audit.data',b'original'))['seq']==1
                proxy=Proxy(p,scenario);p=proxy.port
        host='localhost' if scenario in ('tls_valid','tls_unknown') else '127.0.0.1'
        url=f'{"tls" if scenario.startswith("tls_") else "nats"}://{host}:{p}'
        cfg={'url':url,'scenario':'restart_core' if scenario=='restart_proxy' else scenario,'ca':server.ca if server and scenario in ('tls_valid','tls_mismatch') else None,'token':'audit-wrong-token' if scenario=='auth_wrong' else None}
        (d/'runtime.json').write_text(json.dumps(cfg,indent=2)+'\n')
        cwd=args.zig_work if client=='zig' else args.rust_repo
        (cwd/'audit-runtime.json').write_text(json.dumps(cfg))
        env=os.environ.copy();env.update(TEST_FILTER='audit fault worker',TEST_VERBOSE='true',TEST_LOG_CAPTURE='false')
        cmd=[str(args.zig_binary)] if client=='zig' else [str(args.rust_repo/'target/debug/examples/audit_fault')]
        log=(d/'worker.log').open('w');proc=subprocess.Popen(cmd,cwd=cwd,env=env,stdout=log,stderr=subprocess.STDOUT)
        text=lambda:(d/'worker.log').read_text(errors='replace')
        def marker(m):
            if m in text():return True
            if proc.poll() is not None:raise RuntimeError('worker exited before '+m)
            return False
        if scenario not in ('stalled_info','stalled_pong','tls_valid','tls_unknown','tls_mismatch','auth_wrong','concurrent','cancel','backpressure','publish_ack_loss'):
            until(lambda:marker('AUDIT READY'),8)
        if fake:
            if scenario not in ('stalled_info','stalled_pong','backpressure'):fake.inject()
        elif scenario=='slow':
            with Wire(server.port) as w:
                for _ in range(64):w.pub('audit.data',b'x')
                w.barrier()
        elif scenario in ('restart_core','restart_proxy'):
            with Wire(server.port) as w:w.pub('audit.data',b'before');w.barrier()
            until(lambda:marker('AUDIT FIRST before'));old=text().count('AUDIT RESTORED')
            if scenario=='restart_core':server.restart()
            else:proxy.cut()
            until(lambda:text().count('AUDIT RESTORED')>old,5)
            # Local Rust flush is not a server barrier. Inspect actual restored interest.
            time.sleep(.1)
            with Wire(server.port) as w:w.pub('audit.data',b'after');w.barrier()
        elif scenario in ('restart_pull','mem_restart'):
            # Ensure NEXT reached the broker before disrupting it.
            until(lambda:WireInfo(server.port).get('num_waiting',0)>0)
            old=text().count('AUDIT RESTORED');server.restart()
            with Wire(server.port) as w:result['consumer_after_restart']=w.api('CONSUMER.INFO.AUDIT.D')
            until(lambda:'AUDIT REISSUING' in text() or proc.poll() is not None,5)
            with Wire(server.port) as w:result['published_after_restart']=json.loads(w.request('audit.data',b'after'))
        proc.wait(timeout=12);result['exit_code']=proc.returncode
        result['observations']=[line for line in text().splitlines() if line.startswith('AUDIT ')]
        if server and scenario in ('ack_control','ack_loss','publish_ack_loss','ack_confirmation_loss','restart_pull','mem_restart'):
            time.sleep(.1)
            with Wire(server.port) as w:result['consumer_final']=w.api('CONSUMER.INFO.AUDIT.D');result['stream_final']=w.api('STREAM.INFO.AUDIT')
        if echo:result['echo_replies']=echo.count
    except Exception as e:
        result['harness_error']=repr(e)
        if proc and proc.poll() is None:proc.kill();proc.wait(timeout=2)
        if proc:result['exit_code']=proc.returncode
        if (d/'worker.log').exists():result['observations']=[l for l in (d/'worker.log').read_text(errors='replace').splitlines() if l.startswith('AUDIT ')]
    finally:
        if log:log.close()
        if fake:
            if scenario=='drain':time.sleep(.2)
            result['fault_events']=list(fake.events);fake.close()
        if echo:echo.close()
        if proxy:result['fault_events']=list(proxy.events);proxy.close()
        if server:
            result['server_config']=server.config;server.stop()
            for private in ('key.pem','ca-key.pem'):(d/private).unlink(missing_ok=True)
            shutil.rmtree(d/'store',ignore_errors=True)
        result['elapsed_seconds']=round(time.monotonic()-t0,3)
        result['cleanup']={'worker_reaped':proc is None or proc.poll() is not None,'server_reaped':server is None or server.proc is None}
        (d/'result.json').write_text(json.dumps(result,indent=2)+'\n')
    return result

def WireInfo(p):
    with Wire(p) as w:return w.api('CONSUMER.INFO.AUDIT.D')

def verdict(r):
    if 'harness_error' in r or r.get('exit_code')!=0:return 'harness_error'
    s=r['scenario'];o='\n'.join(r['observations'])
    def has(x):return x in o
    m=re.search(r'AUDIT RECEIVED (\d+)',o);n=int(m[1]) if m else None
    if s=='fragmented':
        data=[int(v) for v in re.findall(r'AUDIT MESSAGE \d+ BYTES \d+ HEADER (?:yes|-) DATA (\d+)',o)]
        ok=n==20 and data==list(range(20)) and o.count('HEADER yes DATA')==10
    elif s=='empty':ok=n==1 and has('BYTES 0')
    elif s in ('early_delivery','truncated','malformed_trailer','surplus','header_length','overflow','unterminated'):ok=n==0
    elif s in ('tabs','lowercase','drain'):ok=n==1
    elif s=='blackhole':ok=has('STATUS connection_failed') or has('STATUS Disconnected') or has('STATUS Closed')
    elif s=='backpressure':
        m=re.search(r'PRESSURE_ACCEPTED (\d+)',o);ok=has('CLOSED_UNDER_PRESSURE') and m is not None and 0<int(m[1])<1000
    elif s in ('stalled_info','stalled_pong','auth_wrong','tls_unknown','tls_mismatch'):ok=has('CONNECT_ERROR')
    elif s=='tls_valid':ok=has('CONNECTED') and not has('CONNECT_ERROR')
    elif s=='concurrent':ok=has('COMPLETED 80') and r.get('echo_replies')==80
    elif s=='cancel':ok=has('CANCELED 20') and r.get('echo_replies')==1 and (r['client']!='zig' or has('PENDING 0'))
    elif s=='slow':ok=n==8 and has('DROPPED 56')
    elif s in ('restart_core','restart_proxy'):ok=has('FIRST before') and has('SECOND after')
    elif s=='restart_pull':ok=has('REISSUING') and has('FETCHED 1') and has('ACK_RETURNED SEQ 1')
    elif s=='mem_restart':
        return 'configuration_effect' if r.get('consumer_after_restart',{}).get('error',{}).get('err_code')==10014 and not has('FETCHED 1') else 'unexplained_difference'
    elif s in ('ack_loss','ack_control','ack_confirmation_loss','publish_ack_loss'):
        pending=r.get('consumer_final',{}).get('num_ack_pending');messages=r.get('stream_final',{}).get('state',{}).get('messages')
        if s=='ack_loss':ok=has('REDELIVERY_SEQ 1 DELIVERIES 2') and pending==0 and len(r.get('fault_events',[]))==1
        elif s=='ack_control':ok=not has('REDELIVERED 1') and pending==0
        elif s=='ack_confirmation_loss':ok=has('CONFIRM_RESULT Err') and pending==0 and len(r.get('fault_events',[]))==1
        else:ok=has('FIRST_ACK_ERROR') and has('RETRY_SEQ 1 DUPLICATE true') and messages==1 and len(r.get('fault_events',[]))==1
    else:return 'unclassified'
    return 'contract_met' if ok else 'contract_not_met'

def main():
    global OUT,ZREV
    p=argparse.ArgumentParser();p.add_argument('--output-dir',type=Path);p.add_argument('--zig-worktree',action='store_true');p.add_argument('--clients',nargs='+',choices=['zig','rust'],default=['zig','rust']);p.add_argument('--zig-work',type=Path,default=Path('/private/tmp/nats-fault-zig'));p.add_argument('--rust-repo',type=Path,default=Path('/private/tmp/nats-rs-audit'));p.add_argument('--rustup-home',type=Path,default=Path('/private/tmp/nats-audit-rustup'));p.add_argument('--scenarios',nargs='*',default=FAKE+REAL);p.add_argument('--repeat',type=int,default=1);args=p.parse_args()
    if args.output_dir:OUT=args.output_dir.resolve()
    if args.zig_worktree:
        diff=subprocess.check_output(['git','diff','HEAD','--','src','tests','build.zig','build.zig.zon'],cwd=ROOT)
        ZREV=subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip()+'+patch-sha256:'+hashlib.sha256(diff).hexdigest()
    OUT.mkdir(exist_ok=True,parents=True)
    if args.zig_worktree:(OUT/'source.patch').write_bytes(diff)
    build(args);results=[]
    try:
        for iteration in range(1,args.repeat+1):
            for scenario in args.scenarios:
                if scenario not in FAKE+REAL:raise ValueError(scenario)
                for client in args.clients:
                    if scenario=='ack_confirmation_loss' and client=='zig':continue
                    result=run_one(args,client,scenario,iteration);result['verdict']=verdict(result);results.append(result)
                    (OUT/f'{scenario}-{client}-{iteration}'/'result.json').write_text(json.dumps(result,indent=2)+'\n')
                    print(json.dumps({k:result.get(k) for k in ('scenario','client','iteration','exit_code','verdict','harness_error','observations') }),flush=True)
                    (OUT/'last-run.json').write_text(json.dumps(results,indent=2)+'\n')
    finally:
        if 'rust' in args.clients:
            (args.rust_repo/'async-nats/examples/audit_fault.rs').unlink(missing_ok=True)
            (args.rust_repo/'audit-runtime.json').unlink(missing_ok=True)
    return int(any('harness_error' in r or r.get('exit_code')!=0 for r in results))
if __name__=='__main__':raise SystemExit(main())
