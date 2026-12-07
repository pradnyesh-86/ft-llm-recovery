"""One guest only. No client retries, no replacement creation, no teardown deletes."""
import contextlib, hashlib, ipaddress, json, os, platform, socket, subprocess, sys, time
from pathlib import Path
from urllib.request import build_opener,ProxyHandler
import client, overhead
from client import ROOT,OUT,SPEC,PROMPT,need,console,record,kub,ones,observed_pod,identity,delete_once,run_request,fault_receipt,evidence_digest
from kvprotect.recovery_acceptance import verify_audit
# coordinator-linux-amd64: llm-d-router 647ca7ca + coordinator/llm-d-router-recovery.patch (coordinator/build.sh)
SHA='14cd597d4fba1aaba8526423d34da53ba2a844ef441e56c6516b28ff1bb2e740'
# coordinator-upstream-linux-amd64: STOCK llm-d-router 647ca7ca (the patch base, no recovery code), U0 baseline arm
UPSTREAM_SHA='a83461694a557f5a2d1f41797ce935d4051f7c2bf96cf197f17bc32f686e6e12'
IMAGE='docker.io/library/ftqwen:run'; OPENER=build_opener(ProxyHandler({}))

def rows(path):
    if not path.exists():return []
    need(path.stat().st_size<262144,'oversized trace')
    return [json.loads(l) for l in path.read_text().splitlines() if l.startswith('{')]
def origin(p,port):
    ip=ipaddress.ip_address(p['ip']);need(ip.version==4 and ip.is_private and not ip.is_loopback,'unexpected pod network');return 'http://%s:%d'%(ip,port)
def status(p):
    with OPENER.open(origin(p,8000)+'/__ftllm__/status',timeout=1) as r:return json.load(r)
def probe(path,port):return {'httpGet':{'path':path,'port':port},'periodSeconds':2,'timeoutSeconds':1}
def host(n,path,mount,ro=True):
    return ({'name':n,'hostPath':{'path':str(path),'type':'File' if Path(path).is_file() else 'Directory'}},{'name':n,'mountPath':mount,'readOnly':ro})
def podspec(name,role,container,mounts):
    vols,vm=zip(*mounts);return {'apiVersion':'v1','kind':'Pod','metadata':{'namespace':client.NS,'name':name,'labels':{'ft-run':client.RUN,'ft-role':role}},'spec':{'automountServiceAccountToken':False,'enableServiceLinks':False,'restartPolicy':'Never','terminationGracePeriodSeconds':1,'volumes':list(vols),'containers':[dict(container,name=role,image=IMAGE,imagePullPolicy='Never',volumeMounts=list(vm),securityContext={'allowPrivilegeEscalation':False,'capabilities':{'drop':['ALL']}})]}}
def create(obj):return json.loads(kub('create','-f','-','-o','json',data=obj))
def ready(obj,role):
    name=obj['metadata']['name'];uid=obj['metadata']['uid'];end=time.monotonic()+150
    while time.monotonic()<end:
        live=observed_pod(name);need(live['metadata']['uid']==uid,'pod replaced');st=live['status'];cs=st.get('containerStatuses',[]);need(st.get('phase') not in ('Failed','Succeeded') and not any('terminated' in c.get('state',{}) or c.get('state',{}).get('waiting',{}).get('reason') in ('ErrImageNeverPull','CreateContainerError','CreateContainerConfigError') for c in cs),'pod failed')
        if any(x['type']=='Ready' and x['status']=='True' for x in st.get('conditions',[])):return identity(live,name,role)
        time.sleep(.5)
    raise RuntimeError('pod readiness timeout')
# 20261128T1439Z-long512v: two greedy runs of the same 512-token prompt on the same CPU worker diverged at token 17
# (near-tie). Deterministic CPU settings for long-prompt workers; verified by a multi-sample calibration below.
DETERMINISTIC_ENV={'DETERMINISTIC_CPU':'1','OMP_DYNAMIC':'FALSE','MKL_DYNAMIC':'FALSE','MKL_CBWR':'COMPATIBLE','OMP_NUM_THREADS':'2','MKL_NUM_THREADS':'2'}
CAL_N=1 if len(PROMPT)<=16 else 3  # samples per path
def field(k,f):return {'name':k,'valueFrom':{'fieldRef':{'fieldPath':f}}}
def worker(pair,role,mode,source_uid=None):
    name=role+'-'+pair; logdir=OUT/name;logdir.mkdir();env={'RUN_ID':client.RUN+'-'+pair,'DESIGNATED_PROMPT_IDS':json.dumps(PROMPT),'WORKER_MODE':mode,'SOURCE_ORDINAL':'2' if pair=='recompute' and mode=='source' else '1'}
    if len(PROMPT)>16:env.update(DETERMINISTIC_ENV)  # long prompts only; short-prompt workers unchanged
    if source_uid:env['SOURCE_POD_UID']=source_uid
    mounts=[host('model','/opt/ft/model','/model'),host('trace',logdir,'/trace',False)]
    if mode!='replay':mounts.append(host('ck',OUT/'checkpoints','/checkpoint',mode!='source'))
    c={'command':['/bin/sh','-ec','exec python -Bu /app/service.py >/trace/events 2>&1'],'env':[field('POD_UID','metadata.uid')]+[{'name':k,'value':v} for k,v in env.items()],'readinessProbe':probe('/health',8000)}
    return ready(create(podspec(name,role,c,mounts)),role)
def pair(arm):
    a=worker(arm,'decode-a','source');b=worker(arm,'decode-b','restore' if arm=='restore' else 'replay',a['uid']);need(a['uid']!=b['uid'] and a['ip']!=b['ip'] and a['image']==b['image'],'worker binding');return a,b

def coordinator(arm,a,b,audit=True,stock=False):
    d=OUT/arm;d.mkdir();args=[]
    for label,item in [('a',a),('b',b)]:
        obj=observed_pod(item['name']);need(identity(obj,item['name'],item['role'])==item,'stale bootstrap identity');f=d/(label+'.json');f.write_text(json.dumps(obj));args+=['--'+label+'-pod',str(f),'--'+label+'-name',item['name'],'--'+label+'-uid',item['uid']]
    cfg=d/'cfg';subprocess.run([sys.executable,'-B',str(ROOT/'render.py'),'--out',str(cfg),'--namespace',client.NS]+args,check=True,timeout=6)
    (d/'audit').mkdir();mounts=[host('config',cfg,'/cfg'),host('audit',d/'audit','/audit',False),host('coordinator',ROOT/('coordinator-upstream-linux-amd64' if stock else 'coordinator-linux-amd64'),'/coordinator')]
    script="import os,json,ipaddress; ip=ipaddress.IPv4Address(os.environ['POD_IP']); c=json.load(open('/cfg/coordinator.json')); c['server']['listen_addr']=str(ip)+':8080'; json.dump(c,open('/tmp/c.json','w')); os.execv('/coordinator',['coordinator','--config','/tmp/c.json',"+("" if stock else "'--experimental-recompute-workers','/cfg/workers.json',")+("" if stock else ("'--experimental-recovery-attempt-stall','%ds',"%client.ATTEMPT_STALL_S if client.ATTEMPT_STALL_S else ""))+("'--experimental-recompute-audit','/audit/events'," if audit and not stock else "")+"'--secure-serving=false','--metrics-port=0','--tracing=false'])"
    c={'command':['python','-Bc',script],'env':[field('POD_IP','status.podIP')],'readinessProbe':probe('/readyz',8080)}
    co=ready(create(podspec('coordinator-'+arm,'coordinator',c,mounts)),'coordinator');need(co['image']==a['image'],'coordinator image mismatch');return origin(co,8080),(d/'audit'/'events' if audit else None)

def validate_worker(arm,source,dest,manifest,a,b):
    healthy=arm=='healthy';run=client.RUN+'-'+('restore' if arm=='restore' else 'recompute'); mode='restore' if arm=='restore' else 'replay'
    for events,who in [(source,a),(dest,b)]:
        need(all(e['pod_uid']==who['uid'] and e['run_id']==run for e in events),'wrong worker trace'); loaded=ones(events,'loaded');need(loaded['prompt_ids']==PROMPT and loaded['model']==SPEC['model'] and loaded['device']=='cpu' and loaded['attention']=='eager' and loaded['sampler']=='greedy','engine profile')
    ordinal=2 if arm=='recompute' else 1;req,=[r for r in source if r['event']=='request' and r['ordinal']==ordinal];need(req['upstream_prompt']==PROMPT and req['budget']==20 and req['effective_mode']==('healthy' if healthy else 'source'),'source request');src=[r for r in source if r.get('request_id')==req['request_id']];first=ones(src,'first_forward');need(first['input_ids']==PROMPT and first['cached_before']==0 and first['output_id']==client.REF[0],'source forward')
    if healthy:
        need(ones(src,'complete')['generated_ids']==client.REF and len(dest)==1,'healthy fallback');return {'computed_tokens':20,'restored_tokens':0}
    need(manifest['source_request_id']==req['request_id'] and manifest['source_pod_uid']==a['uid'] and manifest['run_id']==run and manifest['prompt_ids']==PROMPT and manifest['generated_ids']==client.REF[:4] and manifest['pending_id']==client.REF[3] and manifest['original_budget']==20 and manifest['cached_positions']==len(PROMPT)+3,'checkpoint binding');hold=ones(source,'holding_four');need(hold['checkpoint_sha256']==manifest['checkpoint_sha256'] and hold['source_request_id']==req['request_id'] and hold['generated_ids']==client.REF[:4],'source hold')
    r=ones(dest,'request');f=ones(dest,'first_forward');done=ones(dest,'complete');need(r['upstream_prompt']==PROMPT+client.REF[:4] and r['budget']==16 and r['ordinal']==1 and r['effective_mode']==f['effective_mode']==mode and r['request_id']==f['request_id']==done['request_id'] and done['generated_ids']==client.REF[4:],'destination receipt')
    if arm=='restore':
        imp=ones(dest,'checkpoint_imported');n=len(PROMPT)+3;need(imp['source_pod_uid']==a['uid'] and imp['checkpoint_sha256']==f['checkpoint_sha256']==manifest['checkpoint_sha256'] and imp['checkpoint_bytes']==manifest['checkpoint_bytes']>0 and imp['layers']==manifest['layers']>0 and imp['cached_positions']==f['cached_before']==n and imp['pending_id']==client.REF[3] and f['input_ids']==client.REF[3:4] and f['positions']==[n] and f['output_id']==client.REF[4],'KV import not proven');return {'restored_tokens':n,'pending_tokens':1,'computed_tokens':16}
    rebuilt=ones(dest,'prefix_recomputed');need(not any(e['event']=='checkpoint_imported' for e in dest) and f['cached_before']==0 and f['checkpoint_sha256'] is None and f['input_ids']==PROMPT and f['output_id']==client.REF[0] and rebuilt['checkpoint_read'] is False and rebuilt['prefix_ids']==client.REF[:4] and [v['input_ids'] for v in rebuilt['forwards']]==[PROMPT]+[[x] for x in client.REF[:3]],'replay not proven');return {'restored_tokens':0,'computed_tokens':20}

def healthy_audit(rs,wire,a):
    need([r['event'] for r in rs[:3]]==['request','upstream_request','upstream_response'] and rs[-1]['event']=='final' and rs[-1]['result']=='complete','healthy route');accepted=rs[3:-1];need(all(r['event']=='accepted' for r in accepted) and all(r.get('pod_uid',a['uid'])==a['uid'] and r['logical_id']==wire['response_id'] for r in rs) and rs[1]['prompt_ids']==PROMPT and rs[1]['remaining_budget']==20 and [t for r in accepted for t in r['token_ids']]==client.REF and accepted[-1].get('finish')=='length','healthy audit')
def live_gate(arm,a,b,ids,audit):
    need(ids==client.REF[:4],'wrong prefix');rs=rows(audit);up=ones(rs,'upstream_request');need(up['pod_uid']==a['uid'] and up['prompt_ids']==PROMPT and up['remaining_budget']==20 and rs[-1]['event']=='accepted' and all(r['event'] in ('request','upstream_request','upstream_response','accepted') and r['logical_id']==up['logical_id'] for r in rs) and [t for r in rs for t in r.get('token_ids',[])]==ids and not any('finish' in r for r in rs),'live coordinator prefix');need(identity(observed_pod(b['name']),b['name'],b['role'])==b,'stale destination');st=status(a);need(st['phase']=='holding_four' and st['pod_uid']==a['uid'] and st['run_id']==client.RUN+'-'+arm and st['ordinal']==(2 if arm=='recompute' else 1) and st['generated_ids']==ids,'source not holding');need(status(b)['ordinal']==0,'destination already used');return delete_once(arm,a,ids,up['time_unix_nano']+8_000_000_000+client.PREFILL_ALLOWANCE_NS)
def validate_fault(v,rs,sent):
    need(v['mechanism_trace_valid'] and v['initial_accepted_count']==4 and v['replacement_accepted_count']==16,'invalid fence/recovery');f=ones(rs,'attempt_failed');need(f['reason'] in ('upstream_transport','upstream_stream') and f['time_unix_nano']>=sent,'timeout or pre-fault failure')
def gone(a,cid):
    import re
    need(re.fullmatch(r'containerd://[0-9a-f]{64}',cid),'unknown runtime ID');end=time.monotonic()+8
    while time.monotonic()<end:
        obj=kub('get','pod',a['name'],'--ignore-not-found','-o','json');v=json.loads(subprocess.check_output(['/usr/local/bin/k3s','crictl','ps','--id',cid.split('//')[1],'-o','json'],timeout=3));need(isinstance(v['containers'],list),'unknown CRI result')
        if not obj.strip() and not v['containers']:return time.time_ns()
        time.sleep(.2)
    raise RuntimeError('source uid/container disappearance unconfirmed')
def collect(arm,a,b,audit):
    for label,path in [('worker-a',OUT/a['name']/'events'),('worker-b',OUT/b['name']/'events'),('audit',audit)]:
        if path and path.exists():
            ev=rows(path)
            # Preserve the raw JSONL on the guest. Compact receipts fit the serial ring and
            # the host's allowlisted fields; include worker input/cache and checkpoint digest.
            events=[]
            for r in ev:
                out={k:r[k] for k in ('event','pod_uid','epoch','position','result','finish','reason','token_ids','prompt_ids','generated_ids','prefix_ids','model','device') if k in r}
                for k,dst in [('logical_id','response_id'),('request_id','id'),('source_request_id','id'),('source_pod_uid','upstream_uid'),('input_ids','prompt_token_ids'),('upstream_prompt','prompt_ids'),('cached_before','restored_tokens'),('cached_positions','saved_tokens'),('checkpoint_sha256','id'),('accepted_count','accepted'),('output_id','actual'),('time_unix_nano','when'),('time_unix_ns','when')]:
                    if k in r:out[dst]=r[k]
                if 'when' in out:
                    from datetime import datetime,timezone
                    out['start_utc']=datetime.fromtimestamp(out.pop('when')/1e9,timezone.utc).isoformat()
                if r.get('event')=='prefix_recomputed':out['events']=[{'prompt_token_ids':x['input_ids'],'restored_tokens':x['cached_before']} for x in r['forwards']]
                kinds={'checkpoint_imported':'restore','checkpoint_published':arm,'prefix_recomputed':'recompute','first_forward':'accepted','holding_four':arm,'upstream_request':'dispatch','upstream_response':'attempt_started','complete':'complete'}
                if r['event'] in kinds:out['kind']=kinds[r['event']]
                events.append(out)
            record(arm+'-'+label,{'events':events})
def kv_cost(arm,src,dest,manifest):
    """KV cost from worker events (all CLOCK_REALTIME ns of the same VM). N/A fields are None.
    restore_s: checkpoint_imported -> destination first_forward event (emitted after that forward produced its token).
    recompute_s: destination request event -> prefix_recomputed event (prefix forwards only, before any new token).
    retention_byte_seconds: checkpoint_bytes x (checkpoint_imported - checkpoint_published) seconds; 0 for recompute."""
    req=ones(dest,'request');ff=ones(dest,'first_forward');t=lambda e:e['time_unix_ns']
    if arm=='restore':
        pub=ones(src,'checkpoint_published');imp=ones(dest,'checkpoint_imported');size=manifest['checkpoint_bytes']
        need(pub['checkpoint_bytes']==imp['checkpoint_bytes']==size>0 and t(imp)>t(pub) and t(ff)>t(imp),'inconsistent restore timing')
        return {'checkpoint_bytes':size,'published_unix_ns':t(pub),'imported_unix_ns':t(imp),'first_forward_unix_ns':t(ff),'retention_s':(t(imp)-t(pub))/1e9,'retention_byte_seconds':size*(t(imp)-t(pub))/1e9,'restore_s':(t(ff)-t(imp))/1e9,'recompute_s':None,'recomputed_positions':0}
    rebuilt=ones(dest,'prefix_recomputed');need(t(rebuilt)>t(req),'inconsistent recompute timing')
    return {'checkpoint_bytes':0,'published_unix_ns':None,'imported_unix_ns':None,'first_forward_unix_ns':t(ff),'prefix_recomputed_unix_ns':t(rebuilt),'dest_request_unix_ns':t(req),'retention_s':0,'retention_byte_seconds':0,'restore_s':None,'recompute_s':(t(rebuilt)-t(req))/1e9,'recomputed_positions':sum(len(v['input_ids']) for v in rebuilt['forwards'])}
def recovery_observation(rs,a,b,sent):
    """Compact coordinator-audit view of the fault. first_replacement_unix_ns = time_unix_nano of the FIRST 'accepted' event whose pod_uid is the replacement."""
    up=[r for r in rs if r['event']=='upstream_request'];need(len(up)==2 and up[0]['pod_uid']==a['uid'] and up[1]['pod_uid']==b['uid'],'audit dispatch pair')
    f=ones(rs,'attempt_failed');fe=ones(rs,'fence');acc=[r for r in rs if r['event']=='accepted'];init=[r for r in acc if r['pod_uid']==a['uid']];repl=[r for r in acc if r['pod_uid']==b['uid']]
    need(init and repl and len(init)+len(repl)==len(acc),'accepted ownership');first=repl[0]['time_unix_nano'];need(first>sent,'replacement token before fault')
    n=lambda x:sum(len(r['token_ids']) for r in x)
    return {'epoch_from':f['epoch'],'epoch_to':up[1]['epoch'],'fence_count':sum(r['event']=='fence' for r in rs),'fence_unix_ns':fe['time_unix_nano'],'attempt_failed_reason':f['reason'],'attempt_failed_unix_ns':f['time_unix_nano'],'old_uid':a['uid'],'replacement_uid':b['uid'],'first_replacement_unix_ns':first,'delete_sent_unix_ns':sent,'accepted_initial':n(init),'accepted_replacement':n(repl),'accepted_total':n(acc)}
def trial(arm,a,b):
    audit=None;sent=[];inputs={}
    try:
        url,audit=coordinator(arm,a,b);record(arm+'-identity',{'events':[{'pod_uid':x['uid'],'pod_name':x['name'],'role':x['role'],'image_id':x['image']} for x in (a,b)]});cid=observed_pod(a['name'])['status']['containerStatuses'][0]['containerID'];wire=run_request(arm,url,None if arm=='healthy' else lambda ids:sent.append(live_gate(arm,a,b,ids,audit)))
        end=time.monotonic()+2
        while time.monotonic()<end and not any(r['event']=='final' for r in rows(audit)):time.sleep(.02)
        rs=rows(audit);need(all(r['logical_id']==wire['response_id'] for r in rs),'unrelated audit');manifest=None
        inputs={'tokens':len(wire['token_ids']),'match':wire['token_ids']==client.REF,'finish':wire['finish_count'],'done':wire['done_count'],'request_unix_ns':wire['request_unix_ns'],'first_token_unix_ns':wire['token_unix_ns'][0],'done_unix_ns':wire['done_unix_ns']}
        if arm=='healthy':healthy_audit(rs,wire,a)
        else:
            need(len(sent)==1 and (OUT/(arm+'-delete-receipt.json')).exists(),'fault not acknowledged');fault_receipt(arm,a,sent[0],cid,gone(a,cid));v=verify_audit(audit,wire,PROMPT,20,a['uid'],b['uid']);validate_fault(v,rs,sent[0]);manifest=json.loads((OUT/'checkpoints'/(client.RUN+'-'+arm)/'manifest.json').read_text())
            obs=recovery_observation(rs,a,b,sent[0]);record(arm+'-recovery-observation',obs);need(len(wire['token_unix_ns'])==20,'per-token timestamps')
            inputs.update(delete_sent_unix_ns=sent[0],old_uid=a['uid'],replacement_uid=b['uid'],first_replacement_unix_ns=obs['first_replacement_unix_ns'],client_token4_unix_ns=wire['token_unix_ns'][4])
        src=rows(OUT/a['name']/'events');dest=rows(OUT/b['name']/'events');proof=validate_worker(arm,src,dest,manifest,a,b)
        if arm!='healthy':inputs['kv']=kv_cost(arm,src,dest,manifest)
    finally:collect(arm,a,b,audit)
    record(arm+'-acceptance',dict({'pass':True,'effective':arm!='healthy','reference_match':True,'fence_count':int(arm!='healthy'),'response_id':wire['response_id'],'finish':wire['finish_count'],'done':wire['done_count'],'tokens':len(wire['token_ids'])},**proof));return inputs

STUB="import http.server as h\nclass H(h.BaseHTTPRequestHandler):\n def log_message(s,*a):pass\n def do_GET(s):\n  b=b'{\"status\":\"ok\"}';s.send_response(200 if s.path in ('/health','/v1/models') else 404);s.send_header('Content-Length',str(len(b)));s.end_headers();s.wfile.write(b)\nh.ThreadingHTTPServer(('0.0.0.0',8000),H).serve_forever()"
def spare(pair):
    """The coordinator config needs two distinct workers; the overhead run never fails over, so B is an idle stub (same image, never contacted) instead of a second 1.5 GB model process."""
    c={'command':['python','-Bc',STUB],'readinessProbe':probe('/health',8000)};return ready(create(podspec('decode-b-'+pair,'decode-b',c,[host('model','/opt/ft/model','/model')])),'decode-b')
def verify_overhead(a,audit,responses,n_requests,source_events=None):
    """Post-hoc gates for the whole overhead stage. responses: coordinator response ids, in request order."""
    rs=rows(audit);need(len(set(responses))==len(responses)==overhead.N_MEASURED+1+CAL_N and all(r['event']!='attempt_failed' and r['event']!='fence' for r in rs),'overhead coordinator audit')
    for rid in responses:healthy_audit([r for r in rs if r['logical_id']==rid],{'response_id':rid},a)
    need(len(rs)==sum(r['logical_id'] in responses for r in rs) and len(ones_list(rs,'final'))==len(responses),'unrelated overhead audit rows')
    ev=rows(OUT/a['name']/'events') if source_events is None else source_events
    done=[e for e in ev if e['event']=='complete'];req=[e for e in ev if e['event']=='request']
    need(len(done)==len(req)==n_requests and all(e['generated_ids']==client.REF for e in done) and all(e['effective_mode']=='healthy' and e['upstream_prompt']==PROMPT and e['budget']==20 for e in req) and all(e['pod_uid']==a['uid'] for e in ev) and not any(e['event'] in ('rejected','client_disconnected','stream_failed','hold_expired') for e in ev),'overhead worker trace')
    return {'requests':n_requests,'coordinator_requests':len(responses),'worker_completes':len(done)}
def ones_list(rows_,kind):return [r for r in rows_ if r['event']==kind]
def calibrate(origins,request=None):
    """Same-platform reference (user decision 2026-11-25, option 1).

    One direct request to the healthy worker, then one through the coordinator. Both must be complete
    (finish=1, DONE=1, 20 IDs) and IDENTICAL; that output becomes client.REF for every later gate.
    The pinned Mac reference is recorded with its first divergence, never used as the gate."""
    request=request or (lambda path,o:overhead.stream_once(path,o,SPEC,timeout=client.STREAM_TIMEOUT_S))
    samples=[(path,request(path,origins[path])) for _ in range(CAL_N) for path in ('direct','coordinator')]
    for path,r in samples:
        need(r['contract_satisfied'] is True and r['outcome']=='complete' and r['finish_count']==1 and r['done_count']==1 and len(r['token_ids'])==20,'calibration '+path+' contract')
    rs={path:r for path,r in samples[:2]}
    d,c=rs['direct']['token_ids'],rs['coordinator']['token_ids']
    allsame=all(r['token_ids']==d for _,r in samples)
    div=lambda x,y:next(({'index':i,'expected':a,'actual':b} for i,(a,b) in enumerate(zip(x,y)) if a!=b),None)
    rec={'pass':d==c and allsame,'samples_per_path':CAL_N,'sample_ids':[r['token_ids'] for _,r in samples],'sample_paths':[p for p,_ in samples],'ids':d,'coordinator_ids':c,'direct_vs_coordinator_divergence':div(d,c),'sha256':client.reference_digest(d),
         'direct_response_id':rs['direct']['response_id'],'coordinator_response_id':rs['coordinator']['response_id'],'coordinator_response_ids':[r['response_id'] for p,r in samples if p=='coordinator'],
         'pinned_reference_ids':client.PINNED_REF,'pinned_first_divergence':div(client.PINNED_REF,d),'platform':platform.machine()}
    record('reference-calibration',rec)
    need(d==c and allsame,'calibration samples differ (engine or relay not deterministic)')
    client.set_reference(d);return rec
def overhead_stage():
    """First stage: fresh healthy worker + idle stub + coordinator. Calibrate the reference, then measure overhead."""
    need(client.REF is None,'overhead stage must run before any reference exists')
    a=worker('overhead','decode-a','healthy');b=spare('overhead');need(a['uid']!=b['uid'] and a['ip']!=b['ip'] and a['image']==b['image'],'worker binding')
    url,audit=coordinator('overhead',a,b);url_na,_=coordinator('overhead-noaudit',a,b,audit=False)
    origins={'direct':origin(a,8000),'coordinator':url,'coordinator_noaudit':url_na};res={'warmup':[],'rows':[]};ok=False
    cal=calibrate(origins)
    try:
        res=overhead.run_stage(origins,lambda path,o:overhead.stream_once(path,o,SPEC,timeout=client.STREAM_TIMEOUT_S),client.REF)
        end=time.monotonic()+2
        while time.monotonic()<end and len(ones_list(rows(audit),'final'))<overhead.N_MEASURED+1+CAL_N:time.sleep(.05)
        coord_ids=list(cal['coordinator_response_ids'])+[r['response_id'] for r in res['warmup']+res['rows'] if r['path']=='coordinator']  # CAL_N calibration requests (20261128T1714Z)
        from collections import Counter
        ev=rows(OUT/a['name']/'events')  # diagnostics before the gate (run 20261126T1000Z failed this gate without detail)
        record('overhead-worker-trace',{'events':[{'event':k,'count':v} for k,v in sorted(Counter(e['event'] for e in ev).items())],'count':2+len(overhead.PATHS)*(overhead.N_MEASURED+1)})
        proof=verify_overhead(a,audit,coord_ids,2*CAL_N+len(overhead.PATHS)*(overhead.N_MEASURED+1));ok=True
    except Exception as e:
        res=getattr(e,'partial',res);raise
    finally:
        record('healthy-path-observation',{'complete':ok,'n_per_path':overhead.N_MEASURED,'order':'calibration direct,coordinator; warmup direct,coordinator,coordinator_noaudit (discarded); then direct,coordinator,coordinator_noaudit x N','paths':list(overhead.PATHS),'coordinator_noaudit':'same binary/config without --experimental-recompute-audit (no per-event write+fsync)','rows':res['rows'],'warmup':res['warmup']})
    record('overhead-acceptance',dict({'pass':True,'reference_match':True,'pod_deletions':0},**proof));return {'complete':True,'n_per_path':overhead.N_MEASURED,'reference_sha256':cal['sha256']}
def finalize(inputs,complete):
    """Always attempted last: metrics inputs, then the evidence digest over everything recorded so far (excluding itself)."""
    for fn in (lambda:record('metrics-inputs',{'complete':complete,'run_id':client.RUN,'namespace':client.NS,'reference_sha256':client.reference_digest(client.REF) if client.REF else None,'reference_ids':client.REF,'pinned_reference_sha256':client.reference_digest(),'reference_source':'same-platform calibration','clock':client.CLOCK_ASSUMPTION,'arms':inputs.get('arms',{}),'overhead':inputs.get('overhead'),'c0':inputs.get('c0')}),lambda:record('evidence-digest',evidence_digest())):
        try:fn()
        except Exception as e:print('finalize failed:',type(e).__name__,file=sys.stderr)
def guest_preflight():
    """Checks before any evidence exists. Must not touch client.REF (calibrated later)."""
    need(platform.system()=='Linux' and platform.machine()=='x86_64' and os.geteuid()==0 and any(l.split('=',1)[-1].strip(chr(34))=='amzn' for l in Path('/etc/os-release').read_text().splitlines() if l.startswith('ID=')) and Path('/etc/rancher/k3s/k3s.yaml').is_file(),'guest-only');need(len(client.PINNED_REF)==20 and client.REF is None and hashlib.sha256((ROOT/'coordinator-linux-amd64').read_bytes()).hexdigest()==SHA and hashlib.sha256((ROOT/'coordinator-upstream-linux-amd64').read_bytes()).hexdigest()==UPSTREAM_SHA,'artifact mismatch')
def early_failure(e):
    """Before OUT exists record() cannot run; still make the reason visible on the serial console."""
    try:
        with open('/dev/console','w') as f:print('FTK8S_DATA:'+json.dumps({'terminal':{'pass':False,'arm':'preflight','error':type(e).__name__,'reason':str(e)[:120]}},separators=(',',':')),file=f,flush=True)
    except OSError:pass
def main():
    client.load_config()
    try:guest_preflight()
    except Exception as e:early_failure(e);raise
    OUT.mkdir(mode=0o700,exist_ok=False);(OUT/'checkpoints').mkdir();stage='preflight';inputs={'arms':{},'overhead':None};complete=False
    try:
        create({'apiVersion':'v1','kind':'Namespace','metadata':{'name':client.NS,'labels':{'ft-run':client.RUN}}});sock=OUT/'api.sock';proc=subprocess.Popen(client.K+['proxy','--unix-socket='+str(sock)],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        try:
            for _ in range(50):
                need(proc.poll() is None,'private API proxy stopped')
                if sock.is_socket():break
                time.sleep(.1)
            need(sock.is_socket(),'private proxy unavailable');ab=None
            stage='calibrate'
            with open('/dev/console','w') as f:print('FTK8S_STAGE:calibrate',file=f)
            inputs['overhead']=overhead_stage()  # calibrates client.REF, then measures overhead
            inputs['idle_release']=[client.release_idle_pods('overhead-acceptance')]  # non-designated
            for stage in ('healthy','recompute','restore'):
                with open('/dev/console','w') as f:print('FTK8S_STAGE:'+stage,file=f)
                if stage=='restore':inputs['idle_release'].append(client.release_idle_pods('recompute-acceptance'))
                if stage!='recompute':ab=pair('restore' if stage=='restore' else 'recompute')
                if ab is None:raise RuntimeError('missing worker pair')
                inputs['arms'][stage]=trial(stage,*ab)
            stage='c0'
            with open('/dev/console','w') as f:print('FTK8S_STAGE:c0',file=f)
            inputs['idle_release'].append(client.release_idle_pods('restore-acceptance'))
            import c0
            inputs['c0']=c0.stage()
            stage='u0'
            with open('/dev/console','w') as f:print('FTK8S_STAGE:u0',file=f)
            import u0
            inputs['u0']=u0.stage()
            complete=True
            record('summary',{'pass':True,'count':3+len(inputs['c0'])+len(inputs['u0']),'attempts':2+len(inputs['c0'])+len(inputs['u0']),'overhead':True,'c0':len(inputs['c0']),'u0':len(inputs['u0'])})
        finally:
            proc.terminate()
            try:proc.wait(3)
            except subprocess.TimeoutExpired:proc.kill();proc.wait()
    except Exception as e:
        record('terminal',{'pass':False,'arm':stage,'reason':str(e)[:160] if type(e) is RuntimeError else type(e).__name__});raise
    finally:finalize(inputs,complete)
if __name__=='__main__':main()
