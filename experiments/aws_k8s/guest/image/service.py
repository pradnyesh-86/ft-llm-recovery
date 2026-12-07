"""Single-inflight Qwen3 backend for the project's token-ID recovery coordinator.

DEVICE=cpu (default, all Kubernetes runs) or DEVICE=cuda (GPU validation). Checkpoints are always
serialized from host memory, so the on-disk format is device-independent."""
import hashlib
import json
import os
from pathlib import Path
import re
import threading
import time
import traceback
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

os.environ['HF_HUB_OFFLINE'] = '1'
os.environ['TRANSFORMERS_OFFLINE'] = '1'
import torch
import transformers
from transformers import AutoModelForCausalLM, AutoTokenizer, DynamicCache
from safetensors.torch import save_file, load_file

MODEL = 'Qwen/Qwen3-0.6B'
REV = 'c1899de289a04d12100db370d81485cdf75e47ca'
FILES = {'config.json':'660db3b73d788119c04535e48cf9be5f55bc3100841a718637ae695b442f27dd','generation_config.json':'2325da0f15bb848e018c5ae071b7943332e9f871d6b60e2ed22ca97d4cb993d2','model.safetensors':'f47f71177f32bcd101b7573ec9171e6a57f4f4d31148d38e382306f42996874b','tokenizer_config.json':'d5d09f07b48c3086c508b30d1c9114bd1189145b74e982a265350c923acd8101','tokenizer.json':'aeb13307a71acd8fe81861d94ad54ab689df773318809eed3cbe794b4492dae4','merges.txt':'8831e4f1a044471340f7c0a83d7bd71306a5b867e95fd870f74d0c5308a904d5','vocab.json':'ca10d7e9fb3ed18575dd1e277a2579c16d108e32f27439684afa0e10b1440910'}

def need(condition, reason):
    if not condition: raise ValueError(reason)

MAX_PROMPT=8200   # tokens (was 512; long-prompt runs use up to 4096 + 4 committed IDs)
MAX_BODY=1<<20    # request body / checkpoint manifest bytes (were 65536 / 32768; a 4096-ID prompt is ~30 KB of JSON)

def sha(path):
    with path.open('rb') as f: return hashlib.file_digest(f,'sha256').hexdigest()

def durable(path):
    fd=os.open(path,os.O_RDONLY)
    try: os.fsync(fd)
    finally: os.close(fd)

def identifier(x):
    need(re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,127}',x),'invalid identity');return x

class Engine:
    def __init__(self):
        self.run=identifier(os.environ['RUN_ID']);self.uid=identifier(os.environ['POD_UID']);self.mode=os.environ.get('WORKER_MODE','healthy')
        need(self.mode in ('healthy','source','restore','replay'),'invalid role')
        self.ck=Path(os.environ.get('CHECKPOINT_DIR','/checkpoint'))/self.run
        self.ordinal=int(os.environ.get('SOURCE_ORDINAL',1));need(self.ordinal>=1,'invalid source ordinal')
        self.lock=threading.Lock();self.requests=0;self.state={'phase':'ready'}
        self.dev=os.environ.get('DEVICE','cpu');need(self.dev in ('cpu','cuda') and (self.dev=='cpu' or torch.cuda.is_available()),'invalid device')
        path=Path(os.environ.get('MODEL_DIR','/model'))
        need(torch.__version__.split('+')[0]=='2.6.0' and transformers.__version__=='4.51.3','runtime version mismatch')
        for f,expected in FILES.items():need(sha(path/f)==expected,'model file mismatch: '+f)
        torch.set_num_threads(int(os.environ.get('TORCH_THREADS','2')))
        self.deterministic=os.environ.get('DETERMINISTIC_CPU','0')=='1'
        if self.deterministic:  # long-prompt runs only: deterministic kernels, no inter-op parallelism (env sets OMP/MKL determinism)
            torch.use_deterministic_algorithms(True); torch.set_num_interop_threads(1)
        self.model=AutoModelForCausalLM.from_pretrained(path,local_files_only=True,trust_remote_code=False,torch_dtype=torch.bfloat16,attn_implementation='eager',use_safetensors=True).to(self.dev).eval()
        self.tok=AutoTokenizer.from_pretrained(path,local_files_only=True,trust_remote_code=False)
        self.profile=dict(model=MODEL,revision=REV,model_sha256=FILES['model.safetensors'],torch=str(torch.__version__),transformers=transformers.__version__,device=self.dev,dtype='bfloat16',attention='eager',sampler='greedy')
        if self.deterministic:self.profile['deterministic']=True  # key absent for default runs (evidence unchanged)
        # Designated prompt: DESIGNATED_PROMPT_IDS (JSON ids, long-prompt runs) or the original 10-token text (default, unchanged)
        dp=os.environ.get('DESIGNATED_PROMPT_IDS');self.designated=json.loads(dp) if dp else self.tok.encode('State one fact about fault-tolerant systems.',add_special_tokens=False)
        need(type(self.designated) is list and 0<len(self.designated)<=MAX_PROMPT-4 and all(type(x) is int and 0<=x<self.model.config.vocab_size for x in self.designated),'invalid designated prompt')
        warm={}
        if os.environ.get('WARMUP_FORWARD','0')=='1':  # opt-in warm standby: one short prefill + one decode step before serving
            t=time.time();x=self.designated[:16]
            with torch.inference_mode():
                c=DynamicCache();y=self.model(input_ids=torch.tensor([x],device=self.dev),past_key_values=c,use_cache=True)
                self.model(input_ids=torch.tensor([[int(y.logits[0,-1].argmax())]],device=self.dev),past_key_values=y.past_key_values,use_cache=True)
            if self.dev=='cuda':torch.cuda.synchronize()
            warm={'warmup_s':time.time()-t}
        self.emit('loaded',**self.profile,prompt_ids=self.designated,**warm)

    def emit(self,event,**data):
        print(json.dumps(dict(event=event,time_unix_ns=time.time_ns(),run_id=self.run,pod_uid=self.uid,pid=os.getpid(),mode=self.mode,**data)),flush=True)

    def validated(self,b):
        need(isinstance(b,dict) and not set(b)-{'model','prompt','max_tokens','temperature','stream','n','return_token_ids','presence_penalty','frequency_penalty','repetition_penalty','kv_transfer_params'},'unsupported keys')
        # Stock llm-d (decode-only) adds kv_transfer_params; vLLM without a KV connector ignores it. Accept only a dict and ignore it.
        need(not isinstance(b,dict) or 'kv_transfer_params' not in b or isinstance(b['kv_transfer_params'],dict),'invalid kv_transfer_params')
        need(b.get('model')==MODEL and b.get('stream') is True and b.get('return_token_ids') is True,'unsupported request')
        for k,v in [('temperature',0),('n',1),('presence_penalty',0),('frequency_penalty',0),('repetition_penalty',1)]:
            x=b.get(k,None if k=='temperature' else v); need(type(x) in (int,float) and x==v,'unsupported sampling')
        p=b.get('prompt');n=b.get('max_tokens');need(type(p) is list and 0<len(p)<=MAX_PROMPT and all(type(x) is int and 0<=x<self.model.config.vocab_size for x in p),'invalid prompt')
        need(type(n) is int and 1<=n<=128,'invalid budget');return p,n

    def prepare(self,prompt,budget):
        self.requests+=1
        mode=self.mode
        if mode=='source':
            if self.requests < self.ordinal:mode='healthy'
            else:
                need(self.requests==self.ordinal and budget>4,'source ordinal/budget')
                self.ck.parent.mkdir(parents=True,exist_ok=True);self.ck.mkdir(mode=0o750);durable(self.ck.parent)
        if mode=='replay':
            original=self.designated
            need(len(prompt)==len(original)+4 and prompt[:-4]==original,'replay requires the designated original prompt and four committed IDs')
            return mode,DynamicCache(),original,prompt[-4:],None
        if mode!='restore':return mode, DynamicCache(),prompt,[],None
        mpath=self.ck/'manifest.json';blob=self.ck/'checkpoint.safetensors'
        need(mpath.is_file() and mpath.stat().st_size<MAX_BODY,'no published checkpoint');m=json.loads(mpath.read_text());old=m.get('generated_ids');p=m.get('prompt_ids');frontier=len(prompt)-1
        need(m.get('version')==1 and m.get('run_id')==self.run and m.get('profile')==self.profile,'checkpoint identity/profile')
        source=m.get('source_pod_uid');need(isinstance(source,str) and source!=self.uid and source==os.environ.get('SOURCE_POD_UID',source),'source identity')
        need(type(old) is list and len(old)==4 and type(p) is list and p+old==prompt and m.get('original_budget')==budget+4 and m.get('pending_id')==prompt[-1],'retry prefix/budget mismatch')
        layers=self.model.config.num_hidden_layers; cfg=self.model.config; dims=(1,cfg.num_key_value_heads,frontier,cfg.head_dim)
        need(m.get('layers')==layers and m.get('cached_positions')==frontier and 0<blob.stat().st_size==m.get('checkpoint_bytes')<=2*layers*cfg.num_key_value_heads*frontier*cfg.head_dim*2+65536,'checkpoint dimensions/size')
        digest=sha(blob);need(m.get('checkpoint_sha256')==digest,'checkpoint checksum mismatch'); data=load_file(str(blob),device=self.dev);need(set(data)=={f'{k}{i}' for i in range(layers) for k in ('k','v')},'unexpected tensor set'); pairs=[]
        for i in range(layers):
            pair=(data[f'k{i}'],data[f'v{i}']);need(all(t.dtype==torch.bfloat16 and tuple(t.shape)==dims for t in pair),'invalid cache tensor');pairs.append(pair)
        cache=DynamicCache.from_legacy_cache(tuple(pairs));need(int(cache.get_seq_length())==frontier,'invalid imported frontier')
        self.emit('checkpoint_imported',source_pod_uid=source,checkpoint_sha256=digest,checkpoint_bytes=blob.stat().st_size,layers=layers,cached_positions=frontier,pending_id=old[-1]);return mode,cache,old[-1:],old,digest

    def publish(self,cache,prompt,generated,budget,request_id):
        frontier=int(cache.get_seq_length());pairs=cache.to_legacy_cache();cfg=self.model.config
        need(len(generated)==4 and frontier==len(prompt)+3 and len(pairs)==cfg.num_hidden_layers,'source frontier')
        tensors={f'{k}{i}':t.contiguous().cpu() for i,pair in enumerate(pairs) for k,t in zip(('k','v'),pair)}
        need(len(tensors)==2*cfg.num_hidden_layers and all(t.shape==(1,cfg.num_key_value_heads,frontier,cfg.head_dim) and t.dtype==torch.bfloat16 for t in tensors.values()),'source tensor layout')
        blob=self.ck/'checkpoint.safetensors';save_file(tensors,str(blob));durable(blob)
        m=dict(version=1,run_id=self.run,source_pod_uid=self.uid,source_request_id=request_id,profile=self.profile,original_budget=budget,prompt_ids=prompt,generated_ids=generated.copy(),cached_positions=frontier,pending_id=generated[-1],layers=len(pairs),checkpoint_bytes=blob.stat().st_size,checkpoint_sha256=sha(blob))
        tmp=self.ck/'manifest.tmp';tmp.write_text(json.dumps(m)+'\n');durable(tmp);tmp.rename(self.ck/'manifest.json');durable(self.ck);self.emit('checkpoint_published',**{k:v for k,v in m.items() if k!='run_id'});return m

    @torch.inference_mode()
    def stream(self,handler,prompt,budget,state):
        mode,cache,x,old,digest=state;generated=[];req_id='cmpl-'+str(uuid.uuid4());created=int(time.time()); trace=[]
        def hook(mod,args,kw):
            trace.append(dict(input_ids=kw['input_ids'][0].tolist(),cached_before=int(kw['past_key_values'].get_seq_length()),positions=kw['cache_position'].tolist()))
        h=self.model.register_forward_pre_hook(hook,with_kwargs=True)
        def text(ids):return self.tok.decode(ids,skip_special_tokens=True,clean_up_tokenization_spaces=False)
        prior=text(old).rstrip('\ufffd'); self.emit('request',request_id=req_id,ordinal=self.requests,upstream_prompt=prompt,budget=budget,effective_mode=mode)
        try:
            def forward(inp):
                nonlocal cache
                n=int(cache.get_seq_length());out=self.model(input_ids=torch.tensor([inp],device=self.dev),attention_mask=torch.ones((1,n+len(inp)),dtype=torch.long,device=self.dev),cache_position=torch.arange(n,n+len(inp),device=self.dev),past_key_values=cache,use_cache=True)
                cache=out.past_key_values; token=int(out.logits[0,-1].argmax())
                if len(trace)==1:self.emit('first_forward',request_id=req_id,effective_mode=mode,checkpoint_sha256=digest,output_id=token,input_tokens=len(inp),**trace[0])
                return token
            if mode=='replay':
                # Rebuild from scratch with the ORIGINAL computation shapes. An all-at-once
                # BF16 forward over prompt+prefix can change greedy decisions at later steps.
                for committed in old:
                    recomputed=forward(x);need(recomputed==committed,'replayed argmax disagrees with committed prefix');x=[committed]
                self.emit('prefix_recomputed',request_id=req_id,prefix_ids=old,forwards=trace.copy(),checkpoint_read=False,cached_positions=int(cache.get_seq_length()))
            for i in range(budget):
                token=forward(x);generated.append(token);x=[token]
                finish='stop' if token==self.tok.eos_token_id else 'length' if i+1==budget else None
                rendered=text(old+generated); rendered=rendered if finish else rendered.rstrip('\ufffd');need(rendered.startswith(prior),'non-monotonic text');delta=rendered[len(prior):];prior=rendered
                choice={'index':0,'text':delta,'token_ids':[token],'finish_reason':finish}
                if i==0:choice['prompt_token_ids']=prompt
                frame={'id':req_id,'object':'text_completion','created':created,'model':MODEL,'choices':[choice]}
                publish_now=mode=='source' and i==3 and finish is None
                if publish_now:manifest=self.publish(cache,prompt,generated,budget,req_id)
                handler.wfile.write(b'data: '+json.dumps(frame).encode()+b'\n\n');handler.wfile.flush()
                if publish_now:
                    self.state=dict(phase='holding_four',generated_ids=generated.copy(),pending_id=token,cached_positions=int(cache.get_seq_length()),checkpoint_sha256=manifest['checkpoint_sha256'],source_request_id=req_id)
                    self.emit('holding_four',**self.state);time.sleep(30);self.state=dict(phase='hold_expired');self.emit('hold_expired');return
                if finish:break
            handler.wfile.write(b'data: [DONE]\n\n');handler.wfile.flush();self.emit('complete',request_id=req_id,generated_ids=generated)
        finally:h.remove()

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args):pass
    def reply(self,status,data):
        b=json.dumps(data).encode();self.send_response(status);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(b)));self.end_headers();self.wfile.write(b)
    def do_GET(self):
        e=self.server.engine
        if self.path=='/health':self.reply(200,{'status':'ok'})
        elif self.path=='/v1/models':self.reply(200,{'data':[{'id':MODEL,'object':'model'}]})
        elif self.path=='/__ftllm__/status':self.reply(200,dict(e.state,pod_uid=e.uid,run_id=e.run,mode=e.mode,ordinal=e.requests))
        else:self.reply(404,{'error':'not found'})
    def do_POST(self):
        if self.path!='/v1/completions':return self.reply(404,{'error':'not found'})
        e=self.server.engine
        try:
            self.connection.settimeout(15); n=int(self.headers.get('Content-Length','0'));need(0<n<=MAX_BODY,'body length');b=json.loads(self.rfile.read(n));p,budget=e.validated(b)
        except (ValueError,TimeoutError):return self.reply(400,{'error':'invalid request'})
        if not e.lock.acquire(blocking=False):return self.reply(429,{'error':'single request worker busy'})
        # Execute model forwards on the same main thread that loaded the probe model.
        done=threading.Event()
        def job():
            try:
                try:state=e.prepare(p,budget)
                except (ValueError,OSError,RuntimeError) as ex:
                    e.emit('rejected',reason=str(ex));return self.reply(409,{'error':'checkpoint or request binding rejected'})
                self.send_response(200);self.send_header('Content-Type','text/event-stream');self.send_header('Cache-Control','no-cache');self.send_header('Connection','close');self.end_headers();self.close_connection=True
                e.stream(self,p,budget,state)
            except (BrokenPipeError,ConnectionResetError):e.emit('client_disconnected')
            except Exception:traceback.print_exc();e.emit('stream_failed')
            finally:done.set()
        try:self.server.jobs.put_nowait(job);done.wait()
        finally:e.lock.release()

if __name__=='__main__':
    import queue
    e=Engine();srv=ThreadingHTTPServer((os.environ.get('HOST','0.0.0.0'),int(os.environ.get('PORT','8000'))),Handler);srv.engine=e;srv.jobs=queue.Queue(1)
    threading.Thread(target=srv.serve_forever,daemon=True).start()
    while True:srv.jobs.get()()
