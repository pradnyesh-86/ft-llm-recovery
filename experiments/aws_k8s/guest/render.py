#!/usr/bin/env python3
"""Offline-only: render exact Go CLI inputs from observed A/B Pod records. No networking."""
import argparse, ipaddress, json, os, uuid
from pathlib import Path


def render_pod(path, namespace, expected_name, expected_uid, port):
    item = json.loads(path.read_text()); meta = item['metadata']; status = item['status']
    if (item['apiVersion'] != 'v1' or item['kind'] != 'Pod' or meta['namespace'] != namespace or meta['name'] != expected_name or
        str(uuid.UUID(expected_uid)) != expected_uid or meta['uid'] != expected_uid or meta.get('deletionTimestamp') or
        status.get('phase') != 'Running' or not any(c.get('type') == 'Ready' and c.get('status') == 'True' for c in status.get('conditions', []))):
        raise ValueError('Pod identity/readiness mismatch')
    ip = ipaddress.ip_address(status['podIP'])
    if ip.is_unspecified or ip.is_multicast: raise ValueError('invalid Pod IP')
    return {'pod_uid':expected_uid, 'endpoint':f'http://{ip if ip.version == 4 else "["+str(ip)+"]"}:{port}'}


def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--namespace',required=True); p.add_argument('--out',type=Path,required=True)
    for k in ('a','b'):
        p.add_argument('--'+k+'-pod',type=Path,required=True); p.add_argument('--'+k+'-uid',required=True); p.add_argument('--'+k+'-name',required=True)
    p.add_argument('--upstream-port',type=int,default=8000); p.add_argument('--listen-ip',default='127.0.0.1'); p.add_argument('--listen-port',type=int,default=8080)
    a=p.parse_args(); os.umask(0o077)
    if not all(0 < port <= 65535 for port in [a.upstream_port,a.listen_port]): p.error('port outside 1..65535')
    ip=ipaddress.ip_address(a.listen_ip); listen=f'{ip if ip.version == 4 else "["+str(ip)+"]"}:{a.listen_port}'
    if not (ip.is_private or ip.is_loopback) or ip.is_unspecified or ip.is_multicast: p.error('use a private unicast or loopback listen IP')
    ws=[render_pod(getattr(a,k+'_pod'),a.namespace,getattr(a,k+'_name'),getattr(a,k+'_uid'),a.upstream_port) for k in ['a','b']]
    if ws[0]['pod_uid']==ws[1]['pod_uid'] or ws[0]['endpoint']==ws[1]['endpoint'] or a.a_name==a.b_name: p.error('A/B must be distinct Pods and endpoints')
    cfg={'log_level':2,'tracing':False,'server':{'listen_addr':listen,'metrics_port':0,'secure_serving':False,'read_timeout':'120s','shutdown_timeout':'3s','drain_timeout':'0s','max_request_body_size':1},'gateway':{'address':ws[0]['endpoint'],'timeout':'120s','max_idle_conns_per_host':2,'idle_conn_timeout':'30s'},'pipeline':{'use_openai_format':True,'steps':[{'type':'decode','params':{'force_stream':False}}]}}
    a.out.mkdir(mode=0o700,exist_ok=False)
    for n,v in [('coordinator.json',cfg),('workers.json',{'workers':ws})]:
        with (a.out/n).open('x') as f: json.dump(v,f,indent=2); f.write('\n')
    print(a.out.resolve())

if __name__=='__main__': main()
