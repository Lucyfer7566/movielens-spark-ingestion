"""Fetch official references over verified HTTPS; preserve only extracted text."""
from pathlib import Path
import json
import urllib.request
from html.parser import HTMLParser
ROOT=Path(__file__).resolve().parents[2]
class Text(HTMLParser):
    def __init__(self): super().__init__(); self.chunks=[];self.skip=0
    def handle_starttag(self,tag,attrs):
        if tag in ('script','style'):self.skip+=1
    def handle_endtag(self,tag):
        if tag in ('script','style'):self.skip=max(0,self.skip-1)
    def handle_data(self,data):
        if not self.skip and data.strip(): self.chunks.append(data.strip())
for s in json.loads((ROOT/'docs/sources/ledger.json').read_text())['sources']:
    data=urllib.request.urlopen(urllib.request.Request(s['url'],headers={'User-Agent':'Mozilla/5.0'}),timeout=45).read()
    p=Text();p.feed(data.decode('utf-8',errors='replace'))
    text='\n'.join(p.chunks)
    (ROOT/'docs/sources'/f"reference-{s['id']}.txt").write_text(text)
    print(s['id'],s['url'],len(text),text[:200])
