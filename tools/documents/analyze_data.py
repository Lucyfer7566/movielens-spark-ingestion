"""Compute academic figures from the downloaded CSVs and immutable run evidence."""
from pathlib import Path
import csv
import json
import math
import os
from collections import Counter
from datetime import datetime, timezone
from PIL import Image, ImageDraw, ImageFont
ROOT=Path(__file__).resolve().parents[2]
OUT=ROOT/'docs/evidence/academic-revision';OUT.mkdir(parents=True,exist_ok=True)
ASSETS=ROOT/'docs/assets/academic';ASSETS.mkdir(parents=True,exist_ok=True)
a=json.loads((ROOT/'docs/evidence/accepted-run.json').read_text())
with (ROOT/'data/raw/movies.csv').open(encoding='utf-8-sig',newline='') as f:movies=list(csv.DictReader(f))
with (ROOT/'data/raw/ratings.csv').open(encoding='utf-8-sig',newline='') as f:ratings=list(csv.DictReader(f))
ids={int(m['movieId']) for m in movies};counts=Counter(int(r['movieId']) for r in ratings)
values=Counter(float(r['rating']) for r in ratings)
users={int(r['userId']) for r in ratings};times=[int(r['timestamp']) for r in ratings]
expected=dict(movies_rows=len(movies),ratings_rows=len(ratings),distinct_users=len(users),unrated_movies=len(ids-set(counts)))
metrics=[]
for rid in [a['accepted_run_id'],a['repeat_run_id']]:
    m=json.loads((ROOT/'docs/evidence'/rid/'metrics.json').read_text())
    assert all(m[k]==v for k,v in expected.items())
    duration=(datetime.fromisoformat(m['completed_at_utc'])-datetime.fromisoformat(m['started_at_utc'])).total_seconds()
    metrics.append({'run_id':rid,'elapsed_seconds':duration,'started_at_utc':m['started_at_utc'],'completed_at_utc':m['completed_at_utc'],'status':m['status']})
per_movie=sorted(counts.get(mid,0) for mid in ids)
def percentile(q):
    pos=(len(per_movie)-1)*q;low=int(pos);high=math.ceil(pos)
    return per_movie[low]*(high-pos)+per_movie[high]*(pos-low) if high!=low else per_movie[low]
bins=[('0',0,0),('1–5',1,5),('6–10',6,10),('11–20',11,20),('21–50',21,50),('51–100',51,100),('101–250',101,250),('>250',251,10**12)]
hist=[{'bin':label,'movies':sum(lo<=n<=hi for n in per_movie)} for label,lo,hi in bins]
analysis={**expected,'rated_movies':len(counts),'coverage_percent':len(counts)/len(movies)*100,'rating_distribution':[{'rating':v,'count':values[v],'percent':values[v]/len(ratings)*100} for v in [x/2 for x in range(1,11)]], 'ratings_per_movie':{'mean':len(ratings)/len(movies),'median':percentile(.5),'p90':percentile(.9),'max':max(per_movie),'bins':hist},'rating_timestamp_min_utc':datetime.fromtimestamp(min(times),timezone.utc).isoformat(),'rating_timestamp_max_utc':datetime.fromtimestamp(max(times),timezone.utc).isoformat(),'run_observations':metrics,'accepted_run_id':a['accepted_run_id'],'source_code_commit':a['code_commit'],'notes':['Intervals in revised runs span pipeline start through owned Spark shutdown, before terminal publication; not whole-CLI elapsed time or connector throughput.','Two runs on one host do not establish reliability probabilities or performance confidence intervals.','Histograms describe interaction coverage, not movie quality or recommendation accuracy.']}
(OUT/'analysis.json').write_text(json.dumps(analysis,ensure_ascii=False,indent=2)+'\n')
# Draw readable, accessible bar charts with explicit count axes and source captions outside the bitmap.
F='/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf'
def font(s):return ImageFont.truetype(F,s)
BLUE='#1967d2';TEAL='#00796b';DARK='#202124';MUTED='#5f6368';GRID='#dadce0'
def bars(path,title,labels,vals,xlabel,ylabel,colors=None,display=None):
    im=Image.new('RGB',(1800,1000),'white');d=ImageDraw.Draw(im)
    d.text((100,45),title,font=font(52),fill=DARK)
    left,right,top,bottom=160,1720,170,780
    raw_max=max(vals)*1.15
    magnitude=10**math.floor(math.log10(raw_max))
    coefficient=next(x for x in [1,2,2.5,3,4,5,6,8,10] if x*magnitude>=raw_max)
    maximum=coefficient*magnitude
    ticks=4 if coefficient in [4,8] else 3 if coefficient in [3,6] else 5
    for j in range(ticks+1):
        val=maximum*j/ticks;y=bottom-(bottom-top)*j/ticks
        d.line((left,y,right,y),fill=GRID,width=2);d.text((20,y-16),f'{val:,.0f}'.replace(",", "."),font=font(36),fill=MUTED)
    gap=(right-left)/len(vals);bw=gap*.60
    for j,(lab,v) in enumerate(zip(labels,vals)):
        x=left+gap*(j+.5);y=bottom-(bottom-top)*v/maximum
        d.rounded_rectangle((x-bw/2,y,x+bw/2,bottom),radius=5,fill=(colors[j] if colors else BLUE))
        value=display[j] if display else f'{v:,}'.replace(',', '.')
        d.text((x,y-40),value,font=font(36),fill=DARK,anchor='mt')
        d.text((x,bottom+20),str(lab),font=font(38),fill=DARK,anchor='mt')
    d.text(((left+right)/2,895),xlabel,font=font(38),fill=MUTED,anchor='mm')
    d.text((left,112),ylabel,font=font(36),fill=MUTED)
    im.save(ASSETS/path)
bars('rating_distribution.png','Phân bố lượt chấm theo mức điểm',[f'{x/2:g}'.replace(".",",") for x in range(1,11)],[values[x/2] for x in range(1,11)],'Mức điểm (0,5–5,0)','Số lượt chấm')
bars('coverage_distribution.png','Mức độ bao phủ lượt chấm theo phim',[b['bin'] for b in hist],[b['movies'] for b in hist],'Số lượt chấm trên mỗi phim','Số phim',colors=[TEAL]+[BLUE]*7)
f=json.loads((ROOT/'docs/evidence/fixture/test-summary.json').read_text())
bars('test_results.png','Kết quả kiểm thử theo cấp',['Unit','Integration','E2E'],[x['passed'] for x in f['test_results']],'Cấp kiểm thử (1 integration opt-in skipped)','Số test passed',colors=[BLUE,TEAL,'#7b1fa2'])
bars('run_intervals.png','Khoảng thời gian xử lý ghi trong metrics',['Run 1','Run 2'],[r['elapsed_seconds'] for r in metrics],'Cùng nguồn, cùng host; không phải benchmark','Khoảng đo trong metrics (giây)',display=[f"{r['elapsed_seconds']:.2f} s" for r in metrics])
# Light architecture and lifecycle diagrams reused in both report and slides.
im=Image.new('RGB',(1800,1100),'white');d=ImageDraw.Draw(im)
def box(x,y,w,h,head,sub,fill='#e8f0fe',border=BLUE):
    d.rounded_rectangle((x,y,x+w,y+h),radius=20,fill=fill,outline=border,width=3)
    d.text((x+24,y+20),head,font=font(40),fill=DARK)
    for i,line in enumerate(sub.split('\n')):d.text((x+24,y+66+i*42),line,font=font(36),fill=MUTED)
def arrow(x1,y1,x2,y2,color=BLUE):
    d.line((x1,y1,x2,y2),fill=color,width=4)
    import math
    angle=math.atan2(y2-y1,x2-x1);pts=[(x2,y2)]+[(x2-20*math.cos(angle+t),y2-20*math.sin(angle+t)) for t in [-.45,.45]];d.polygon(pts,fill=color)
d.text((55,30),'Kiến trúc ingestion và ranh giới quyền',font=font(52),fill=DARK)
d.rounded_rectangle((420,130,1730,820),radius=28,outline='#bdc1c6',width=3)
d.text((455,145),'Compose network riêng · NameNode/DataNode single-node',font=font(36),fill=MUTED)
box(40,260,300,165,'CSV nguồn','movies.csv\nratings.csv','#f1f3f4','#80868b')
box(455,230,310,165,'MySQL','movies\nread-only')
box(455,530,310,165,'MongoDB','ratings\nread-only')
box(900,360,310,175,'Spark','local[2]\nDB readers','#e0f2f1',TEAL)
box(1340,230,340,165,'HDFS Parquet','raw/movies\nraw/ratings')
box(1340,530,340,165,'HDFS report CSV','canonical · 4 columns')
arrow(340,310,455,310);arrow(340,380,455,610);arrow(765,310,900,415);arrow(765,610,900,480)
arrow(1210,415,1340,310);arrow(1340,380,1210,450,TEAL);arrow(1210,500,1340,610)
d.text((1400,420),'read-back',font=font(32),fill=TEAL)
d.text((875,548),'write after transform',font=font(28),fill=MUTED)
box(350,890,1200,180,'Verifier độc lập','CSV ↔ MySQL ↔ MongoDB ↔ HDFS Parquet/report\nPython expected riêng · so values, schema, hash','#fef7e0','#b06000')
arrow(190,425,350,935,'#b06000');arrow(1510,695,1510,890,'#b06000')
im.save(ASSETS/'architecture.png')
im=Image.new('RGB',(1800,700),'white');d=ImageDraw.Draw(im)
d.text((70,30),'Vòng đời run và công bố kết quả',font=font(52),fill=DARK)
for x,head,sub in [(60,'Reserve ID','mkdir độc quyền'),(470,'Running','đọc / kiểm / ghi'),(880,'Finalize','audit + shutdown'),(1290,'Success','metrics cuối')]:box(x,170,350,150,head,sub)
for x in [410,820,1230]:arrow(x,245,x+60,245)
box(650,470,530,165,'Failed','thu hồi metrics\nfailure.json','#fce8e6','#c5221f')
for x in [645,1055]:arrow(x,320,915,470,'#c5221f')
im.save(ASSETS/'lifecycle.png')
print(json.dumps(analysis,ensure_ascii=False,indent=2))
