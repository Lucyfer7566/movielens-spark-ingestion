"""Rasterize every PDF page and build numbered contact sheets for inspection."""
from pathlib import Path
import subprocess
from PIL import Image, ImageDraw
ROOT=Path(__file__).resolve().parents[2]
for name,source in [('report',ROOT/'docs/report/BaoCao.pdf'),('slides',ROOT/'docs/slides/ThuyetTrinh.pdf')]:
    if not source.exists(): continue
    out=ROOT/'.superpowers/render'/name;out.mkdir(parents=True,exist_ok=True)
    for old in list(out.glob('page-*.png'))+list(out.glob('contact-*.png')):old.unlink()
    subprocess.run(['pdftoppm','-scale-to','1000','-png',str(source),str(out/'page')],check=True)
    paths=sorted(out.glob('page-*.png'))
    for start in range(0,len(paths),4):
        thumbs=[]
        for i,p in enumerate(paths[start:start+4],start=start+1):
            im=Image.open(p).convert('RGB');im.thumbnail((650,850))
            canvas=Image.new('RGB',(680,900),'#e2e8f0');canvas.paste(im,((680-im.width)//2,35));ImageDraw.Draw(canvas).text((20,10),f'{name} page {i}',fill='black');thumbs.append(canvas)
        sheet=Image.new('RGB',(1360,1800),'white')
        for j,im in enumerate(thumbs):sheet.paste(im,((j%2)*680,(j//2)*900))
        path=out/f'contact-{start//4+1}.png';sheet.save(path);print(path)
    print(name,len(paths),'pages')
