"""Document-only regression tests; run with the pinned documents interpreter."""
from pathlib import Path
import re
import tempfile
import unittest
from pptx import Presentation
import verify_academic_documents as checks
import build_academic_report as report
import build_academic_slides as slides

class ReportEvidenceBindingTests(unittest.TestCase):
    def test_hdfs_template_values_come_from_run_metrics(self):
        metrics={
            'hdfs_run_uri':'hdfs://namenode:9000/bda501/movielens/runs/run-1',
            'runtime':{'provenance':{
                'hdfs_server_image_ref':'ghcr.io/apache/hadoop:3.4.3@sha256:'+'a'*64,
                'hadoop_client_version':'3.3.4',
            }},
        }
        self.assertEqual(report.hdfs_template_values(metrics),{
            'hdfs_run_uri':metrics['hdfs_run_uri'],
            'hdfs_base_uri':'hdfs://namenode:9000/bda501/',
            'hdfs_run_relative':'movielens/runs/run-1/',
            'hdfs_server_image':metrics['runtime']['provenance']['hdfs_server_image_ref'],
            'hdfs_server_tag':'ghcr.io/apache/hadoop:3.4.3',
            'hdfs_server_version':'3.4.3',
            'hadoop_client_version':'3.3.4',
        })

    def test_missing_hdfs_run_identity_is_rejected(self):
        with self.assertRaisesRegex(ValueError,'HDFS run provenance is incomplete'):
            report.hdfs_template_values({'runtime':{'provenance':{}}})

    def test_report_validator_rejects_missing_hdfs_round_trip(self):
        with self.assertRaisesRegex(AssertionError,'HDFS architecture description incomplete'):
            checks.validate_hdfs_architecture_text('Spark reads two databases and produces a CSV file.')

    def test_report_validator_accepts_canonical_hdfs_flow(self):
        text=('Spark writes raw/movies and raw/ratings Parquet snapshots to '
              'hdfs://namenode:9000/bda501, đọc lại các snapshot đó rồi mới transform, '
              'then writes the report canonical to HDFS.')
        self.assertTrue(checks.validate_hdfs_architecture_text(text))

    def test_slide_runtime_label_uses_per_run_hdfs_provenance(self):
        metrics={'hdfs_run_uri':'hdfs://namenode:9000/bda501/movielens/runs/run-1','runtime':{'provenance':{
            'hdfs_server_image_ref':'ghcr.io/apache/hadoop:3.4.3@sha256:'+'a'*64,
            'hadoop_client_version':'3.3.4',
        }}}
        self.assertEqual(slides.hdfs_runtime_label(metrics),'3.3.4 / 3.4.3')
        self.assertTrue(slides.PIPELINE_HEADER.endswith('→ HDFS'))

class SlideNotesGateTests(unittest.TestCase):
    def test_current_deck_passes_semantic_and_notes_readback(self):
        self.assertEqual(checks.validate_slides()['status'],'passed')

    def test_truncated_note_is_rejected(self):
        real=checks.ROOT
        with tempfile.TemporaryDirectory(prefix='notes-gate-',dir=real/'.superpowers') as directory:
            temp=Path(directory);(temp/'docs/slides').mkdir(parents=True)
            for name in ['report','evidence']:(temp/'docs'/name).symlink_to(real/'docs'/name,target_is_directory=True)
            for name in ['build-metadata.json','ThuyetTrinh.pdf']:(temp/'docs/slides'/name).symlink_to(real/'docs/slides'/name)
            prs=Presentation(real/'docs/slides/ThuyetTrinh.pptx')
            note=prs.slides[0].notes_slide.notes_text_frame
            parts=note.text.split('\n\n')
            # Keep section trace, overall length and run ID; corrupt only a source paragraph.
            index=next(i for i,value in enumerate(parts) if i and len(value)>100)
            parts[index]=parts[index][:len(parts[index])//2]
            note.text='\n\n'.join(parts)
            prs.save(temp/'docs/slides/ThuyetTrinh.pptx')
            checks.ROOT=temp
            try:
                with self.assertRaisesRegex(AssertionError,'notes split or changed a source paragraph'):
                    checks.validate_slides()
            finally:checks.ROOT=real

class ArchitectureDiagramLayoutTests(unittest.TestCase):
    def test_architecture_annotations_do_not_overlap_diagram_boxes(self):
        from PIL import Image, ImageDraw, ImageFont
        source=(Path(__file__).with_name('analyze_data.py')).read_text()
        architecture_source=source.split("im=Image.new('RGB',(1800,1100)",1)[1].split("im=Image.new('RGB',(1800,700)",1)[0]
        draw=ImageDraw.Draw(Image.new('RGB',(1800,1100),'white'))
        font_path='/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf'
        boxes=[tuple(map(int,match)) for match in re.findall(
            r'^box\((\d+),(\d+),(\d+),(\d+),',architecture_source,re.MULTILINE)]
        self.assertGreaterEqual(len(boxes),7,'Expected all architecture nodes and verifier box')
        for label in ('read-back','write after transform'):
            match=re.search(
                rf"d\.text\(\((\d+),(\d+)\),'{re.escape(label)}',font=font\((\d+)\)",
                architecture_source)
            if match is None:self.fail(f'Missing positioned diagram annotation: {label}')
            x,y,size=map(int,match.groups())
            bbox=draw.textbbox((x,y),label,font=ImageFont.truetype(font_path,size))
            for bx,by,bw,bh in boxes:
                node=(bx,by,bx+bw,by+bh)
                overlaps=bbox[0]<node[2] and bbox[2]>node[0] and bbox[1]<node[3] and bbox[3]>node[1]
                self.assertFalse(overlaps,f"{label!r} overlaps diagram node {node}")

class SlideArchitectureLayoutTests(unittest.TestCase):
    def test_slide_architecture_annotations_clear_nodes_and_arrows(self):
        source=Path(__file__).with_name('build_academic_slides.py').read_text()
        section=source.split('    # 07',1)[1].split('    # 08',1)[0]
        nodes=[tuple(map(float,match)) for match in re.findall(
            r'^\s*node\(([\d.]+),([\d.]+),([\d.]+),',section,re.MULTILINE)]
        arrows=[tuple(map(float,match)) for match in re.findall(
            r'arrow\(([\d.]+),([\d.]+),([\d.]+),([\d.]+)\)',section)]
        self.assertEqual(len(nodes),6,'Expected six nodes on architecture slide')
        self.assertGreaterEqual(len(arrows),7,'Expected the architecture data-flow arrows')
        for label in ('read-back','canonical write'):
            match=re.search(
                rf"text\(s,([\d.]+),([\d.]+),([\d.]+),([\d.]+),'{re.escape(label)}',",
                section)
            if match is None:self.fail(f'Missing positioned slide annotation: {label}')
            x,y,w,h=map(float,match.groups());rect=(x-.04,y-.04,x+w+.04,y+h+.04)
            for nx,ny,nw in nodes:
                node=(nx,ny,nx+nw,ny+1.15)
                overlap=rect[0]<node[2] and rect[2]>node[0] and rect[1]<node[3] and rect[3]>node[1]
                self.assertFalse(overlap,f'{label!r} overlaps slide node {node}')
            for x1,y1,x2,y2 in arrows:
                for step in range(101):
                    ratio=step/100
                    px=x1+(x2-x1)*ratio;py=y1+(y2-y1)*ratio
                    if rect[0]<=px<=rect[2] and rect[1]<=py<=rect[3]:
                        self.fail(f'{label!r} intersects arrow {(x1,y1,x2,y2)}')

if __name__=='__main__':unittest.main()
