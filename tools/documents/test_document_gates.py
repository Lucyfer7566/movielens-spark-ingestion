"""Document-only regression tests; run with the pinned documents interpreter."""
from pathlib import Path
import tempfile
import unittest
from pptx import Presentation
import verify_academic_documents as checks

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

if __name__=='__main__':unittest.main()
