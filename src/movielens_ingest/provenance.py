"""Build metadata and immutable image identity supplied by the pinned host wrapper."""
from pathlib import Path
import hashlib
import json
import os

def package_fingerprint(folder: Path) -> str:
    digest=hashlib.sha256()
    for path in sorted(Path(folder).glob('*.py')):
        digest.update(path.name.encode()+b'\0'+path.read_bytes()+b'\0')
    return digest.hexdigest()

def runtime_provenance() -> dict:
    path=Path(os.environ.get('BDA501_BUILD_INFO','/opt/app/build-info.json'))
    build=json.loads(path.read_text()) if path.exists() else {}
    return {'image_id':os.environ.get('BDA501_IMAGE_ID'), 'code_revision':build.get('code_revision'), 'package_sha256':build.get('package_sha256'), 'observed_package_sha256':package_fingerprint(Path(__file__).parent), 'identity_method':'host wrapper pins image by content ID; build records revision and package bytes'}
