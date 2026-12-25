"""Optional local mirror of immutable committed Parquet shards."""
from pathlib import Path
import os, shutil

fast = Path(__file__).resolve().parents[2]/'work'/'next'/'ssd'
reserve = 5*1024**3

def shard(folder, i, mirror):
    part = folder/f'part={i}'
    dst = mirror/folder.name/part.name
    marker = dst/'complete'
    if folder.parent != mirror and marker.is_file():
        files = [dst/name for name in marker.read_text().splitlines()]
        if files and all(p.is_file() for p in files):
            return [p.as_posix() for p in files]
    # A missing or unreadable source must never turn into a false negative.
    try:
        files = sorted(p for p in part.iterdir() if p.suffix=='.parquet')
    except FileNotFoundError:
        # The original large index ranges have all 64 shards and an empty
        # marker. Newer ranges record the directories that were actually written.
        expected=(folder/'ready').read_text()
        if not expected or part.name in expected.split(','):
            raise IOError(f'missing historical index shard {part}')
        return []
    if not files:
        raise IOError(f'empty index shard {part}')
    src = [p.as_posix() for p in files]
    if folder.parent == mirror or not mirror.is_dir():
        return src
    try:
        if shutil.disk_usage(mirror).free < reserve + sum(p.stat().st_size for p in files):
            return src
        dst.mkdir(parents=True,exist_ok=True)
        tmp = dst/f'copy-{os.getpid()}.tmp'
        for p in files:
            with p.open('rb') as a,tmp.open('wb') as b:
                shutil.copyfileobj(a,b,256*1024)
            if tmp.stat().st_size != p.stat().st_size:
                raise IOError('incomplete shard copy')
            tmp.replace(dst/p.name)
        tmp.write_text('\n'.join(p.name for p in files))
        tmp.replace(marker)
        return [(dst/p.name).as_posix() for p in files]
    except (OSError,MemoryError):
        return src
