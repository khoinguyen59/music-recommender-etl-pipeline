"""Runtime data paths, separate from packaged code. Defaults preserve local use."""
import os
from pathlib import Path

CODE_ROOT=Path(__file__).resolve().parent
def collection_home():return Path(os.environ.get('MUSIC_COLLECTION_HOME',str(CODE_ROOT))).resolve()
def portable():return bool(os.environ.get('MUSIC_COLLECTION_HOME'))
def genre_vocabulary():return Path(os.environ.get('MUSIC_GENRE_VOCAB',str(CODE_ROOT.parent/'sample5000-strict-api/batch-search-probe/genre-vocabulary.json'))).resolve()
def limits():
    cap=float(os.environ.get('MUSIC_DIRECT_MAX_GIB','3'));reserve=float(os.environ.get('MUSIC_FREE_RESERVE_GIB','6'))
    if not 0.05<=cap<=16 or not 0<=reserve<=20:raise ValueError('Unsafe runtime disk limits')
    return int(cap*1024**3),int(reserve*1024**3)
