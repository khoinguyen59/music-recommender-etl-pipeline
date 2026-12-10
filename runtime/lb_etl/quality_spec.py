"""An explicit derivation contract; never rewrite the source collection policy."""
import re

VERSION='quality-users/v1'
RECORD_FIELDS=('recording_mbid','title','artist_credit','artist_mbids','genres','tags','duration_ms','release_mbid','release_name','release_date')
ARTIST_FIELDS=('artist_mbid','name','type','country','area','genres','tags','aliases','life_span','gender','birth_date','formed_date')
LISTEN_FIELDS=('user_id','recording_mbid','listened_at','track_name','artist_name','release_name','recording_msid')
FEEDBACK_FIELDS=('user_id','recording_mbid','score','created','recording_msid')


def make(*,min_tracks=1):
    if type(min_tracks) is not int or min_tracks<1:raise ValueError('min_tracks must be positive')
    return {'version':VERSION,'selection':'all-metadata-complete-recordings','min_user_history_span_days_exclusive':60,
            'high_frequency_exclusive':500,'frequency_is_a_flag_not_an_item_gate':True,
            'min_complete_recordings_per_user':min_tracks,'recording_required_fields':list(RECORD_FIELDS),
            'artist_fields':list(ARTIST_FIELDS),'artist_required_fields':['artist_mbid','name','type','country','area','genres','tags'],
            'artist_conditional_fields':{'Person':['gender','birth_date'],'Group':['formed_date'],'Orchestra':['formed_date'],'Choir':['formed_date']},
            'artist_empty_aliases_valid':True,'partial_dates_valid_with_precision':True,
            'no_feedback_means':'No feedback observed in collected sources; not score=0 or confirmed never rated',
            'history_scope':'all-before-item-filter, complete per user in pinned dump',
            'listen_required_fields':list(LISTEN_FIELDS),'feedback_required_fields':list(FEEDBACK_FIELDS)}


def date_valid(value):
    from datetime import date
    if not isinstance(value,str) or not re.fullmatch(r'\d{4}(?:-\d{2}(?:-\d{2})?)?',value):return False
    try:date.fromisoformat(value+('-01-01' if len(value)==4 else '-01' if len(value)==7 else ''))
    except ValueError:return False
    return True


def artist_missing(value,contract):
    missing=[f for f in contract['artist_required_fields'] if not value.get(f)]
    for f in contract['artist_conditional_fields'].get(value.get('type'),[]):
        if not value.get(f) or f.endswith('date') and not date_valid(value[f]):missing.append(f)
    if not isinstance(value.get('aliases'),list):missing.append('aliases')
    if not isinstance(value.get('life_span'),dict):missing.append('life_span')
    return missing


def recording_missing(value):
    missing=[f for f in RECORD_FIELDS if not value.get(f)]
    if type(value.get('duration_ms')) is not int or value.get('duration_ms',0)<=0:missing.append('positive_duration_ms')
    if not date_valid(value.get('release_date')):missing.append('valid_release_date')
    if not value.get('release_relation_verified'):missing.append('verified_recording_release_membership')
    return list(dict.fromkeys(missing))
