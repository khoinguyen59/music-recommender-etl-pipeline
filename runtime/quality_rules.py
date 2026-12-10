"""Confirmed user-level quality gates, separate from field completeness."""

RULES={
    'version':'quality-rich-users/v1','target_users':5000,
    'minimum_clean_listens':1000,'minimum_distinct_recordings':20,
    'minimum_history_span_days_exclusive':60,
    'minimum_verified_loves_per_user':1,
    'minimum_users_with_verified_hate_in_final_dataset':1000,
    'hate_required_per_user':False,
    'preferred_clean_listens_exclusive':10000,
    'high_frequency_pair_exclusive':500,
    'high_frequency_is_independent_flag':True,
    'unrated_required':False,'unrated_quota':None,
    'retain_complete_unrated_listens':True,
    'listener_demographics_required':False,
    'counts_are':'Deduplicated real events with full requested listen, recording and every credited artist fields; aggregate API statistics are candidate evidence only',
    'history_span_is':'All user source events before item filtering in a disclosed complete source scope',
    'not_a_gate':'There is no 1000-listen maximum and no minimum 500 listens per pair',
}


def assess_user(user):
    reasons=[]
    if user.get('history_complete') is not True:reasons.append('complete_history_evidence_required')
    if user.get('event_counts_verified') is not True:reasons.append('event_level_counts_required')
    if user.get('retained_metadata_verified') is not True:reasons.append('all_retained_fields_required')
    for key,minimum in [('clean_listens',1000),('distinct_recordings',20),('verified_loves',1)]:
        if type(user.get(key)) is not int or user[key]<minimum:reasons.append(key+'_below_minimum')
    first,last=user.get('first_at'),user.get('last_at')
    if type(first) is not int or type(last) is not int or last-first<=60*86400:
        reasons.append('history_span_not_over_60_days')
    return {'eligible':not reasons,'reasons':reasons,
            'has_verified_hate':type(user.get('verified_hates')) is int and user['verified_hates']>0,
            'preferred_over_10000_clean':type(user.get('clean_listens')) is int and user['clean_listens']>10000}


def rank(user):
    result=assess_user(user)
    return (not result['preferred_over_10000_clean'],-user.get('clean_listens',0),
            -user.get('distinct_recordings',0),user['user_id'])


def select_dataset(users,*,target=5000,hate_users=1000):
    if not 0<=hate_users<=target:raise ValueError('Invalid hate user quota')
    identities=[u['user_id'] for u in users]
    if len(set(identities))!=len(identities):raise ValueError('Duplicate user in selection input')
    eligible=sorted((u for u in users if assess_user(u)['eligible']),key=rank)
    hates=[u for u in eligible if assess_user(u)['has_verified_hate']]
    # If undersupplied, return a truthful partial selection; never relax gates.
    selected=hates[:hate_users];chosen={u['user_id'] for u in selected}
    for user in eligible:
        if len(selected)>=target:break
        if user['user_id'] not in chosen:selected.append(user);chosen.add(user['user_id'])
    count_hates=sum(assess_user(u)['has_verified_hate'] for u in selected)
    return {'complete':len(selected)==target and count_hates>=hate_users,
            'users':sorted(selected,key=rank),'users_selected':len(selected),
            'users_with_hate':count_hates,'target_users':target,'minimum_hate_users':hate_users,
            'shortfall_users':max(0,target-len(selected)),'shortfall_hate_users':max(0,hate_users-count_hates)}
