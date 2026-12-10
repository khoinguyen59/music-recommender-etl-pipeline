"""Immutable collection contracts; plans without a policy keep legacy behavior."""

MODES = ('demographic', 'interactions')
POLICY_VERSION = 4


def make_policy(mode='demographic', metadata_policy=None, release_validation=None,
                min_listens=500, min_span_days=60, min_loves=None, activity_metric='span',
                listen_scope=None, version=None, selection_rule=None, include_hates=None):
    if mode not in MODES:
        raise ValueError('Unknown collection mode')
    version = version if version is not None else (4 if include_hates else 1 if mode == 'demographic' else
              2 if listen_scope == 'user' or selection_rule == 'listen-threshold' else 3)
    listen_scope = listen_scope or ('user' if version == 1 or mode == 'demographic' and version < 4 else 'user-recording')
    min_loves = (0 if version>=3 else 2) if min_loves is None else min_loves
    if version not in (1,2,3,4) or listen_scope not in ('user','user-recording') or (version == 1 and listen_scope != 'user'):
        raise ValueError('Unsupported threshold scope or policy version')
    if include_hates not in (None, False, True) or include_hates is not None and bool(include_hates) != (version >= 4):
        raise ValueError('Love/hate policy requires a separate v4 state; old checkpoints are never migrated silently')
    if version<3 and selection_rule not in (None,'listen-threshold'):
        raise ValueError('Cannot change an older checkpoint to the OR rule; start a separate state')
    result = {'version': version, 'mode': mode,
              'metadata_policy': metadata_policy or ('complete' if mode == 'demographic' and version < 4 else 'available'),
              'release_validation': release_validation or ('tracklist' if mode == 'demographic' and version < 4 else 'recording'),
              'min_listens_exclusive': min_listens, 'min_activity_days_exclusive': min_span_days,
              'min_distinct_loves_inclusive': min_loves, 'activity_metric': activity_metric}
    if version >= 2:
        result['listen_threshold_scope'] = listen_scope
    if version >= 3:
        if (mode != 'interactions' and version < 4) or listen_scope != 'user-recording' or selection_rule not in (None,'love-or-frequent'):
            raise ValueError('Policy v3 requires interactions/user-recording/love-or-frequent')
        result.update(selection_rule='love-or-frequent', activity_history='all-before-item-filter',
                      min_distinct_loves_inclusive=0)
        if min_loves != 0:
            raise ValueError('OR policy does not require a minimum number of loves; use --min-loves 0')
    if version >= 4:
        result.update(include_hates=True, feedback_scores=[1,-1],
                      hate_selection='explicit-negative-feedback-for-qualified-users')
    if result['metadata_policy'] not in ('available', 'complete') or result['release_validation'] not in ('recording', 'tracklist'):
        raise ValueError('Unknown metadata or release policy')
    if type(min_listens) is not int or min_listens < 0 or type(min_loves) is not int or min_loves < (0 if version>=3 else 1):
        raise ValueError('Invalid count threshold')
    if type(min_span_days) not in (int, float) or not 0 <= min_span_days < float('inf'):
        raise ValueError('Activity threshold must be finite and nonnegative')
    if activity_metric not in ('span', 'active-days'):
        raise ValueError('Unknown activity metric')
    if mode == 'demographic' and version < 4 and result != {
        'version': 1, 'mode': 'demographic', 'metadata_policy': 'complete', 'release_validation': 'tracklist',
        'min_listens_exclusive': 500, 'min_activity_days_exclusive': 60,
        'min_distinct_loves_inclusive': 2, 'activity_metric': 'span'}:
        raise ValueError('Demographic mode preserves the original complete-case rules; use interactions for configurable rules')
    return result


def current(state):
    plan = state.get('plan') or {}
    policy = plan.get('policy')
    if policy is None:
        return make_policy()
    if policy.get('version') not in (1,2,3,POLICY_VERSION):
        raise ValueError('Unsupported policy version; no checkpoint was reset')
    expected = make_policy(policy['mode'], policy['metadata_policy'], policy['release_validation'],
                           policy['min_listens_exclusive'], policy['min_activity_days_exclusive'],
                           policy['min_distinct_loves_inclusive'], policy['activity_metric'],
                           policy.get('listen_threshold_scope','user'), policy['version'],policy.get('selection_rule'),policy.get('include_hates'))
    if expected != policy:
        raise ValueError('Invalid frozen collection policy')
    return expected


def requested(args, existing=None):
    """Explicit changes are rejected; omitted options resume the pinned contract."""
    old = existing or make_policy()
    values = {key: getattr(args, key, None) for key in
              ('mode', 'metadata_policy', 'release_validation', 'min_listens', 'min_span_days', 'min_loves', 'activity_metric','listen_scope','selection_rule','include_hates')}
    fresh_or = not existing and (values['mode'] == 'interactions' or values['include_hates']) and values['listen_scope'] != 'user' and values['selection_rule'] != 'listen-threshold'
    result = make_policy(values['mode'] or old['mode'],
                         values['metadata_policy'] if values['metadata_policy'] is not None else (old['metadata_policy'] if existing else None),
                         values['release_validation'] if values['release_validation'] is not None else (old['release_validation'] if existing else None),
                         values['min_listens'] if values['min_listens'] is not None else old['min_listens_exclusive'],
                         values['min_span_days'] if values['min_span_days'] is not None else old['min_activity_days_exclusive'],
                         values['min_loves'] if values['min_loves'] is not None else (0 if fresh_or else old['min_distinct_loves_inclusive']),
                         values['activity_metric'] or old['activity_metric'],
                         values['listen_scope'] or (old.get('listen_threshold_scope','user') if existing else None),
                         old['version'] if existing else None,
                         values['selection_rule'] or (old.get('selection_rule') if existing else None),
                         values['include_hates'] if values['include_hates'] is not None else old.get('include_hates') if existing else None)
    if existing and result != existing:
        raise ValueError('Collection policy differs from this checkpoint. Use a separate new --state; never reuse the old scan cursor for a wider population')
    return result


def interactions(state):
    return modern(current(state))


def modern(contract):
    return contract['mode'] == 'interactions' or contract['version'] >= 4


def per_user_recording(contract):
    return contract.get('listen_threshold_scope','user') == 'user-recording'


def preference_or(contract):
    return contract.get('selection_rule') == 'love-or-frequent'
