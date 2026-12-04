"""Offline reviewer for sanitized manifests; never opens manifest-supplied paths."""
import json
import re
import sys
from pathlib import Path


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def digest_map(data):
    require(isinstance(data, dict), 'digest map required')
    for name, value in data.items():
        require(isinstance(name, str) and name.strip(), 'missing reference name')
        require(isinstance(value, str) and re.fullmatch('[0-9a-f]{64}', value), 'invalid digest')
    return data


def package(data):
    before, after = data['before'], data['after']
    require(isinstance(before['name'], str) and before['name'].strip() and before['name'] == after['name'], 'package identity mismatch')
    for snapshot in (before, after):
        require(snapshot['complete'] is True, 'package manifest incomplete')
        digest_map(snapshot['files'])
        require('SKILL.md' in snapshot['files'], 'missing manifest entry')
        caps = snapshot['capabilities']
        require(isinstance(caps, list) and all(isinstance(item, str) and item.strip() for item in caps), 'invalid capabilities')
    left, right = before['files'], after['files']
    old_caps, new_caps = set(before['capabilities']), set(after['capabilities'])
    delta = {
        'added': sorted(right.keys() - left.keys()), 'removed': sorted(left.keys() - right.keys()),
        'modified': sorted(key for key in left.keys() & right.keys() if left[key] != right[key]),
        'capabilities_added': sorted(new_caps - old_caps), 'capabilities_removed': sorted(old_caps - new_caps),
    }
    return {'name': before['name'], 'status': 'review' if any(delta.values()) else 'manifests_equal', 'changes': delta}


def evidence(data):
    require(isinstance(data['report_task'], str) and data['report_task'].strip() and data['report_task'] == data['index_task'], 'task identity mismatch')
    require(type(data['complete']) is bool, 'index completeness unknown')
    index = digest_map(data['index'])
    require(isinstance(data['sections'], dict) and data['sections'], 'missing sections')
    result = {}
    for section, refs in sorted(data['sections'].items()):
        digest_map(refs)
        require(section.strip() and refs, 'section ID and nonempty references required')
        comparisons = {}
        for key, old in sorted(refs.items()):
            if key not in index:
                state = 'missing' if data['complete'] else 'index_incomplete'
            else:
                state = 'same_bytes' if old == index[key] else 'changed'
            comparisons[key] = state
        result[section] = {'review': any(value != 'same_bytes' for value in comparisons.values()), 'references': comparisons}
    return {'sections': result}


def unique_keys(pairs):
    out = {}
    for key, value in pairs:
        require(key not in out, 'duplicate JSON key')
        out[key] = value
    return out


def main():
    if len(sys.argv) != 2:
        sys.exit('usage: python -I verify.py MANIFEST.json')
    try:
        data = json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'), object_pairs_hook=unique_keys)
        require(isinstance(data, dict), 'expected an object')
        require(data.get('kind') in ('package', 'evidence'), 'unrecognized manifest kind')
        result = package(data) if data['kind'] == 'package' else evidence(data)
    except (ValueError, TypeError, KeyError, OSError):
        print(json.dumps({'status': 'not_comparable', 'reason': 'missing, invalid, inconsistent, or unreadable manifest'}))
        return 2
    print(json.dumps(result, ensure_ascii=True, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
