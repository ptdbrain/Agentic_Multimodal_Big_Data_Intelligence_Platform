"""Plan a web review ID migration from an immutable Bronze JSONL export.

The inventory is a JSON array of all current review IDs in the affected
Silver scope. The optional remapped export is a staging ETL input.
"""
import argparse
import hashlib
import json
import math
import re
import sys
from collections import defaultdict
from pathlib import Path

if str(Path(__file__).resolve().parents[1]) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ingestion.identity import make_web_review_id
from ingestion.privacy import is_anonymized_user_id

LEGACY_ID = re.compile(r'web_rv_[0-9a-f]{24}')


def _payload(row):
    return row.get('payload', row)


def _prove_mapping(row):
    product, user, text = (row.get(key) for key in ('product_id', 'user_id', 'review_text'))
    date, raw_rating, rating = (row.get(key) for key in ('review_date', 'rating_raw', 'rating'))
    if not isinstance(product, str) or not product or not isinstance(text, str) or not is_anonymized_user_id(user):
        return None
    material = json.dumps([product, user, text, date, raw_rating], ensure_ascii=False, sort_keys=True)
    original_id = 'web_rv_' + hashlib.sha256(material.encode()).hexdigest()[:24]
    if original_id != row['review_id']:
        return None
    if rating is not None and (type(rating) not in (int, float) or not math.isfinite(rating)):
        return None
    if date is not None and not isinstance(date, str):
        return None
    return make_web_review_id(product, text, date, rating)


def reconcile(bronze_rows, current_review_ids):
    inventory = set(current_review_ids)
    legacy_ids = {value for value in inventory if LEGACY_ID.fullmatch(value)}
    candidates = defaultdict(set)
    unverified = set()
    for event in bronze_rows:
        row = _payload(event)
        old_id = row.get('review_id')
        if row.get('source') != 'web_crawler' or not isinstance(old_id, str) or not LEGACY_ID.fullmatch(old_id):
            continue
        legacy_ids.add(old_id)
        target = _prove_mapping(row)
        if target is None:
            unverified.add(old_id)
        else:
            candidates[old_id].add(target)

    by_target = defaultdict(list)
    mappings = {}
    ambiguous = {}
    for old_id, targets in sorted(candidates.items()):
        if len(targets) != 1:
            ambiguous[old_id] = sorted(targets)
            continue
        target = next(iter(targets))
        mappings[old_id] = target
        by_target[target].append(old_id)
    for target, old_ids in by_target.items():
        if len(old_ids) > 1:
            ambiguous[target] = sorted(old_ids)
    missing = (legacy_ids - candidates.keys()) | unverified
    blockers = {}
    if missing:
        blockers['missing_or_unverified'] = sorted(missing)
    if ambiguous:
        blockers['ambiguous'] = ambiguous
    return {'mappings': mappings, 'blockers': blockers,
            'already_present_targets': sorted(set(mappings.values()) & inventory)}


def remap_bronze(bronze_rows, report):
    if report['blockers']:
        raise ValueError('Review ID reconciliation is blocked by unresolved evidence')
    mappings = report['mappings']
    result = []
    for event in bronze_rows:
        row = _payload(event)
        target = mappings.get(row.get('review_id')) if row.get('source') == 'web_crawler' else None
        if target is None:
            result.append(event)
            continue
        if _prove_mapping(row) != target:
            raise ValueError('Bronze payload does not match the proved review ID mapping')
        mapped = dict(row, review_id=target)
        result.append(mapped if row is event else dict(event, payload=mapped))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bronze-jsonl', type=Path, required=True)
    parser.add_argument('--silver-ids', type=Path, required=True)
    parser.add_argument('--staging-output', type=Path, help='Write a new remapped JSONL file')
    args = parser.parse_args()
    with args.bronze_jsonl.open(encoding='utf-8') as src:
        rows = [json.loads(line) for line in src if line.strip()]
    inventory = json.loads(args.silver_ids.read_text(encoding='utf-8'))
    if not isinstance(inventory, list) or any(not isinstance(value, str) for value in inventory):
        parser.error('Silver inventory must be a JSON array of string review IDs')
    report = reconcile(rows, inventory)
    print(json.dumps(report, indent=2))
    if report['blockers']:
        return 1
    if args.staging_output:
        remapped = remap_bronze(rows, report)
        with args.staging_output.open('x', encoding='utf-8') as out:
            for event in remapped:
                out.write(json.dumps(event, ensure_ascii=False) + '\n')
    return 0


if __name__ == '__main__':
    sys.exit(main())
