"""Stored HTTP evidence keeps the observed page but never the reviewer behind a review."""
import hashlib
import json
from pathlib import Path

import pytest
import requests

from ingestion.evidence import ResponseEvidence

pytestmark = pytest.mark.unit

# Invented identities; none of these may survive in a stored file.
REVIEWER = {'id': 90017731, 'full_name': 'Nguyễn Kiểm Thử', 'email': 'reviewer@example.invalid',
            'region': 'Vùng Thử Nghiệm', 'avatar_url': 'https://img.example.invalid/avatar-90017731.jpg',
            'contribute_info': {'avatar': 'https://img.example.invalid/contribute-1.jpg',
                                'summary': {'joined_time': 'Đã tham gia 7 năm'}}}
SECRETS = ('90017731', 'Nguyễn Kiểm Thử', 'reviewer@example.invalid', 'Vùng Thử Nghiệm',
           'avatar-90017731', 'contribute-1', 'Đã tham gia 7 năm', 'Trần Bình Luận', '55512345', 'avatar-55512345')
REVIEW = {'id': 456, 'product_id': 123, 'rating': 4, 'title': 'Hài lòng', 'content': 'Máy chạy tốt',
          'created_at': 1793664000, 'customer_id': 90017731, 'created_by': REVIEWER,
          'comments': [{'id': 9, 'content': 'Cảm ơn bạn', 'fullname': 'Trần Bình Luận', 'customer_id': 55512345,
                        'avatar_url': 'https://img.example.invalid/avatar-55512345.jpg'}]}


def response(body):
    result = requests.Response()
    result.status_code = 200
    result.url = 'https://source.example/api/v2/reviews?product_id=123'
    result._content = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False).encode()
    return result


def store(tmp_path, body, rows=({'id': 456},)):
    stamped = ResponseEvidence('fixture', 'parser-v1', directory=tmp_path, run_id='run').stamp(list(rows), response(body))
    proof = stamped[0]['_source_provenance']
    return stamped, proof, Path(proof['evidence_ref']).read_bytes()


def assert_no_identity(stored):
    text = stored.decode('utf-8')
    leaked = [value for value in SECRETS if value in text or json.dumps(value)[1:-1] in text]
    assert leaked == []


def test_review_api_evidence_drops_reviewer_identity_but_keeps_the_review(tmp_path):
    _, proof, stored = store(tmp_path, {'data': [REVIEW], 'paging': {'total': 1}})
    assert_no_identity(stored)
    kept = json.loads(stored)['data'][0]
    assert {key: kept[key] for key in ('id', 'product_id', 'rating', 'title', 'content', 'created_at')} == {
        key: REVIEW[key] for key in ('id', 'product_id', 'rating', 'title', 'content', 'created_at')}
    assert kept['comments'][0]['content'] == 'Cảm ơn bạn'
    assert json.loads(stored)['paging'] == {'total': 1}
    assert hashlib.sha256(stored).hexdigest() == proof['evidence_sha256']


def test_removed_values_are_marked_and_missing_values_stay_missing(tmp_path):
    _, _, stored = store(tmp_path, {'data': [dict(REVIEW, customer_id=None)]})
    kept = json.loads(stored)['data'][0]
    assert kept['created_by'] == '[redacted]'
    assert kept['customer_id'] is None


def test_ascii_escaped_json_evidence_is_redacted_too(tmp_path):
    _, _, stored = store(tmp_path, json.dumps({'data': [REVIEW]}, ensure_ascii=True).encode())
    assert_no_identity(stored)


def test_rows_handed_to_the_parser_are_not_changed(tmp_path):
    stamped, _, _ = store(tmp_path, {'data': [REVIEW]}, rows=[REVIEW])
    assert {key: stamped[0][key] for key in REVIEW} == REVIEW


def test_product_page_evidence_drops_embedded_reviewers_and_keeps_the_offer(tmp_path):
    state = {'props': {'initialState': {'productv2': {'reviewData': {'response': {'data': [REVIEW]}}}}}}
    offer = {'@context': 'https://schema.org', '@graph': [{
        '@type': 'Product', 'name': 'Điện thoại', 'offers': {'price': '10.50', 'priceCurrency': 'VND'},
        'review': [{'@type': 'Review', 'author': {'@type': 'Person', 'name': 'Nguyễn Kiểm Thử'},
                    'reviewBody': 'Máy chạy tốt'}]}]}
    seller = {'@type': 'Organization', 'name': 'Shop', 'email': 'shop@example.invalid', 'telephone': '1900'}
    html = ('<!doctype html><html><head><title>Điện thoại</title>'
            f'<script type="application/ld+json">{json.dumps(offer, ensure_ascii=False)}</script>'
            f'<script type="application/ld+json">{json.dumps(seller)}</script>'
            f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(state)}</script>'
            '<script>window.boot = {"customer": null};</script></head><body><h1>Điện thoại</h1></body></html>')
    _, proof, stored = store(tmp_path, html.encode())
    assert_no_identity(stored)
    text = stored.decode()
    assert json.dumps(seller) in text and '"price":"10.50"' in text.replace(' ', '')
    assert '<h1>Điện thoại</h1>' in text and 'window.boot' in text and text.count('</script>') == 4
    assert hashlib.sha256(stored).hexdigest() == proof['evidence_sha256']


def test_redacted_script_text_cannot_close_its_script_element(tmp_path):
    state = json.dumps({'data': [dict(REVIEW, content='a </script><b>x')]}).replace('</', '<\\/')
    html = f'<html><script id="__NEXT_DATA__" type="application/json">{state}</script></html>'
    _, _, stored = store(tmp_path, html.encode())
    assert_no_identity(stored)
    assert stored.decode().count('</script>') == 1


@pytest.mark.parametrize('as_array', [False, True])
def test_untyped_jsonld_review_author_is_removed_but_article_author_survives(tmp_path, as_array):
    review = {'author': 'Nguyễn Kiểm Thử' if as_array else {'name': 'Nguyễn Kiểm Thử', '@id': '90017731'},
              'reviewBody': 'Review text'}
    page = {'@graph': [{'@type': 'Product', 'review': [review] if as_array else review},
                       {'@type': 'Article', 'author': {'name': 'Article writer'}}]}
    body = f'<script type="application/ld+json">{json.dumps(page, ensure_ascii=False)}</script>'
    _, _, stored = store(tmp_path, body.encode())
    assert_no_identity(stored)
    assert b'Article writer' in stored and b'Review text' in stored


@pytest.mark.parametrize('body', [b'{"data":[{"id":1, "name" : "Phone"}]}',
                                  '<html><body>Trang không có người đánh giá</body></html>'.encode(),
                                  b'\xff\xfe binary'])
def test_evidence_without_reviewers_is_stored_byte_for_byte(tmp_path, body):
    _, proof, stored = store(tmp_path, body)
    assert stored == body
    assert proof['evidence_sha256'] == hashlib.sha256(body).hexdigest()


@pytest.mark.parametrize('body', [
    b'{"data":[{"customer_id": 90017731, "full_name": "truncated',
    '<html><script>window.state = {"created_by":{"full_name":"Nguyễn Kiểm Thử"}};</script></html>'.encode(),
])
def test_identity_that_cannot_be_redacted_is_refused_instead_of_stored(tmp_path, body):
    with pytest.raises(RuntimeError, match='personal'):
        store(tmp_path, body)
    assert not list(tmp_path.rglob('*.http'))


def test_the_same_observation_reuses_its_redacted_evidence_file(tmp_path):
    evidence = ResponseEvidence('fixture', 'parser-v1', directory=tmp_path, run_id='run')
    first = evidence.stamp([{}], response({'data': [REVIEW]}))[0]['_source_provenance']['evidence_ref']
    assert evidence.stamp([{}], response({'data': [REVIEW]}))[0]['_source_provenance']['evidence_ref'] == first
