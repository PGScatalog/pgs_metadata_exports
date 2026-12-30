import unittest
from unittest.mock import patch

import requests

from pgs_metadata_exports import rest_api_call


def response(status, content):
    result = requests.Response()
    result.status_code = status
    result.url = 'https://example.org/items'
    result._content = content
    return result


@patch('pgs_metadata_exports.time.sleep')
@patch('pgs_metadata_exports.requests.get')
class TestRestApi(unittest.TestCase):
    def test_retries_initial_request(self, get, sleep):
        get.side_effect = [response(503, b'busy'), response(200, b'{"id":1}')]
        self.assertEqual(rest_api_call('https://example.org', 'items'), {'id': 1})
        self.assertEqual(get.call_count, 2)
        sleep.assert_called_once_with(1)

    def test_retries_only_the_failed_page(self, get, sleep):
        next_url = 'https://example.org/items?page=2'
        get.side_effect = [
            response(200, b'{"results":[1],"count":2,"next":"https://example.org/items?page=2"}'),
            response(503, b'busy'),
            response(200, b'{"results":[2],"next":null}'),
        ]
        self.assertEqual(rest_api_call('https://example.org', 'items'), [1, 2])
        self.assertEqual([c.args[0] for c in get.call_args_list[1:]], [next_url, next_url])

    def test_reports_http_error_after_three_attempts(self, get, sleep):
        get.return_value = response(503, b'unavailable')
        with self.assertRaisesRegex(SystemExit, '503.*https://example.org/items'):
            rest_api_call('https://example.org', 'items')
        self.assertEqual(get.call_count, 3)
        self.assertEqual(sleep.call_count, 2)

    def test_does_not_retry_other_errors(self, get, sleep):
        get.return_value = response(404, b'not found')
        with self.assertRaisesRegex(SystemExit, '404'):
            rest_api_call('https://example.org', 'items')
        self.assertEqual(get.call_count, 1)
        sleep.assert_not_called()
