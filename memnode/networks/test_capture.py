"""capture.py on made-up answers: no network is asked.

    python3 -m unittest test_capture
"""
import io
import json
import pathlib
import tempfile
import unittest
from unittest import mock

import capture

ID = '%016x' % 7 + 'ab' * 24


def head(this=ID, **raw):
    return {'blockID': this, 'block_header': {'raw_data': {'number': 7, 'timestamp': 21000, **raw}}}


class Capture(unittest.TestCase):
    def written(self, block):
        """What is written where every head asked for is this block; None where nothing is."""
        def answer(request, timeout):
            told = {'getnowblock': block, 'getchainparameters': {'chainParameter': [{'key': 'getEnergyFee', 'value': 100}]},
                    'getaccountresource': dict.fromkeys(capture.TOTALS, 1)}[request.full_url.rpartition('/')[2]]
            return io.BytesIO(json.dumps(told).encode())
        with tempfile.TemporaryDirectory() as directory, \
             mock.patch.object(capture, '__file__', directory + '/capture.py'), \
             mock.patch.object(capture.urllib.request, 'urlopen', answer), \
             mock.patch.object(capture.time, 'sleep'), mock.patch('builtins.print'):
            file = pathlib.Path(directory) / 'nile.json'
            try:
                capture.main('nile')
            except SystemExit:
                self.assertFalse(file.exists())
                return None
            return json.loads(file.read_text())

    def test_the_head_is_written_with_its_number_id_and_time(self):
        for this in (ID, ID.upper()):
            self.assertEqual(self.written(head(this))['first_block'], {'number': 7, 'id': this, 'time': '1970-01-01T00:00:21Z'})

    def test_a_head_that_is_no_block_ends_the_work(self):
        for block in (head('0_' + ID[2:]), head('0x' + ID[2:]), head(' ' + ID[1:]), head(ID[1:]),
                      head('%016x' % 8 + ID[16:]), head(None), head(number=7.0), head(number='7'), head(number=None),
                      head('%016x' % 1 + ID[16:], number=True), head(timestamp=21000.0), head(timestamp='21000'), head(timestamp=None)):
            with self.subTest(block):
                self.assertIsNone(self.written(block))


if __name__ == '__main__':
    unittest.main()
