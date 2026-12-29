import logging
import tempfile
import unittest
from unittest.mock import patch

import cdawmeta


def dataset(time_type):
  variables = {
    'Epoch': {
      'VarDescription': {'DataType': time_type},
      'VarAttributes': {'VAR_TYPE': 'support_data', 'CATDESC': 'Time', 'VAR_NOTES': 'Time'},
    },
    'B': {
      'VarDescription': {'DataType': 'CDF_REAL4'},
      'VarAttributes': {
        'VAR_TYPE': 'data', 'DEPEND_0': 'Epoch', 'CATDESC': 'Field', 'VAR_NOTES': 'Field',
        'FIELDNAM': 'B', 'FILLVAL': -1e31, 'UNITS': 'nT', 'FORMAT': 'F7.2',
      },
    },
  }
  times = {
    'startDate': '2024-01-01T00:00:00Z', 'stopDate': '2024-02-01T00:00:00Z',
    'sampleStartDate': '2024-01-01T00:00:00Z', 'sampleStopDate': '2024-01-01T01:00:00Z',
  }
  return {
    'id': 'TEST', 'allxml': {},
    'master_resolved': {'data': {'CDFVariables': variables}},
    'cadence': {'data': {'Epoch': [{'counts': [{'duration_iso8601': 'PT1S', 'fraction': 1}]}]}},
    'start_stop': {'data': times},
  }


class HapiTimeTest(unittest.TestCase):

  def generate(self, time_type):
    logger = logging.getLogger('test_hapi')
    with tempfile.TemporaryDirectory() as tmp, patch.object(cdawmeta, 'DATA_DIR', tmp):
      return cdawmeta.generators.hapi(dataset(time_type), logger)

  def test_time_length(self):
    for time_type, length in [('CDF_EPOCH', 24), ('CDF_TIME_TT2000', 30), ('CDF_EPOCH16', 30)]:
      with self.subTest(time_type=time_type):
        catalog = self.generate(time_type)
        time = catalog[0]['info']['parameters'][0]
        self.assertEqual(time['type'], 'isotime')
        self.assertEqual(time['x_cdf_DataType'], time_type)
        self.assertEqual(time['length'], length)

  def test_only_epoch16_warns_about_truncation_once(self):
    with self.assertLogs('test_hapi', level='WARNING') as logs:
      for time_type in ['CDF_EPOCH', 'CDF_EPOCH16', 'CDF_TIME_TT2000']:
        self.generate(time_type)
    self.assertEqual(len(logs.records), 1)
    message = logs.records[0].getMessage()
    self.assertIn('TEST', message)
    self.assertIn('Epoch', message)
    self.assertIn('picosecond', message)
    self.assertIn('nanosecond', message)
