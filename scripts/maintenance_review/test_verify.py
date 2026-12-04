"""Synthetic regression cases; no model, subprocess, or external service."""
import json
import unittest
from pathlib import Path
from verify import evidence, package, unique_keys


def example(name):
    path = Path(__file__).parent / 'examples' / (name + '.json')
    return json.loads(path.read_text(encoding='utf-8'))


class ReviewCases(unittest.TestCase):
    def test_attachment_and_capability_change(self):
        observed = package(example('package'))
        self.assertEqual(observed['changes']['modified'], ['notes.txt'])
        self.assertEqual(observed['changes']['capabilities_added'], ['local-index'])
        self.assertEqual(observed['status'], 'review')

    def test_same_is_not_approval(self):
        item = example('package')
        item['after'] = item['before']
        self.assertEqual(package(item)['status'], 'manifests_equal')

    def test_incomplete_package(self):
        item = example('package')
        item['before']['complete'] = False
        with self.assertRaises(ValueError):
            package(item)

    def test_invalid_digest(self):
        item = example('package')
        item['after']['files']['notes.txt'] = 'unknown'
        with self.assertRaises(ValueError):
            package(item)

    def test_only_affected_section_needs_review(self):
        sections = evidence(example('evidence'))['sections']
        self.assertFalse(sections['S1']['review'])
        self.assertTrue(sections['S2']['review'])
        self.assertEqual(sections['S2']['references'], {'E1': 'same_bytes', 'E2': 'changed', 'E3': 'missing'})

    def test_absence_in_incomplete_index_is_unknown(self):
        item = example('evidence')
        item['complete'] = False
        self.assertEqual(evidence(item)['sections']['S2']['references']['E3'], 'index_incomplete')

    def test_cross_task_comparison_stops(self):
        item = example('evidence')
        item['index_task'] = 'another-task'
        with self.assertRaises(ValueError):
            evidence(item)

    def test_ambiguous_input_is_not_last_writer_wins(self):
        with self.assertRaises(ValueError):
            json.loads('{"example": 1, "example": 2}', object_pairs_hook=unique_keys)


if __name__ == '__main__':
    unittest.main()
