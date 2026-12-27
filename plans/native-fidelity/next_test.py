"""只在内存里推进任务板，不修改真实进度。"""

import unittest
from pathlib import Path

from next import queue


def board(*rows):
    tasks = '\n'.join(f'| {key} | {state} | {after} | {lock} | task | check | evidence |'
                      for key, state, after, lock in rows)
    return f'<!-- queue -->\n| ID |\n|---|\n{tasks}\n<!-- /queue -->'


class ScheduleTest(unittest.TestCase):
    def test_review_holds_lock_and_blocks_successor(self):
        text = board(('A', 'REVIEW', '-', 'handler'), ('B', 'TODO', '-', 'handler'),
                     ('C', 'TODO', 'A', 'config'), ('D', 'TODO', '-', 'event'),
                     ('G6', 'TODO', 'B,C,D', 'main'))
        self.assertEqual(queue(text), ['DONE 0/5', 'REVIEW A', 'NEXT D [event] task'])
        with self.assertRaises(ValueError):
            queue(text.replace('B | TODO', 'B | RUN'))

    def test_blocked_is_not_complete(self):
        text = board(('A', 'BLOCKED', '-', 'handler'), ('G6', 'TODO', 'A', 'main'))
        self.assertTrue(queue(text)[-1].startswith('STALLED'))
        with self.assertRaises(ValueError):
            queue(text.replace('G6 | TODO', 'G6 | DONE'))

    def test_reject_bad_dependency_or_missing_evidence(self):
        for dep in ('G6', 'missing', '-'):
            with self.subTest(dep=dep), self.assertRaises(ValueError):
                queue(board(('A', 'TODO', '-', 'config'), ('G6', 'TODO', dep, 'main')))
        with self.assertRaises(ValueError):
            queue(board(('G6', 'DONE', '-', 'main')).replace('evidence', '-'))

    def test_real_board_reaches_final_review(self):
        text = Path(__file__).with_name('README.md').read_text(encoding='utf-8')
        queue(text)  # 当前任务板也必须合法
        lines = text.split('<!-- queue -->')[1].split('<!-- /queue -->')[0].strip().splitlines()
        rows = [line.strip('|').split('|') for line in lines[2:]]
        tasks = {r[0].strip(): [r[0].strip(), 'TODO', r[2].strip(), r[3].strip()] for r in rows}
        gates = []
        for _ in range(len(tasks)):
            result = queue(board(*tasks.values()))
            if result == ['COMPLETE']:
                break
            batch = [s.split()[1] for s in result if s.startswith('NEXT ')]
            self.assertTrue(1 <= len(batch) <= 4)
            if any(key.startswith('G') for key in batch):
                self.assertEqual(len(batch), 1)
                gates.extend(batch)
            for key in batch:
                tasks[key][1] = 'DONE'
        self.assertEqual(queue(board(*tasks.values())), ['COMPLETE'])
        self.assertEqual(gates, ['G1', 'G2', 'G3', 'G4', 'G5', 'G6'])


if __name__ == '__main__':
    unittest.main()
