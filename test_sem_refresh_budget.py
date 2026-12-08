import threading
import unittest
from unittest.mock import patch, MagicMock
from concurrent.futures import ThreadPoolExecutor
import fetchers as f


class SEMRefreshBudget(unittest.TestCase):
    def test_slow_failure_cooldown_starts_on_completion(self):
        clock = [1000.0]
        def fail(board):
            clock[0] = 1120.0
            return ''
        with patch.object(f, '_SEM_TABLE_CACHE', {'ts':0,'data':{}}), \
             patch.object(f, '_fetch_sem_board', side_effect=fail) as fetch, \
             patch('time.time', side_effect=lambda:clock[0]):
            self.assertEqual(f._load_sem_shares_table(), {})
            self.assertEqual(f._SEM_TABLE_CACHE['ts'],1120)
            for _ in range(12):
                self.assertEqual(f._load_sem_shares_table(), {})
            self.assertEqual(fetch.call_count,len(f._SEM_BOARDS))

    def test_boards_download_concurrently(self):
        barrier=threading.Barrier(len(f._SEM_BOARDS))
        def fetch(board):
            barrier.wait(timeout=2)
            return ''
        with patch.object(f,'_SEM_TABLE_CACHE',{'ts':0,'data':{}}), \
             patch.object(f,'_fetch_sem_board',side_effect=fetch):
            self.assertEqual(f._load_sem_shares_table(),{})

    def test_waiting_worker_has_bounded_lock_wait(self):
        lock=MagicMock()
        lock.acquire.return_value=False
        with patch.object(f,'_SEM_TABLE_LOCK',lock), \
             patch.object(f,'_load_sem_shares_table') as load:
            self.assertEqual(f._sem_shares_table(),{})
            lock.acquire.assert_called_once_with(timeout=10)
            load.assert_not_called()
            lock.release.assert_not_called()
