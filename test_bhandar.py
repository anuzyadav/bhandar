"""Developed by Anuz Yadav, https://www.instagram.com/anuzz_yadu"""

import io
import random
import signal
import subprocess
import sys
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from bhandar import MAGIC, CorruptError, Store, main


class BhandarTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name, "test.db")

    def open(self):
        return Store(self.path, sync=False)

    def history(self):
        """A file made of five batches, and what the store held after each one."""
        states, ends = [{}], [len(MAGIC)]
        with self.open() as store:
            for changes in ({"a": b"1"}, {"b": b"\0" * 9, "नेपाल": "हिमाल".encode()}, {"a": None, "c": b""}, {"b": b"new"}, {"d": b"4", "c": None}):
                store.write(changes)
                states.append(dict(store))
                ends.append(self.path.stat().st_size)
        return self.path.read_bytes(), states, ends

    def test_keeps_values_between_openings(self):
        with self.open() as store:
            store["tea"], store["salt"] = b"250", b"20"
            store["tea"] = b"249"
            del store["salt"]
        with self.open() as store:
            self.assertEqual(dict(store), {"tea": b"249"})
            with self.assertRaises(KeyError):
                del store["salt"]

    def test_a_crash_at_any_byte_keeps_every_finished_batch(self):
        data, states, ends = self.history()
        for cut in range(len(data) + 1):
            self.path.write_bytes(data[:cut])
            with self.open() as store:
                finished = max((n for n, end in enumerate(ends) if end <= cut), default=0)
                self.assertEqual(dict(store), states[finished], f"cut at {cut}")
                store["after"] = b"ok"
            with self.open() as store:
                self.assertEqual(store["after"], b"ok")

    def test_a_tail_of_zeros_is_cut_off(self):
        data, states, _ = self.history()
        self.path.write_bytes(data + b"\0" * 5000)
        with self.open() as store:
            self.assertEqual(dict(store), states[-1])

    def test_no_flipped_bit_passes_unseen(self):
        data, states, ends = self.history()
        for at in range(len(data)):
            for bit in (1, 128):
                self.path.write_bytes(data[:at] + bytes([data[at] ^ bit]) + data[at + 1:])
                try:
                    with self.open() as store:
                        # Damage in the last frame looks the same as a crash. Older frames must never vanish quietly.
                        self.assertGreaterEqual(at, ends[-2])
                        self.assertEqual(dict(store), states[-2])
                except CorruptError:
                    pass

    def test_a_killed_program_loses_nothing_it_was_told_is_saved(self):
        code = ("import sys; from bhandar import Store\nstore = Store(sys.argv[1]); n = 0\n"
                "while True:\n    store.write({f'k{n}': b'v' * 500, 'last': str(n).encode()}); print(n, flush=True); n += 1")
        process = subprocess.Popen([sys.executable, "-c", code, str(self.path)], stdout=subprocess.PIPE, cwd=Path(__file__).parent)
        for _ in range(200):
            told = int(process.stdout.readline())
        process.send_signal(signal.SIGKILL)
        rest = process.stdout.read().split()
        told = int(rest[-1]) if rest else told
        process.wait()
        process.stdout.close()
        with self.open() as store:
            self.assertGreaterEqual(int(store["last"]), told)
            self.assertTrue(all(store[f"k{n}"] == b"v" * 500 for n in range(told + 1)))

    def test_a_batch_with_an_error_saves_nothing(self):
        with self.open() as store:
            with self.assertRaises(ZeroDivisionError), store.batch() as batch:
                batch["x"] = b"1"
                raise ZeroDivisionError
            self.assertEqual(len(store), 0)

    def test_scan_is_sorted_and_stops_in_time(self):
        with self.open() as store:
            for key in ("b/2", "a", "b/10", "b", "c", "b/1"):
                store[key] = key.encode()
            self.assertEqual([k for k, _ in store.scan("b/")], ["b/1", "b/10", "b/2"])
            self.assertEqual(list(store), sorted(store))

    def test_agrees_with_a_dictionary_over_many_random_steps(self):
        rng, truth = random.Random(3), {}
        store = self.open()
        for _ in range(4000):
            key, step = f"k{rng.randrange(60)}", rng.random()
            if step < 0.6:
                store[key] = truth[key] = rng.randbytes(rng.randrange(40))
            elif step < 0.9:
                self.assertEqual(store.pop(key, None), truth.pop(key, None))
            elif step < 0.95:
                store.close()
                store = self.open()
            else:
                store.compact()
            self.assertEqual(len(store), len(truth))
        self.assertEqual(dict(store), truth)
        store.close()

    def test_compacting_saves_space_and_survives_a_leftover_file(self):
        self.path.with_name("test.db.new").write_bytes(b"left by a crash")
        with self.open() as store:
            for _ in range(100):
                store["same"] = b"x" * 100
            self.assertGreater(store.compact(), 9000)
            self.assertEqual(store["same"], b"x" * 100)

    def test_threads_do_not_get_in_each_other_s_way(self):
        with self.open() as store:
            def work(name):
                for n in range(300):
                    store[f"{name}/{n}"] = f"{name}{n}".encode()
                    assert store[f"{name}/{n}"] == f"{name}{n}".encode()
            threads = [threading.Thread(target=work, args=(name,)) for name in "abcd"]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            self.assertEqual(len(store), 1200)

    def test_two_programs_cannot_open_it_together(self):
        with self.open(), self.assertRaises(RuntimeError):
            self.open()

    def test_refuses_files_and_types_it_does_not_know(self):
        self.path.write_bytes(b"something else")
        with self.assertRaises(CorruptError):
            self.open()
        self.path.unlink()
        with self.open() as store, self.assertRaises(TypeError):
            store["a"] = "text"

    def test_command_line(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(main([str(self.path), "set", "a", "1"]), 0)
            self.assertEqual(main([str(self.path), "list"]), 0)
        self.assertEqual(out.getvalue(), "a\t1\n")


if __name__ == "__main__":
    unittest.main()
