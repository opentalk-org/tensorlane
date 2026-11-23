import threading
import unittest

from examples.speech.models.side_by_side import side_by_side


class SideBySideTests(unittest.TestCase):
    def test_the_takes_of_a_batch_run_together_and_keep_their_order_and_failures(self):
        together = threading.Barrier(3, timeout=10)

        def generate(request):
            together.wait()
            if request == 1:
                raise ValueError("no audio")
            return request * 10

        first, failed, last = side_by_side([0, 1, 2], generate)
        self.assertEqual((first, last), (0, 20))
        self.assertIsInstance(failed, ValueError)

    def test_no_request_is_no_take(self):
        self.assertEqual(side_by_side([], None), [])


if __name__ == "__main__":
    unittest.main()
