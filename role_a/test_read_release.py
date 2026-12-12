import unittest
from read_release import check_counts


class ReaderTest(unittest.TestCase):
    files = [{"file_id": "a", "rows": 4}, {"file_id": "empty", "rows": 0}]

    def test_mixed(self):
        check_counts({"a": 4}, self.files)

    def test_empty(self):
        check_counts({}, self.files[1:])

    def test_mismatch(self):
        for rows in ({}, {"a": 3}, {"a": 4, "extra": 1}, {"a": 4, "empty": 1}):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                check_counts(rows, self.files)


if __name__ == "__main__":
    unittest.main()
