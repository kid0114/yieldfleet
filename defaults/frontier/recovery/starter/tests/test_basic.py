import unittest

from src.store import ConflictError, Store
from src.vfs import Disk


class BasicTests(unittest.TestCase):
    def setUp(self):
        self.disk = Disk()
        self.store = Store(self.disk)

    def test_transfer(self):
        self.store.begin().set("alice", 100).set("bob", 5).commit("initial")
        self.store.begin().transfer("alice", "bob", 12).commit("transfer")
        self.assertEqual(self.store.snapshot(), {"alice": 88, "bob": 17})

    def test_conflicting_updates(self):
        self.store.begin().set("a", 10).commit("initial")
        left, right = self.store.begin(), self.store.begin()
        left.add("a", 1).commit("left")
        right.add("a", 2)
        with self.assertRaises(ConflictError):
            right.commit("right")
        self.assertEqual(self.store.get("a"), 11)

    def test_checkpoint_reopen(self):
        self.store.begin().set("a", 9).commit("initial")
        self.store.compact()
        reopened = Store(Disk(self.disk.image()))
        self.assertEqual(reopened.snapshot(), {"a": 9})
        self.assertEqual(reopened.receipt("initial"), 1)

    def test_ordered_replication(self):
        self.store.begin().set("a", 8).commit("initial")
        self.store.begin().add("a", 3).commit("addition")
        peer = Store(Disk())
        self.assertEqual(peer.apply(self.store.export(0)), 2)
        self.assertEqual(peer.snapshot(), {"a": 11})

    def test_abort(self):
        transaction = self.store.begin().set("a", 4)
        transaction.abort()
        self.assertEqual(self.store.snapshot(), {})

    def test_repeated_request_after_lost_response(self):
        request = self.store.begin().set("customer", 7)
        original = request.commit("customer-request-1")
        self.assertEqual(request.commit("customer-request-1"), original)
        self.assertEqual(self.store.sequence, 1)
        self.assertEqual(self.store.get("customer"), 7)


if __name__ == "__main__":
    unittest.main()
