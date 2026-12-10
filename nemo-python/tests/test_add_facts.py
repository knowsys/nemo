import math
import unittest

from nmo_python import NemoEngine, load_string


def rows(program, predicate):
    engine = NemoEngine(program)
    engine.reason()
    return sorted(engine.result(predicate))


class TestAddFacts(unittest.TestCase):
    def setUp(self):
        self.program = load_string(
            """
            out(?x, ?n) :- data(?x, ?n) .
            @output out .
            """
        )

    def test_facts_reach_the_results(self):
        program = self.program.add_facts("data", [("a", 1), ("b", 2)])

        self.assertEqual(rows(program, "out"), [['"a"', 1], ['"b"', 2]])

    def test_values_keep_their_types(self):
        program = self.program.add_facts("data", [("t", True), ("i", 7), ("f", 2.5)])

        self.assertEqual(rows(program, "out"), [['"f"', 2.5], ['"i"', 7], ['"t"', True]])

    def test_the_loaded_program_is_unchanged(self):
        self.program.add_facts("data", [("a", 1)])

        self.assertEqual(rows(self.program, "out"), [])

    def test_rules_rewritten_at_load_still_run(self):
        # The constant in the body makes the loader rewrite the rule.
        program = load_string(
            """
            category("x", "cat-x") .
            out(?id) :- data(?id, ?v), category(?v, "cat-x") .
            @output out .
            """
        )

        program = program.add_facts("data", [("a", "x"), ("b", "y")])

        self.assertEqual(rows(program, "out"), [['"a"']])

    def test_a_wrong_arity_is_rejected(self):
        # NemoError is not exported from the module, so match its message.
        with self.assertRaisesRegex(Exception, "arity"):
            self.program.add_facts("data", [("a",)])

    def test_unsupported_values_are_rejected(self):
        with self.assertRaises(TypeError):
            self.program.add_facts("data", [("a", None)])

    def test_non_finite_floats_are_rejected(self):
        with self.assertRaises(ValueError):
            self.program.add_facts("data", [("a", math.nan)])

    def test_ints_beyond_64_bits_are_rejected(self):
        with self.assertRaises(OverflowError):
            self.program.add_facts("data", [("a", 2**64)])


if __name__ == "__main__":
    unittest.main()
