"""`MessageOptions`, `SupersedeFilter` and the rules by which a supersede selects a message."""

from __future__ import annotations

import unittest

import trevrpc
from trevrpc._message_options import (
    UNTAGGED,
    MessageOptions,
    message_options,
    supersede_selects,
)


class MessageOptionsTest(unittest.TestCase):
    def test_a_message_is_untagged_by_default(self) -> None:
        self.assertEqual(MessageOptions(), MessageOptions(group=0, layer=0))
        self.assertIs(message_options(), UNTAGGED)
        self.assertIs(message_options(0, 0), UNTAGGED)
        self.assertEqual(message_options(3, 1), MessageOptions(3, 1))

    def test_the_largest_tags_are_accepted(self) -> None:
        options = MessageOptions(2**64 - 1, 255)
        self.assertEqual((options.group, options.layer), (2**64 - 1, 255))

    def test_tags_out_of_range_raise_value_error(self) -> None:
        for group, layer in ((-1, 0), (2**64, 0), (0, -1), (0, 256)):
            with self.assertRaises(ValueError):
                MessageOptions(group, layer)
            with self.assertRaises(ValueError):
                message_options(group, layer)

    def test_tags_that_are_not_integers_raise_type_error(self) -> None:
        for group, layer in ((1.5, 0), ("1", 0), (True, 0), (0, 1.0), (0, False)):
            with self.assertRaises(TypeError):
                MessageOptions(group, layer)  # pyrefly: ignore[bad-argument-type]

    def test_a_message_takes_the_calls_priority_unless_it_has_an_urgency(self) -> None:
        self.assertIsNone(MessageOptions().urgency)
        self.assertIsNone(message_options(2, 1).urgency)
        self.assertEqual(message_options(urgency=0), MessageOptions(urgency=0))
        self.assertIsNot(message_options(urgency=0), UNTAGGED)
        self.assertEqual(MessageOptions(1, 2, 3), MessageOptions(group=1, layer=2, urgency=3))

    def test_an_urgency_follows_the_rules_of_a_call_priority(self) -> None:
        for urgency in range(8):
            self.assertEqual(MessageOptions(urgency=urgency).urgency, urgency)
        for urgency in (8, 200, 2**64):
            self.assertEqual(MessageOptions(urgency=urgency).urgency, 7)
            self.assertEqual(message_options(urgency=urgency).urgency, 7)

    def test_an_urgency_out_of_range_raises_value_error(self) -> None:
        for urgency in (-1, -8):
            with self.assertRaises(ValueError):
                MessageOptions(urgency=urgency)
            with self.assertRaises(ValueError):
                message_options(urgency=urgency)

    def test_an_urgency_that_is_not_an_integer_raises_type_error(self) -> None:
        for urgency in (1.0, "1", True):
            with self.assertRaises(TypeError):
                MessageOptions(urgency=urgency)  # pyrefly: ignore[bad-argument-type]

    def test_filters_are_validated(self) -> None:
        with self.assertRaises(ValueError):
            trevrpc.before_group(2**64)
        with self.assertRaises(ValueError):
            trevrpc.from_layer(256)
        self.assertEqual(trevrpc.before_group(2**64 - 1).value, 2**64 - 1)
        self.assertEqual(trevrpc.from_layer(255).value, 255)


class SelectionTest(unittest.TestCase):
    def test_before_group_selects_the_groups_below(self) -> None:
        filters = [trevrpc.before_group(2)]
        self.assertTrue(supersede_selects(filters, MessageOptions(1, 5)))
        self.assertTrue(supersede_selects(filters, UNTAGGED))
        self.assertFalse(supersede_selects(filters, MessageOptions(2, 0)))
        self.assertFalse(supersede_selects(filters, MessageOptions(3, 9)))

    def test_before_group_zero_selects_nothing(self) -> None:
        self.assertFalse(supersede_selects([trevrpc.before_group(0)], MessageOptions(0, 255)))

    def test_from_layer_selects_the_layer_and_above_in_every_group(self) -> None:
        filters = [trevrpc.from_layer(2)]
        self.assertFalse(supersede_selects(filters, MessageOptions(9, 1)))
        self.assertTrue(supersede_selects(filters, MessageOptions(0, 2)))
        self.assertTrue(supersede_selects(filters, MessageOptions(9, 3)))

    def test_from_layer_zero_selects_everything(self) -> None:
        self.assertTrue(supersede_selects([trevrpc.from_layer(0)], UNTAGGED))
        self.assertTrue(supersede_selects([trevrpc.from_layer(0)], MessageOptions(5, 5)))

    def test_several_filters_select_the_union(self) -> None:
        filters = [trevrpc.before_group(2), trevrpc.from_layer(1)]
        self.assertTrue(supersede_selects(filters, MessageOptions(1, 0)))
        self.assertTrue(supersede_selects(filters, MessageOptions(5, 1)))
        self.assertFalse(supersede_selects(filters, MessageOptions(2, 0)))

    def test_no_filter_selects_everything(self) -> None:
        self.assertTrue(supersede_selects([], MessageOptions(9, 9)))
        self.assertTrue(supersede_selects((), UNTAGGED))


if __name__ == "__main__":
    unittest.main()
