import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src import ValidationError, Validator


class ValidatorBasicTests(unittest.TestCase):
    def test_basic_valid_document(self):
        schema = {
            "type": "object",
            "required": ["id"],
            "properties": {
                "id": {"type": "integer", "title": "Identifier"},
                "label": {"type": "string"},
            },
            "additionalProperties": False,
        }
        self.assertTrue(Validator(schema).is_valid({"id": 7, "label": "seven"}))
        result = Validator(schema).evaluate({"id": 7})
        self.assertTrue(result.valid)
        self.assertEqual(
            [(a.instance_location, a.keyword, a.schema_location, a.value)
             for a in result.annotations],
            [("/id", "title", "#/properties/id", "Identifier")],
        )

    def test_basic_invalid_document(self):
        schema = {
            "type": "array",
            "prefixItems": [{"type": "string"}],
            "items": {"type": "integer"},
        }
        validator = Validator(schema)
        self.assertFalse(validator.is_valid(["valid", False]))
        with self.assertRaises(ValidationError) as raised:
            validator.validate(["valid", False])
        self.assertTrue(any(error.instance_location == "/1"
                            for error in raised.exception.errors))

    def test_repeated_validation_reflects_latest_document(self):
        validator = Validator({"const": 1})
        self.assertTrue(validator.is_valid(1))
        self.assertFalse(validator.is_valid(True))


if __name__ == "__main__":
    unittest.main()
