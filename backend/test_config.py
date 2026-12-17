import os
import secrets
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from config import database_password


class DatabasePasswordTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name) / "db-password"
        self.env = {"POSTGRES_PASSWORD_FILE": str(self.path), "POSTGRES_PASSWORD": ""}

    def test_generated_password_file(self):
        credential = secrets.token_hex(24)
        self.path.write_text(credential + "\n", encoding="utf-8")
        with patch.dict(os.environ, self.env):
            self.assertEqual(database_password(), credential)

    def test_existing_installation_takes_precedence(self):
        self.env["POSTGRES_PASSWORD"] = secrets.token_hex(24)
        with patch.dict(os.environ, self.env):
            self.assertEqual(database_password(), self.env["POSTGRES_PASSWORD"])

    def test_missing_file_fails_closed(self):
        with patch.dict(os.environ, self.env), self.assertRaises(FileNotFoundError):
            database_password()

    def test_empty_file_fails_closed(self):
        self.path.write_text("\n", encoding="utf-8")
        with patch.dict(os.environ, self.env), self.assertRaises(ValueError):
            database_password()
