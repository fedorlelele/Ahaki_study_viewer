import contextlib
from io import BytesIO, StringIO
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import feedback_digest as reader


class FeedbackDigestTests(unittest.TestCase):
    def test_private_token_file_and_explicit_environment_override(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(reader, "TOKEN_FILE", Path(directory)/"token"), \
                patch.dict(os.environ, {}, clear=True), patch.object(reader, "build_opener") as opener:
            with self.assertRaises(OSError):
                reader.read_counts(0)
            reader.TOKEN_FILE.write_text("z"*43+"\n")
            if os.name == "posix":
                reader.TOKEN_FILE.chmod(0o644)
                with self.assertRaises(ValueError):
                    reader.read_counts(0)
            reader.TOKEN_FILE.chmod(0o600)
            os.environ["FEEDBACK_DIGEST_TOKEN"] = ""
            with self.assertRaises(ValueError):
                reader.read_counts(0)
            opener.assert_not_called()
            del os.environ["FEEDBACK_DIGEST_TOKEN"]
            opener.return_value.open.return_value = BytesIO(
                b'{"new_count":0,"active_count":0,"arrivals":0,"latest_id":0,"by_category":{}}')
            self.assertEqual(reader.read_counts(0)["latest_id"], 0)
            self.assertEqual(opener.return_value.open.call_args.args[0].get_header("Authorization"), "Bearer "+"z"*43)
            self.assertEqual(opener.return_value.open.call_args.args[0].get_header("User-agent"), "ASV-Dots/1.0")

    def test_only_counts_and_once_per_cursor(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(reader, "CURSOR", Path(directory)/"cursor"), \
                patch.dict(os.environ, {"FEEDBACK_DIGEST_TOKEN": "x"*40}), patch.object(reader, "build_opener") as opener:
            first = {"new_count": 3, "active_count": 4, "arrivals": 3, "by_category": {"tag": 3},
                     "latest_id": 17, "message": "never show this"}
            second = dict(first, arrivals=0, by_category={})
            opener.return_value.open.side_effect = [BytesIO(json.dumps(page).encode()) for page in (first, second, first)]
            with contextlib.redirect_stdout(StringIO()) as out:
                self.assertEqual(reader.main(["--new"]), 0)
            self.assertIn("タグ 3件", out.getvalue())
            self.assertNotIn("never show this", out.getvalue())
            self.assertEqual(reader.CURSOR.read_text().strip(), "17")
            with contextlib.redirect_stdout(StringIO()) as out:
                self.assertEqual(reader.main(["--new"]), 0)
            self.assertEqual(out.getvalue(), "")
            self.assertEqual(opener.return_value.open.call_args.args[0].full_url, reader.URL+"?after=17")
            with contextlib.redirect_stdout(StringIO()) as out:
                self.assertEqual(reader.main(["--json"]), 0)
            self.assertNotIn("message", json.loads(out.getvalue()))

    def test_failed_read_does_not_advance_or_echo_secrets(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(reader, "CURSOR", Path(directory)/"cursor"), \
                patch.dict(os.environ, {"FEEDBACK_DIGEST_TOKEN": "x"*40}), patch.object(reader, "build_opener") as opener:
            reader.CURSOR.write_text("6")
            opener.return_value.open.side_effect = [OSError("x"*40), BytesIO(b'{"new_count":-1}')]
            for _ in range(2):
                with contextlib.redirect_stderr(StringIO()) as err:
                    self.assertEqual(reader.main(["--new"]), 1)
                self.assertNotIn("x"*40, err.getvalue())
                self.assertEqual(reader.CURSOR.read_text(), "6")
