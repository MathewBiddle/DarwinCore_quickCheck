import asyncio
import sys
from contextlib import redirect_stdout
from io import StringIO
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import AsyncMock, patch


class FileList(list):
    item = list.__getitem__


def upload(name, text):
    file = SimpleNamespace(name=name, text=AsyncMock(return_value=text))
    return SimpleNamespace(files=FileList([file]))


class TableUploads(TestCase):
    def test_mixed_csv_tsv_and_ipt_txt(self):
        elements = {
            "#output": SimpleNamespace(),
            "#status": SimpleNamespace(),
            "#event_bd": upload("event.csv", 'eventID,location\n007,"Bay, east"\n'),
            "#occurrence_bd": upload(
                "occurrence.TSV", "eventID\toccurrenceID\n007\t003\n"
            ),
            "#emof_bd": upload(
                "measurements.txt",
                "occurrenceID\tmeasurementValue\tnote\n003\tNA\tone, two\n",
            ),
        }
        document = SimpleNamespace(querySelector=elements.__getitem__)
        with patch.dict(sys.modules, js=SimpleNamespace(document=document)):
            import DwC_check

            with (
                patch.object(DwC_check, "execute_checks") as checks,
                redirect_stdout(StringIO()),
            ):
                asyncio.run(DwC_check.load_csv(None))

            checks.assert_called_once()
            tables = DwC_check.dfs
            self.assertEqual(tables["event"].iloc[0].tolist(), ["007", "Bay, east"])
            self.assertEqual(tables["occurrence"].iloc[0].tolist(), ["007", "003"])
            self.assertEqual(tables["emof"].iloc[0].tolist(), ["003", "NA", "one, two"])
