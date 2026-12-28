import pytest

from services.report import report_processor
from services.report.languages.base import BaseLanguageProcessor
from services.report.languages.helpers import remove_non_ascii
from services.report.parser.types import ParsedUploadedReportFile
from services.report.report_builder import ReportBuilder
from services.report.report_processor import process_report, report_type_matching
from shared.reports.enums import CoverageParser

xcode_report = b"""/Users/distiller/project/Auth0/A0ChallengeGenerator.m:
   28|       |@implementation A0SHA256ChallengeGenerator
   29|       |
   30|      7|- (instancetype)init {
   31|      7|    NSMutableData *data = [NSMutableData dataWithLength:kVerifierSize];
   32|      7|    int result __attribute__((unused)) = SecRandomCopyBytes(kSecRandomDefault, kVerifierSize, data.mutableBytes);
"""


@pytest.mark.parametrize(
    "input,expected_type,expected_content",
    [
        (b"", "txt", b""),
        (b"{}", "json", {}),
        (xcode_report, "txt", None),
        (b'{"value":1}', "json", {"value": 1}),
        (
            b'<?xml version="1.0" ?><statements><statement>source.scala</statement></statements>',
            "xml",
            None,
        ),
        (
            b'\n\n\n\n\n<?xml version="1.0" ?><statements><statement>source.scala</statement></statements>',
            "xml",
            None,
        ),
        (
            # NOTE: The `\ufeff` is a BOM (byte-order-mark)
            '\ufeff<?xml version="1.0" ?><statements><statement>source.scala</statement></statements>'.encode(),
            "xml",
            None,
        ),
        (b"normal file", "txt", b"normal file"),
        (b"1", "txt", b"1"),
    ],
)
def test_report_type_matching(input: bytes, expected_type: str, expected_content):
    report = ParsedUploadedReportFile(filename="name", file_contents=input)
    first_line = remove_non_ascii(report.get_first_line().decode(errors="replace"))

    content, detected_type = report_type_matching(
        report,
        first_line,
    )
    assert detected_type == expected_type
    if expected_content is not None:
        assert content == expected_content


def test_empty_json():
    raw_report = ParsedUploadedReportFile(filename="name", file_contents=b"{}")
    report = process_report(raw_report, None)
    assert report is None

    raw_report = ParsedUploadedReportFile(filename="name", file_contents=b"[]")
    report = process_report(raw_report, None)
    assert report is None


def test_process_report_records_coverage_parsers():
    report_builder = ReportBuilder(
        current_yaml=None, sessionid=0, ignored_lines={}, path_fixer=str
    )
    coverage_parsers: list[CoverageParser] = []
    lcov = ParsedUploadedReportFile(
        filename="coverage.lcov", file_contents=b"SF:a.py\nDA:1,1\nend_of_record\n"
    )

    assert process_report(lcov, report_builder, coverage_parsers) is not None
    assert process_report(lcov, report_builder, coverage_parsers) is not None
    assert coverage_parsers == [CoverageParser.LCOV, CoverageParser.LCOV]

    unknown = ParsedUploadedReportFile(filename="name", file_contents=b"not coverage")
    assert process_report(unknown, report_builder, coverage_parsers) is None
    assert process_report(unknown, report_builder, coverage_parsers) is None
    assert coverage_parsers == [
        CoverageParser.LCOV,
        CoverageParser.LCOV,
        CoverageParser.UNPARSEABLE,
        CoverageParser.UNPARSEABLE,
    ]


def test_process_report_skips_unknown_coverage_parser(mocker):
    mocker.patch.object(
        report_processor, "CoverageParser", side_effect=ValueError("unknown")
    )
    report_builder = ReportBuilder(
        current_yaml=None, sessionid=0, ignored_lines={}, path_fixer=str
    )
    coverage_parsers: list[CoverageParser] = []
    lcov = ParsedUploadedReportFile(
        filename="coverage.lcov", file_contents=b"SF:a.py\nDA:1,1\nend_of_record\n"
    )

    assert process_report(lcov, report_builder, coverage_parsers) is not None
    assert coverage_parsers == []


def test_every_processor_has_a_coverage_parser():
    processor_names = {
        obj.__name__
        for obj in vars(report_processor).values()
        if isinstance(obj, type)
        and issubclass(obj, BaseLanguageProcessor)
        and obj is not BaseLanguageProcessor
    }

    assert len(processor_names) == 28
    assert processor_names == {
        p.value for p in CoverageParser if p != CoverageParser.UNPARSEABLE
    }
