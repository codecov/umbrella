from enum import StrEnum

from shared.utils.enums import CodecovDatabaseEnum


class UploadState(CodecovDatabaseEnum):
    UPLOADED = (1,)
    PROCESSED = (2,)
    ERROR = (3,)
    FULLY_OVERWRITTEN = (4,)
    PARTIALLY_OVERWRITTEN = (5,)
    MERGED = (6,)

    def __init__(self, db_id):
        self.db_id = db_id


class UploadType(CodecovDatabaseEnum):
    UPLOADED = (1, "uploaded")
    CARRIEDFORWARD = (2, "carriedforward")

    def __init__(self, db_id, db_name):
        self.db_id = db_id
        self.db_name = db_name


class CoverageParser(StrEnum):
    # Values match the worker's language processor class names, except
    # UNPARSEABLE, which marks a report file no processor recognized.
    UNPARSEABLE = "Unparseable"
    BULLSEYE = "BullseyeProcessor"
    CLOVER = "CloverProcessor"
    COBERTURA = "CoberturaProcessor"
    COVERALLS = "CoverallsProcessor"
    CSHARP = "CSharpProcessor"
    DLST = "DLSTProcessor"
    ELM = "ElmProcessor"
    FLOWCOVER = "FlowcoverProcessor"
    GAP = "GapProcessor"
    GCOV = "GcovProcessor"
    GO = "GoProcessor"
    JACOCO = "JacocoProcessor"
    JETBRAINS_XML = "JetBrainsXMLProcessor"
    LCOV = "LcovProcessor"
    LUA = "LuaProcessor"
    MONO = "MonoProcessor"
    NODE = "NodeProcessor"
    PYCOVERAGE = "PyCoverageProcessor"
    RLANG = "RlangProcessor"
    SALESFORCE = "SalesforceProcessor"
    SCALA = "ScalaProcessor"
    SCOVERAGE = "SCoverageProcessor"
    SIMPLECOV = "SimplecovProcessor"
    V1 = "VOneProcessor"
    VB = "VbProcessor"
    VB2 = "VbTwoProcessor"
    XCODE = "XCodeProcessor"
    XCODE_PLIST = "XCodePlistProcessor"
