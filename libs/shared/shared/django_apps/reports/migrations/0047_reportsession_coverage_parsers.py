import django.contrib.postgres.fields
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("reports", "0046_reportsession_state_id_add_merged"),
    ]

    operations = [
        migrations.AddField(
            model_name="reportsession",
            name="coverage_parsers",
            field=django.contrib.postgres.fields.ArrayField(
                base_field=models.TextField(
                    choices=[
                        ("Unparseable", "Unparseable"),
                        ("BullseyeProcessor", "BullseyeProcessor"),
                        ("CloverProcessor", "CloverProcessor"),
                        ("CoberturaProcessor", "CoberturaProcessor"),
                        ("CoverallsProcessor", "CoverallsProcessor"),
                        ("CSharpProcessor", "CSharpProcessor"),
                        ("DLSTProcessor", "DLSTProcessor"),
                        ("ElmProcessor", "ElmProcessor"),
                        ("FlowcoverProcessor", "FlowcoverProcessor"),
                        ("GapProcessor", "GapProcessor"),
                        ("GcovProcessor", "GcovProcessor"),
                        ("GoProcessor", "GoProcessor"),
                        ("JacocoProcessor", "JacocoProcessor"),
                        ("JetBrainsXMLProcessor", "JetBrainsXMLProcessor"),
                        ("LcovProcessor", "LcovProcessor"),
                        ("LuaProcessor", "LuaProcessor"),
                        ("MonoProcessor", "MonoProcessor"),
                        ("NodeProcessor", "NodeProcessor"),
                        ("PyCoverageProcessor", "PyCoverageProcessor"),
                        ("RlangProcessor", "RlangProcessor"),
                        ("SalesforceProcessor", "SalesforceProcessor"),
                        ("ScalaProcessor", "ScalaProcessor"),
                        ("SCoverageProcessor", "SCoverageProcessor"),
                        ("SimplecovProcessor", "SimplecovProcessor"),
                        ("VOneProcessor", "VOneProcessor"),
                        ("VbProcessor", "VbProcessor"),
                        ("VbTwoProcessor", "VbTwoProcessor"),
                        ("XCodeProcessor", "XCodeProcessor"),
                        ("XCodePlistProcessor", "XCodePlistProcessor"),
                    ]
                ),
                null=True,
                size=None,
            ),
        ),
    ]
