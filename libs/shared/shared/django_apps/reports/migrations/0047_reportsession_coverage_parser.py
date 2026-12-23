from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("reports", "0046_reportsession_state_id_add_merged"),
    ]

    operations = [
        migrations.AddField(
            model_name="reportsession",
            name="coverage_parser",
            field=models.TextField(null=True),
        ),
    ]
